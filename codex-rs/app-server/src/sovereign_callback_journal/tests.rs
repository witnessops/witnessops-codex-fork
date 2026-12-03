//! Kill the journal writer at committed boundaries and open the same home in
//! another process. A blocked or failed worker must never manufacture cleanup.
#![cfg(target_os = "linux")]

use super::CallbackJournal;
use anyhow::Context;
use anyhow::Result;
use codex_app_server_protocol::DynamicToolCallResponse;
use codex_app_server_protocol::DynamicToolCleanupIdentity;
use codex_app_server_protocol::RequestId;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncBufReadExt;
use tokio::io::BufReader;
use uuid::Uuid;

const HOME_ENV: &str = "WOPS_TEST_JOURNAL_CHILD_HOME";
const GENERATION_ENV: &str = "WOPS_TEST_JOURNAL_GENERATION";
const STAGE_ENV: &str = "WOPS_TEST_JOURNAL_STAGE";
const READY: &str = "wops-test-journal-committed";

fn identity(generation: Uuid) -> DynamicToolCleanupIdentity {
    DynamicToolCleanupIdentity {
        thread_id: "00000000-0000-4000-8000-000000000001".into(),
        turn_id: "00000000-0000-4000-8000-000000000002".into(),
        call_id: "journal-crash-test".into(),
        request_id: RequestId::Integer(1),
        capability: format!(
            "{generation}.00000000-0000-4000-8000-000000000003.00000000-0000-4000-8000-000000000004"
        ),
    }
}

fn cleanup() -> DynamicToolCallResponse {
    DynamicToolCallResponse {
        content_items: Vec::new(),
        success: false,
        cleanup_complete: true,
    }
}

#[tokio::test]
#[ignore = "child process for journal crash tests"]
#[expect(
    clippy::print_stdout,
    reason = "the parent waits for this child readiness record before sending SIGKILL"
)]
async fn journal_writer_child() -> Result<()> {
    let home = PathBuf::from(std::env::var_os(HOME_ENV).context("missing child home")?);
    let generation = Uuid::parse_str(&std::env::var(GENERATION_ENV)?)?;
    let stage = std::env::var(STAGE_ENV)?;
    let journal = CallbackJournal::open(&home).await?;
    let id = identity(generation);
    journal.reserve(generation, &id).await?;
    if stage != "reserved" {
        journal.claim(&id).await?;
    }
    if stage == "cleaned" || stage == "accepted" {
        journal.record_cleanup(&id, &cleanup()).await?;
    }
    if stage == "accepted" {
        journal.accept(generation, &id).await?;
    }
    println!("{READY}");
    std::io::stdout().flush()?;
    // The parent kills this process while its database is still open.
    // If the harness itself disappears, bound the helper's lifetime.
    tokio::time::sleep(Duration::from_secs(30)).await;
    anyhow::bail!("parent did not terminate journal writer")
}

#[tokio::test]
async fn kill_after_committed_callback_transitions() -> Result<()> {
    for stage in ["reserved", "claimed", "cleaned", "accepted"] {
        let home = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()?;
        let generation = Uuid::new_v4();
        let mut writer = tokio::process::Command::new(std::env::current_exe()?)
            .args(["journal_writer_child", "--ignored", "--nocapture"])
            .env(HOME_ENV, home.path())
            .env(GENERATION_ENV, generation.to_string())
            .env(STAGE_ENV, stage)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut output = BufReader::new(writer.stdout.take().context("missing pipe")?).lines();
        tokio::time::timeout(Duration::from_secs(15), async {
            while let Some(line) = output.next_line().await? {
                if line.ends_with(READY) {
                    return Ok(());
                }
            }
            anyhow::bail!("writer exited before committing stage {stage}")
        })
        .await??;
        writer.kill().await?;
        assert_eq!(writer.wait().await?.signal(), Some(libc::SIGKILL));

        let id = identity(generation);
        let report =
            CallbackJournal::inspect(home.path(), &id.thread_id, &id.turn_id, &id.call_id).await?;
        assert_eq!(report.server_generation, generation);
        assert_eq!(report.request_id, id.request_id);
        assert_eq!(
            report.state,
            if stage == "reserved" { "issued" } else { stage }
        );
        assert_eq!(
            report.cleanup_result.is_some(),
            matches!(stage, "cleaned" | "accepted")
        );
        let recovered = CallbackJournal::open(home.path()).await?;
        let replacement = Uuid::new_v4();
        let expected_counts = match stage {
            "reserved" | "claimed" => (1, 0),
            "cleaned" => (0, 1),
            "accepted" => (0, 0),
            _ => unreachable!(),
        };
        assert_eq!(
            recovered.previous(replacement).await?,
            expected_counts,
            "{stage}"
        );
        assert!(recovered.accept(replacement, &id).await.is_err(), "{stage}");
        assert!(
            recovered
                .receipt(replacement, &id)
                .await
                .ok()
                .flatten()
                .is_none(),
            "{stage}"
        );
        if stage != "reserved" {
            assert!(recovered.claim(&id).await.is_err(), "{stage}");
        }
        let mut wrong = id.clone();
        wrong.capability = identity(replacement).capability;
        assert!(recovered.record_cleanup(&wrong, &cleanup()).await.is_err());
        assert!(recovered.receipt(generation, &wrong).await.is_err());
        let mut retried = identity(replacement);
        assert!(recovered.reserve(replacement, &retried).await.is_err());
        retried.call_id = "another-call-on-this-thread".into();
        assert_eq!(
            recovered.reserve(replacement, &retried).await.is_ok(),
            matches!(stage, "cleaned" | "accepted"),
            "{stage}"
        );
        if stage == "cleaned" {
            assert_eq!(recovered.receipt(generation, &id).await?, Some(cleanup()));
            let mut conflicting = cleanup();
            conflicting.success = true;
            assert!(recovered.record_cleanup(&id, &conflicting).await.is_err());
            recovered.accept(generation, &id).await?;
            assert_eq!(recovered.previous(replacement).await?, (0, 0));
        }
    }
    Ok(())
}

#[tokio::test]
async fn inspecting_a_missing_journal_never_creates_it() -> Result<()> {
    let home = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()?;
    assert!(
        CallbackJournal::inspect(
            home.path(),
            "missing-thread",
            "missing-turn",
            "missing-call"
        )
        .await
        .is_err()
    );
    assert_eq!(std::fs::read_dir(home.path())?.count(), 0);
    Ok(())
}
