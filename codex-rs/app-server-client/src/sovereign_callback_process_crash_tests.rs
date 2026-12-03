use super::*;
use std::io::Write;
use std::os::unix::process::ExitStatusExt;

const CHILD_READY: &str = "wops-test-owner-ready";

#[tokio::test]
#[ignore = "spawned by the process-death regression"]
async fn socket_owner_child() -> Result<()> {
    let home = PathBuf::from(std::env::var("WOPS_TEST_SOCKET_HOME")?);
    let repo = PathBuf::from(std::env::var("WOPS_TEST_SOCKET_REPO")?);
    let endpoint = std::env::var("WOPS_TEST_SOCKET_ENDPOINT")?;
    let mut transport = SocketFixture::connect(endpoint).await?;
    let stage = std::env::var("WOPS_TEST_SOCKET_STAGE")?;
    let generation = std::env::var("WOPS_TEST_SOCKET_GENERATION")?;
    let attempt = home.join("fixture-attempt.json");
    let restarting = stage.starts_with("restart-");
    let (request, identity): (ServerRequest, DynamicToolCleanupIdentity) = if restarting {
        serde_json::from_slice(&std::fs::read(&attempt)?)?
    } else {
        SocketFixture::request_callback(&mut transport).await?
    };
    let handle = transport.request_handle();
    let mut owner = SovereignCallbackClient::new(
        handle.clone(),
        generation.clone(),
        repo,
        [identity.thread_id.clone()],
    )?
    .with_recovery_journal(CallbackJournal::open(&home).await?);
    if restarting {
        let status = read_status(&handle, &identity).await;
        match stage.as_str() {
            "restart-accepted" => assert_eq!(status?, DynamicToolCleanupStatus::Acknowledged),
            "restart-detached" => assert_eq!(status?, DynamicToolCleanupStatus::OwnerDetached),
            "restart-new-server" => {
                assert!(status.is_err());
                let ack: std::result::Result<DynamicToolCleanupAckResponse, _> = handle
                    .request_typed(ClientRequest::DynamicToolCleanupAck {
                        request_id: RequestId::Integer(99),
                        params: DynamicToolCleanupAckParams {
                            identity: identity.clone(),
                            response: DynamicToolCallResponse {
                                success: false,
                                cleanup_complete: true,
                                content_items: Vec::new(),
                            },
                        },
                    })
                    .await;
                assert!(ack.is_err());
            }
            _ => anyhow::bail!("unexpected restart stage {stage}"),
        }
        let dispatch = owner.dispatch(&generation, &request).await;
        assert_eq!(dispatch.is_ok(), stage == "restart-accepted");
        owner.poll().await;
        assert_eq!(owner.snapshots()[0].execution_count, 0);
        assert!(owner.snapshots()[0].process_id.is_none());
        transport.shutdown().await?;
        return Ok(());
    }

    let after_reap = Arc::new(Notify::new());
    owner.set_test_completion_gate(after_reap.clone());
    if stage != "issued" {
        assert!(owner.dispatch(&generation, &request).await?);
        timeout(DEADLINE, async {
            while !owner.snapshots()[0].reaped {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        assert_eq!(owner.snapshots()[0].execution_count, 1);
    }
    if stage == "cleaned" {
        // Withhold transport delivery after persisting the receipt. Only the
        // original server may deliver it after an owner disconnect.
        owner.disconnected();
        after_reap.notify_one();
        timeout(DEADLINE, async {
            while owner.poll().await[0].state != CallbackState::AckPending {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
    }
    // The synthetic request and bearer stay inside the fixture's private home.
    std::fs::write(attempt, serde_json::to_vec(&(request, identity))?)?;
    println!("{CHILD_READY}");
    std::io::stdout().flush()?;
    tokio::time::sleep(Duration::from_secs(60)).await;
    anyhow::bail!("parent did not kill owner")
}

fn owner_command(fixture: &SocketFixture, stage: &str) -> Result<Command> {
    let mut cmd = Command::new(std::env::current_exe()?);
    cmd.args(["socket_owner_child", "--ignored", "--nocapture"])
        .env("WOPS_TEST_SOCKET_HOME", fixture.codex_home.path())
        .env("WOPS_TEST_SOCKET_REPO", fixture.repo.path())
        .env(
            "WOPS_TEST_SOCKET_ENDPOINT",
            format!("ws://{}", fixture.address),
        )
        .env("WOPS_TEST_SOCKET_GENERATION", &fixture.generation)
        .env("WOPS_TEST_SOCKET_STAGE", stage)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    Ok(cmd)
}

async fn start_owner(
    fixture: &SocketFixture,
    stage: &str,
) -> Result<(Child, DynamicToolCleanupIdentity)> {
    let mut child = owner_command(fixture, stage)?
        .stdout(Stdio::piped())
        .spawn()?;
    let mut lines = BufReader::new(child.stdout.take().context("missing owner pipe")?).lines();
    timeout(DEADLINE, async {
        while let Some(line) = lines.next_line().await? {
            if line.ends_with(CHILD_READY) {
                return Ok(());
            }
        }
        anyhow::bail!("owner exited before reaching stage {stage}")
    })
    .await??;
    let (_, identity): (ServerRequest, DynamicToolCleanupIdentity) = serde_json::from_slice(
        &std::fs::read(fixture.codex_home.path().join("fixture-attempt.json"))?,
    )?;
    Ok((child, identity))
}

async fn kill_process(child: &mut Child) -> Result<()> {
    child.kill().await?;
    assert_eq!(child.wait().await?.signal(), Some(libc::SIGKILL));
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum Crash {
    Owner,
    Server,
    Both,
}

async fn exercise_crash(fixture: &mut SocketFixture, crash: Crash, stage: &str) -> Result<()> {
    let (mut original_owner, id) = start_owner(fixture, stage).await?;
    let inspect = || {
        CallbackJournal::inspect(
            fixture.codex_home.path(),
            &id.thread_id,
            &id.turn_id,
            &id.call_id,
        )
    };
    let before = inspect().await?;
    assert_eq!(before.state, stage);
    assert_eq!(before.cleanup_result.is_some(), stage == "cleaned");

    // When both die, stop the server first so it cannot deliver during shutdown.
    if crash != Crash::Owner {
        kill_process(&mut fixture.process).await?;
    }
    if crash != Crash::Server {
        kill_process(&mut original_owner).await?;
    }
    let next_stage = if crash != Crash::Owner {
        let program = PathBuf::from(std::env::var("WOPS_TEST_APP_SERVER_BIN")?);
        (
            fixture.process,
            fixture.address,
            fixture.generation,
            fixture.stderr_drain,
        ) = SocketFixture::launch(
            &program,
            fixture.home.path(),
            fixture.codex_home.path(),
            fixture.repo.path(),
        )
        .await?;
        "restart-new-server"
    } else {
        let observer = SocketFixture::connect(format!("ws://{}", fixture.address)).await?;
        let handle = observer.request_handle();
        let expected = if stage == "cleaned" {
            DynamicToolCleanupStatus::Acknowledged
        } else {
            DynamicToolCleanupStatus::OwnerDetached
        };
        timeout(DEADLINE, async {
            loop {
                if read_status(&handle, &id).await? == expected {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await??;
        observer.shutdown().await?;
        if stage == "cleaned" {
            "restart-accepted"
        } else {
            "restart-detached"
        }
    };
    let output = timeout(DEADLINE, owner_command(fixture, next_stage)?.output()).await??;
    anyhow::ensure!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "restarted owner failed its recovery assertions at {stage}/{next_stage}"
    );
    let after = inspect().await?;
    assert_eq!(
        after.state,
        if next_stage == "restart-accepted" {
            "accepted"
        } else {
            stage
        }
    );
    assert_eq!(after.server_generation, before.server_generation);
    assert_eq!(after.request_id, before.request_id);
    assert_eq!(after.cleanup_result, before.cleanup_result);
    if let Some(program) = std::env::var_os("WOPS_TEST_CODEX_BIN") {
        let cli = Command::new(program)
            .args([
                "debug",
                "sovereign-callback-status",
                "--thread",
                &id.thread_id,
                "--turn",
                &id.turn_id,
                "--call",
                &id.call_id,
            ])
            .env("CODEX_HOME", fixture.codex_home.path())
            .output()
            .await?;
        anyhow::ensure!(
            cli.status.success(),
            "candidate CLI could not inspect the recovered attempt"
        );
        let value: serde_json::Value = serde_json::from_slice(&cli.stdout)?;
        assert_eq!(value, serde_json::to_value(&after)?);
        assert!(!String::from_utf8_lossy(&cli.stdout).contains(&id.capability));
    }
    if crash == Crash::Server {
        kill_process(&mut original_owner).await?;
    }
    Ok(())
}

async fn exercise_boundaries(crash: Crash) -> Result<()> {
    for stage in ["issued", "claimed", "cleaned"] {
        let mut fixture = SocketFixture::start().await?;
        let result = exercise_crash(&mut fixture, crash, stage).await;
        fixture.stop().await?;
        result?;
    }
    Ok(())
}

#[tokio::test]
async fn original_server_recovers_only_a_committed_receipt_after_sigkill() -> Result<()> {
    exercise_boundaries(Crash::Owner).await
}

#[tokio::test]
async fn replacement_server_rejects_the_original_request_after_sigkill() -> Result<()> {
    exercise_boundaries(Crash::Server).await
}

#[tokio::test]
async fn restarted_client_and_server_preserve_pending_attempt_without_replay() -> Result<()> {
    exercise_boundaries(Crash::Both).await
}
