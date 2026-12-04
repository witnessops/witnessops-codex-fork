//! Observe a real gRPC helper exit while a foreground cell operation is pending.
use super::CodeModeHostRecorder;
use super::ProcessOwnedGrpcCodeModeSessionProvider;
use super::TEST_TIMEOUT;
use super::execute;
use anyhow::Result;
use codex_code_mode::CodeModeSessionProvider;
use codex_code_mode::ExecuteRequest;
use codex_code_mode::FunctionCallOutputContentItem;
use codex_code_mode::NoopCodeModeSessionDelegate;
use codex_code_mode::RuntimeResponse;
use codex_code_mode::WaitRequest;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncBufReadExt;
use tokio::io::BufReader;
use tokio::io::Lines;
use tokio::process::Child;
use tokio::process::ChildStdout;
use tokio::process::Command;
use tokio::time::timeout;
// The observer only sends SIGSTOP through the pinned pidfd. Production timeout
// handling must kill/reap the helper; the observer never sends a kill signal.
const WATCH_SCRIPT: &str = r#"
import os,sys,json,signal,select
pid=int(sys.argv[1]); expected_exe=sys.argv[2]; expected_parent=int(sys.argv[3]); stop=sys.argv[4]=='stop'
def identity():
    raw=open('/proc/%s/stat'%pid).read().rsplit(') ',1)[1].split()
    return raw[0],int(raw[1]),raw[19]
assert os.readlink('/proc/%s/exe'%pid)==expected_exe
state,parent,start=identity(); assert parent==expected_parent
fd=os.pidfd_open(pid,0)
assert identity()[2]==start
if stop:
    signal.pidfd_send_signal(fd,signal.SIGSTOP,None,0)
    while identity()[0]!='T': os.sched_yield()
threads=sorted(int(n) for n in os.listdir('/proc/%s/task'%pid))
print(json.dumps({'phase':'ready','pid':pid,'start_time_ticks':start,'parent_pid':parent,'exe':expected_exe,'pidfd_open':True,'signal':'SIGSTOP' if stop else None,'stopped':identity()[0]=='T','thread_ids':threads}),flush=True)
poll=select.poll(); poll.register(fd,select.POLLIN); events=poll.poll()
assert any(event_fd==fd and flags&select.POLLIN for event_fd,flags in events)
while True:
    try:
        if identity()[2]!=start: break
    except (FileNotFoundError, ProcessLookupError): break
    os.sched_yield()
print(json.dumps({'phase':'exited','pid':pid,'start_time_ticks':start,'pidfd_exit_observed':True,'same_process_identity_reaped':True}),flush=True)
os.close(fd)
"#;

struct ExitObserver {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
    ready: Value,
}

async fn observe(pid: u32, host: &std::path::Path, stop: bool) -> ExitObserver {
    let mut child = Command::new("/usr/bin/python3")
        .args(["-u", "-c", WATCH_SCRIPT])
        .arg(pid.to_string())
        .arg(host)
        .arg(std::process::id().to_string())
        .arg(if stop { "stop" } else { "watch" })
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let ready: Value = serde_json::from_str(
        &lines
            .next_line()
            .await
            .unwrap()
            .expect("observer readiness"),
    )
    .unwrap();
    assert_eq!(ready["phase"], "ready");
    assert_eq!(ready["stopped"], stop);
    ExitObserver {
        child,
        lines,
        ready,
    }
}

async fn exited(mut observer: ExitObserver) -> Value {
    let result: Value = serde_json::from_str(
        &observer
            .lines
            .next_line()
            .await
            .unwrap()
            .expect("kernel exit observation"),
    )
    .unwrap();
    assert_eq!(result["phase"], "exited");
    assert_eq!(result["pid"], observer.ready["pid"]);
    assert_eq!(
        result["start_time_ticks"],
        observer.ready["start_time_ticks"]
    );
    assert_eq!(result["pidfd_exit_observed"], true);
    assert_eq!(result["same_process_identity_reaped"], true);
    assert!(observer.child.wait().await.unwrap().success());
    json!({"ready":observer.ready,"exit":result})
}

async fn exercise(terminate: bool) -> Result<()> {
    let recorder = CodeModeHostRecorder::new()?;
    let program = codex_utils_cargo_bin::cargo_bin("codex-code-mode-host")?.canonicalize()?;
    let provider = ProcessOwnedGrpcCodeModeSessionProvider::with_host_program(recorder.program());
    let session = provider
        .create_session()
        .await
        .map_err(anyhow::Error::msg)?;
    let call = session
        .execute(
            ExecuteRequest {
                tool_call_id: "timeout".into(),
                enabled_tools: Vec::new(),
                source: "text('started'); yield_control(); await new Promise(() => {});".into(),
                yield_time_ms: Some(5_000),
                max_output_tokens: None,
            },
            Arc::new(NoopCodeModeSessionDelegate),
            /*preempt*/ None,
        )
        .await
        .map_err(anyhow::Error::msg)?;
    let id = call.cell_id.clone();
    assert!(matches!(
        call.initial_response().await.map_err(anyhow::Error::msg)?,
        RuntimeResponse::Yielded { .. }
    ));
    let pid = recorder.pid()?;
    let observer = timeout(TEST_TIMEOUT, observe(pid, &program, /*stop*/ true)).await?;
    let wait = || WaitRequest {
        cell_id: id.clone(),
        yield_time_ms: 0,
        max_output_tokens: None,
    };
    let failed = timeout(Duration::from_secs(75), async {
        if terminate {
            session.terminate(id.clone().into()).await
        } else {
            session.wait(wait(), /*preempt*/ None).await
        }
    })
    .await?;
    assert!(
        failed.is_err(),
        "a suspended helper cannot complete the operation"
    );
    timeout(TEST_TIMEOUT, exited(observer)).await?;
    assert_eq!(recorder.invocations()?.len(), 1);
    let result = execute(&session, "text('recovered');").await;
    if let Err(error) = result.as_ref() {
        assert!(
            error
                .to_string()
                .contains("Stored values and running cells were lost"),
            "{error}"
        );
    }
    let recovered = match result {
        Ok(output) => output,
        Err(_) => execute(&session, "text('recovered');").await?,
    };
    assert_eq!(
        recovered,
        vec![FunctionCallOutputContentItem::InputText {
            text: "recovered".into()
        }]
    );
    assert!(
        session
            .wait(wait(), /*preempt*/ None)
            .await
            .unwrap_err()
            .contains("stale")
    );
    assert!(
        session
            .terminate(id.into())
            .await
            .unwrap_err()
            .contains("stale")
    );
    assert_eq!(recorder.invocations()?.len(), 2);
    let replacement = recorder.pid()?;
    assert_ne!(replacement, pid);
    let replacement_observer =
        timeout(TEST_TIMEOUT, observe(replacement, &program, /*stop*/ false)).await?;
    session.shutdown().await.map_err(anyhow::Error::msg)?;
    drop(session);
    drop(provider);
    timeout(TEST_TIMEOUT, exited(replacement_observer)).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires the real local code-mode host and its keepalive deadline"]
async fn sovereign_transport_timeout_wait() -> Result<()> {
    exercise(/*terminate*/ false).await
}

#[tokio::test]
#[ignore = "requires the real local code-mode host and its keepalive deadline"]
async fn sovereign_transport_timeout_terminate() -> Result<()> {
    exercise(/*terminate*/ true).await
}
