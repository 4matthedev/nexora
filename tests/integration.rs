//! End-to-end run lifecycle against a fake agent that emits canned NDJSON.
//! No real model, network, or API key needed.

use std::time::Duration;

use nexora::spawn::{Runner, ServerEvent, StartRun};
use nexora::store::{RunStatus, Store};
use tokio::sync::broadcast;
use uuid::Uuid;

/// The metis NDJSON contract, canned.
const CANNED: &str = concat!(
    r#"{"step":1,"type":"step"}"#,
    "\n",
    r#"{"step":1,"type":"text","text":"thinking..."}"#,
    "\n",
    r#"{"step":1,"type":"tool_call","tool":"shell","args":{"cmd":"ls"}}"#,
    "\n",
    r#"{"step":1,"type":"tool_result","tool":"shell","result":"file.txt","duration_ms":12}"#,
    "\n",
    r#"{"step":2,"type":"done","text":"all good"}"#,
);

/// Write an executable fake-agent script into a fresh temp dir; returns its
/// path plus the temp dir (caller cleans up).
fn fake_agent(body: &str) -> (String, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("nexora-it-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("fake-agent.sh");
    std::fs::write(&path, format!("#!/usr/bin/env bash\nset -e\n{body}\n")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    (path.to_string_lossy().into_owned(), dir)
}

fn setup() -> (Runner, broadcast::Receiver<ServerEvent>, std::path::PathBuf) {
    let data = std::env::temp_dir().join(format!("nexora-data-{}", Uuid::new_v4()));
    let store = Store::new(&data).unwrap();
    let (tx, rx) = broadcast::channel::<ServerEvent>(64);
    (Runner::new(store, tx), rx, data)
}

/// Wait for the terminal Status broadcast for `id`.
async fn wait_status(rx: &mut broadcast::Receiver<ServerEvent>, id: Uuid) -> RunStatus {
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(15), rx.recv())
            .await
            .expect("timed out waiting for run status")
            .expect("channel closed");
        if let ServerEvent::Status { run_id, status } = ev {
            if run_id == id {
                return status;
            }
        }
    }
}

fn start_req(agent: &str, task: &str) -> StartRun {
    StartRun {
        task: task.to_string(),
        agent: agent.to_string(),
        model: None,
        base_url: None,
        api_key: None,
        dir: None,
    }
}

#[tokio::test]
async fn run_completes_and_persists() {
    let (agent, agent_dir) = fake_agent(&format!("cat <<'EOF'\n{CANNED}\nEOF"));
    let (runner, mut rx, data_dir) = setup();

    let id = runner.start(start_req(&agent, "do the thing")).unwrap();
    assert_eq!(wait_status(&mut rx, id).await, RunStatus::Done);

    let run = runner.store().get(id).unwrap().unwrap();
    assert_eq!(run.meta.status, RunStatus::Done);
    assert_eq!(run.events.len(), 5);
    assert!(run.meta.ended_at.is_some());
    // The file on disk agrees with memory.
    let on_disk = Store::new(&data_dir).unwrap().get(id).unwrap().unwrap();
    assert_eq!(on_disk.events.len(), 5);

    std::fs::remove_dir_all(&agent_dir).ok();
    std::fs::remove_dir_all(&data_dir).ok();
}

#[tokio::test]
async fn stop_kills_run() {
    let (agent, agent_dir) = fake_agent("sleep 30");
    let (runner, mut rx, data_dir) = setup();

    let id = runner.start(start_req(&agent, "long task")).unwrap();
    assert!(runner.stop(id), "stop should signal a running run");
    assert_eq!(wait_status(&mut rx, id).await, RunStatus::Killed);

    let run = runner.store().get(id).unwrap().unwrap();
    assert_eq!(run.meta.status, RunStatus::Killed);

    std::fs::remove_dir_all(&agent_dir).ok();
    std::fs::remove_dir_all(&data_dir).ok();
}

#[tokio::test]
async fn agent_exiting_without_terminal_event_is_error() {
    // Emits one event then exits 3 without done/error.
    let (agent, agent_dir) = fake_agent("echo '{\"step\":1,\"type\":\"step\"}'\nexit 3");
    let (runner, mut rx, data_dir) = setup();

    let id = runner.start(start_req(&agent, "crashy")).unwrap();
    assert_eq!(wait_status(&mut rx, id).await, RunStatus::Error);

    let run = runner.store().get(id).unwrap().unwrap();
    let last = run.events.last().unwrap();
    assert!(matches!(last, nexora::events::AgentEvent::Error { .. }));

    std::fs::remove_dir_all(&agent_dir).ok();
    std::fs::remove_dir_all(&data_dir).ok();
}