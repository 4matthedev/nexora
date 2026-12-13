//! End-to-end run lifecycle against a fake agent that emits canned NDJSON.
//! No real model, network, or API key needed.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use nexora::auth::Auth;
use nexora::index::Index;
use nexora::pipeline::{PipelineRunner, PipelineStatus, PipelineStore, StartPipeline};
use nexora::server::{router, AppState};
use nexora::spawn::{Runner, ServerEvent, StartRun};
use nexora::store::{RunStatus, Store};
use tokio::sync::broadcast;
use tower::ServiceExt;
use uuid::Uuid;

/// Build a fully-wired router over a fresh temp data dir, with `auth` as given.
/// Used to exercise the auth middleware end-to-end without a network listener.
fn auth_router(auth: Option<Arc<Auth>>) -> axum::Router {
    let data = std::env::temp_dir().join(format!("nexora-auth-it-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&data).unwrap();
    let index = Arc::new(Index::new(&data).unwrap());
    let store = Store::new(&data, index.clone()).unwrap();
    let (tx, _rx) = broadcast::channel::<ServerEvent>(64);
    let runner = Arc::new(Runner::new(store, tx.clone()));
    let pipelines = Arc::new(PipelineRunner::new(
        PipelineStore::new(&data, index).unwrap(),
        runner.clone(),
        tx,
    ));
    router(AppState {
        runner,
        pipelines,
        auth,
    })
}

/// Open a store over `data` with its own index connection (for assertions that
/// re-read from disk in a test). The index reconciles from the JSONL files.
fn open_store(data: &std::path::Path) -> Store {
    Store::new(data, Arc::new(Index::new(data).unwrap())).unwrap()
}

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
    let index = Arc::new(Index::new(&data).unwrap());
    let store = Store::new(&data, index).unwrap();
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
        session: None,
        system: None,
        auto_approve: false,
        pipeline: None,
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
    let on_disk = open_store(&data_dir).get(id).unwrap().unwrap();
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
async fn stop_kills_whole_process_group() {
    // Agent spawns a background grandchild (`sleep 30`) that inherits stdout.
    // If stop only killed the agent, the grandchild would survive and keep the
    // stdout pipe open — the run would never reach a terminal status.
    let pidfile = std::env::temp_dir().join(format!("nexora-pid-{}", Uuid::new_v4()));
    let body = format!("sleep 30 & echo $! > {}\nwait", pidfile.display());
    let (agent, agent_dir) = fake_agent(&body);
    let (runner, mut rx, data_dir) = setup();

    let id = runner.start(start_req(&agent, "long task")).unwrap();
    // Wait until the agent has spawned the grandchild and recorded its pid.
    for _ in 0..200 {
        if pidfile.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(pidfile.exists(), "agent should have spawned a grandchild");

    assert!(runner.stop(id), "stop should signal a running run");
    // Reaching Killed requires stdout EOF, i.e. every writer (agent +
    // grandchild) is dead — so this also proves the group was killed.
    assert_eq!(wait_status(&mut rx, id).await, RunStatus::Killed);

    // The grandchild must be gone, not orphaned.
    let pid = std::fs::read_to_string(&pidfile).unwrap().trim().to_string();
    let mut gone = false;
    for _ in 0..100 {
        let alive = std::process::Command::new("kill")
            .arg("-0")
            .arg(&pid)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if !alive {
            gone = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(gone, "grandchild {pid} should have been killed with the process group");

    std::fs::remove_file(&pidfile).ok();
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

#[tokio::test]
async fn pipeline_runs_stages_sequentially_and_links_runs() {
    let (agent, agent_dir) = fake_agent(&format!("cat <<'EOF'\n{CANNED}\nEOF"));
    let data = std::env::temp_dir().join(format!("nexora-data-{}", Uuid::new_v4()));
    // One index shared by both stores, exactly as main.rs wires them.
    let index = Arc::new(Index::new(&data).unwrap());
    let store = Store::new(&data, index.clone()).unwrap();
    let (tx, _rx) = broadcast::channel::<ServerEvent>(64);
    let runner = std::sync::Arc::new(Runner::new(store, tx.clone()));
    let pipelines = PipelineRunner::new(PipelineStore::new(&data, index).unwrap(), runner.clone(), tx);

    let id = pipelines
        .start(StartPipeline {
            name: None,
            tasks: vec!["first stage".into(), "second stage".into()],
            agent: agent.clone(),
            model: None,
            base_url: None,
            api_key: None,
            dir: None,
            auto_approve: false,
        })
        .unwrap();

    // Poll until the pipeline reaches a terminal status.
    let pipeline = loop {
        let p = pipelines.store().get(id).unwrap().unwrap();
        if p.meta.status != PipelineStatus::Running {
            break p;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(pipeline.meta.status, PipelineStatus::Done);
    assert_eq!(pipeline.meta.stages.len(), 2);
    assert!(pipeline.meta.stages.iter().all(|s| s.status == nexora::pipeline::StageStatus::Done));
    // Every stage is a real run, linked back to this pipeline.
    for (i, stage) in pipeline.meta.stages.iter().enumerate() {
        let run_id = stage.run_id.unwrap();
        let run = runner.store().get(run_id).unwrap().unwrap();
        assert_eq!(run.meta.status, RunStatus::Done);
        assert_eq!(run.meta.pipeline_id, Some(id));
        assert_eq!(run.meta.stage, Some(i));
    }

    std::fs::remove_dir_all(&agent_dir).ok();
    std::fs::remove_dir_all(&data).ok();
}

// ---------- auth ----------

#[tokio::test]
async fn auth_gates_routes_when_enabled() {
    let app = auth_router(Some(Arc::new(Auth { token: "t0ken".into() })));

    // Public routes need no token.
    let res = app
        .clone()
        .oneshot(Request::builder().uri("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let res = app
        .clone()
        .oneshot(Request::builder().uri("/login").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // Gated: the dashboard redirects to /login; machine endpoints get 401.
    let res = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::SEE_OTHER);
    assert_eq!(res.headers().get(header::LOCATION).unwrap().to_str().unwrap(), "/login");
    let res = app
        .clone()
        .oneshot(Request::builder().uri("/fragment").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // Valid cookie passes; valid bearer passes; wrong bearer is rejected.
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/")
                .header(header::COOKIE, "nexora_session=t0ken")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fragment")
                .header(header::AUTHORIZATION, "Bearer t0ken")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fragment")
                .header(header::AUTHORIZATION, "Bearer wrong")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn auth_disabled_passes_everything() {
    // The loopback default: no auth, every route reachable (v1 posture).
    let app = auth_router(None);
    let res = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let res = app
        .oneshot(Request::builder().uri("/fragment").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}