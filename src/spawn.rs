//! Running agent processes and streaming their NDJSON output into runs.
//!
//! The reader task owns a spawned agent end to end: it reads stdout line by
//! line, parses each line into an AgentEvent, appends it to the run file, and
//! broadcasts to SSE subscribers. It is the ONLY writer of a run file and the
//! only one that reaps the process, so status updates never race with event
//! appends and no zombies are left behind.
//!
//! Stopping works through a per-run channel: `stop()` signals the reader,
//! which kills the child and lets the normal EOF → wait → finalize path run.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use serde::Serialize;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::{broadcast, mpsc};
use uuid::Uuid;

use crate::events::AgentEvent;
use crate::store::{RunStatus, StoredRun, Store};

/// What the dashboard sends to start a run.
#[derive(Debug, Clone)]
pub struct StartRun {
    pub task: String,
    pub agent: String,
    pub model: Option<String>,
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    pub dir: Option<String>,
    /// Named metis session for context continuity (pipeline stages share one).
    pub session: Option<String>,
    /// System prompt override (per-stage roles).
    pub system: Option<String>,
    /// Run dangerous tool calls without asking (unattended stages need it).
    pub auto_approve: bool,
    /// Pipeline linkage: (pipeline_id, stage_index).
    pub pipeline: Option<(Uuid, usize)>,
}

/// Events broadcast to SSE subscribers.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ServerEvent {
    Event { run_id: Uuid, event: AgentEvent },
    Status { run_id: Uuid, status: RunStatus },
    /// Pipeline progress: phase "stage" (stage field set) or "status" (final).
    Pipeline {
        pipeline_id: Uuid,
        phase: String,
        stage: Option<usize>,
    },
}

pub struct Runner {
    store: Store,
    tx: broadcast::Sender<ServerEvent>,
    /// Per-run stop signals, keyed by run id.
    stops: Arc<Mutex<HashMap<Uuid, mpsc::Sender<()>>>>,
}

impl Runner {
    pub fn new(store: Store, tx: broadcast::Sender<ServerEvent>) -> Runner {
        Runner {
            store,
            tx,
            stops: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn subscribe(&self) -> broadcast::Receiver<ServerEvent> {
        self.tx.subscribe()
    }

    /// Start an agent run: create the record, spawn the process, and stream.
    pub fn start(&self, req: StartRun) -> Result<Uuid> {
        let mut stored = self
            .store
            .create(
                &req.task,
                &req.agent,
                req.model.as_deref(),
                req.base_url.as_deref(),
                req.pipeline,
            )
            .context("creating run record")?;
        let id = stored.run.meta.id;

        let mut cmd = Command::new(&req.agent);
        cmd.arg("--json").arg("--once").arg(&req.task);
        if let Some(m) = &req.model {
            cmd.arg("--model").arg(m);
        }
        if let Some(u) = &req.base_url {
            cmd.arg("--base-url").arg(u);
        }
        // The key goes via the environment, never argv: argv is readable in
        // `ps` by every process on the machine. metis reads METIS_API_KEY as
        // the generic fallback for all providers.
        if let Some(k) = &req.api_key {
            cmd.env("METIS_API_KEY", k);
        }
        if let Some(s) = &req.session {
            cmd.arg("--session").arg(s);
        }
        if let Some(s) = &req.system {
            cmd.arg("--system").arg(s);
        }
        if req.auto_approve {
            cmd.arg("--auto-approve");
        }
        if let Some(d) = &req.dir {
            cmd.current_dir(d);
        }
        // Run the agent in its own process group so a stop can kill it *and*
        // any shell-tool subprocesses it spawned (they inherit stdout and
        // would otherwise keep the run alive after a stop). Unix only.
        #[cfg(unix)]
        cmd.process_group(0);
        // stderr is dropped for v1: the NDJSON contract on stdout carries
        // everything the dashboard needs; agent startup failures surface as
        // spawn errors or a synthetic error event below.
        cmd.stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true);

        let mut child = cmd.spawn().with_context(|| format!("spawning {}", req.agent))?;
        let stdout = child.stdout.take().context("child stdout missing")?;

        let (stop_tx, stop_rx) = mpsc::channel::<()>(1);
        self.stops.lock().unwrap().insert(id, stop_tx);

        let tx = self.tx.clone();
        let stops = self.stops.clone();
        tokio::spawn(async move {
            read_stream(id, child, stdout, &mut stored, &tx, &stops, stop_rx).await;
        });
        Ok(id)
    }

    /// Signal a running run to stop. Returns false if it is not running.
    pub fn stop(&self, id: Uuid) -> bool {
        let stops = self.stops.lock().unwrap();
        match stops.get(&id) {
            Some(tx) => tx.try_send(()).is_ok(),
            None => false,
        }
    }
}

/// Read the agent's stdout until EOF, then reap and finalize the run.
async fn read_stream(
    id: Uuid,
    mut child: tokio::process::Child,
    stdout: tokio::process::ChildStdout,
    stored: &mut StoredRun,
    tx: &broadcast::Sender<ServerEvent>,
    stops: &Arc<Mutex<HashMap<Uuid, mpsc::Sender<()>>>>,
    mut stop_rx: mpsc::Receiver<()>,
) {
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    let mut killed = false;
    let mut saw_terminal = false;

    loop {
        line.clear();
        tokio::select! {
            read = reader.read_line(&mut line) => {
                match read {
                    Ok(0) => break, // EOF: process closed stdout
                    Ok(_) => {
                        if let Some(ev) = AgentEvent::parse_line(&line) {
                            saw_terminal |= ev.is_terminal();
                            if let Err(e) = stored.push_event(&ev) {
                                eprintln!("nexora: run {id}: failed to persist event: {e}");
                            }
                            let _ = tx.send(ServerEvent::Event { run_id: id, event: ev });
                        }
                    }
                    Err(e) => {
                        eprintln!("nexora: run {id}: stdout read error: {e}");
                        break;
                    }
                }
            }
            _ = stop_rx.recv() => {
                // Operator asked to stop: kill the agent's whole process group
                // (child + any shell-tool subprocesses) so stdout hits EOF.
                killed = true;
                #[cfg(unix)]
                if let Some(pid) = child.id() {
                    // Child is the group leader (process_group(0) at spawn).
                    unsafe { libc::killpg(pid as libc::pid_t, libc::SIGKILL); }
                }
                let _ = child.start_kill();
            }
        }
    }

    let exit = child.wait().await;
    stops.lock().unwrap().remove(&id);

    let status = if killed {
        RunStatus::Killed
    } else if saw_terminal {
        // Last terminal event decides: Done or Error.
        match stored.run.events.last() {
            Some(AgentEvent::Error { .. }) => RunStatus::Error,
            _ => RunStatus::Done,
        }
    } else {
        // Process ended without a terminal event (crash, bad model endpoint).
        // Record why, so the transcript explains itself.
        let reason = match &exit {
            Ok(s) => format!("process exited ({s}) without a terminal event"),
            Err(e) => format!("process failed: {e}"),
        };
        let ev = AgentEvent::Error { step: 0, error: reason };
        let _ = stored.push_event(&ev);
        let _ = tx.send(ServerEvent::Event { run_id: id, event: ev });
        RunStatus::Error
    };

    if let Err(e) = stored.set_status(status) {
        eprintln!("nexora: run {id}: failed to set status: {e}");
    }
    let _ = tx.send(ServerEvent::Status { run_id: id, status });
}