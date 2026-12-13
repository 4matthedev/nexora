//! Pipelines (v2): sequential agent stages sharing one named metis session,
//! so later stages see what earlier stages did. Each stage is an ordinary
//! run — own JSONL file, transcript, and stop path — linked back to the
//! pipeline by `pipeline_id` + `stage` on the run meta.
//!
//! The API key is never persisted: it lives only inside the pipeline task
//! for the duration of the run and is handed to agents via the
//! `METIS_API_KEY` environment variable (never argv).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc};
use uuid::Uuid;

use crate::index::Index;
use crate::spawn::{Runner, ServerEvent, StartRun};
use crate::store::RunStatus;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PipelineStatus {
    Running,
    Done,
    Error,
    Killed,
}

impl PipelineStatus {
    pub fn label(&self) -> &'static str {
        match self {
            PipelineStatus::Running => "running",
            PipelineStatus::Done => "done",
            PipelineStatus::Error => "error",
            PipelineStatus::Killed => "killed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StageStatus {
    Pending,
    Running,
    Done,
    Error,
    Killed,
}

impl StageStatus {
    pub fn label(&self) -> &'static str {
        match self {
            StageStatus::Pending => "pending",
            StageStatus::Running => "running",
            StageStatus::Done => "done",
            StageStatus::Error => "error",
            StageStatus::Killed => "killed",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageState {
    pub task: String,
    pub status: StageStatus,
    pub run_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineMeta {
    pub id: Uuid,
    pub name: Option<String>,
    pub agent: String,
    pub model: Option<String>,
    pub base_url: Option<String>,
    pub dir: Option<String>,
    pub auto_approve: bool,
    /// Shared metis session name; gives stages context continuity.
    pub session: String,
    pub stages: Vec<StageState>,
    pub status: PipelineStatus,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct Pipeline {
    pub meta: PipelineMeta,
}

impl PipelineMeta {
    /// Display formatters for templates (chrono types don't render nicely).
    pub fn started_fmt(&self) -> String {
        self.started_at.format("%Y-%m-%d %H:%M:%S UTC").to_string()
    }

    pub fn ended_fmt(&self) -> String {
        match self.ended_at {
            Some(t) => t.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
            None => "—".to_string(),
        }
    }

    pub fn duration_ms(&self) -> Option<u64> {
        match (self.started_at, self.ended_at) {
            (_, Some(end)) => Some((end - self.started_at).num_milliseconds().max(0) as u64),
            (start, None) if self.status == PipelineStatus::Running => {
                Some((chrono::Utc::now() - start).num_milliseconds().max(0) as u64)
            }
            _ => None,
        }
    }

    pub fn duration_fmt(&self) -> String {
        crate::store::format_duration(self.duration_ms())
    }
}

/// One JSONL file per pipeline under `<data-dir>/pipelines/<id>.jsonl`.
/// Small records, so every state change rewrites the file.
#[derive(Clone)]
pub struct PipelineStore {
    dir: PathBuf,
    /// Derived SQLite index (shared with the run store) so `list` is one query.
    index: Arc<Index>,
}

impl PipelineStore {
    pub fn new(data_dir: &Path, index: Arc<Index>) -> Result<PipelineStore> {
        let dir = data_dir.join("pipelines");
        std::fs::create_dir_all(&dir)
            .with_context(|| format!("creating pipeline directory {}", dir.display()))?;
        Ok(PipelineStore { dir, index })
    }

    fn path(&self, id: Uuid) -> PathBuf {
        self.dir.join(format!("{id}.jsonl"))
    }

    pub fn write(&self, meta: &PipelineMeta) -> Result<()> {
        #[derive(Serialize)]
        struct Wrapper<'a> {
            meta: &'a PipelineMeta,
        }
        let line = serde_json::to_string(&Wrapper { meta }).context("serializing pipeline")?;
        std::fs::write(self.path(meta.id), format!("{line}\n"))
            .with_context(|| format!("writing pipeline {}", meta.id))?;
        // Refresh the list cache; a failure is logged, not fatal (the file is
        // durable and reconciliation heals any drift).
        if let Err(e) = self.index.upsert_pipeline(meta) {
            eprintln!("nexora: index: failed to upsert pipeline {}: {e}", meta.id);
        }
        Ok(())
    }

    pub fn get(&self, id: Uuid) -> Result<Option<Pipeline>> {
        let path = self.path(id);
        if !path.exists() {
            return Ok(None);
        }
        let content =
            std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
        let first = content.lines().next().context("pipeline file is empty")?;
        #[derive(Deserialize)]
        struct Wrapper {
            meta: PipelineMeta,
        }
        let meta: PipelineMeta = serde_json::from_str::<Wrapper>(first)
            .with_context(|| format!("parsing pipeline {}", id))?
            .meta;
        Ok(Some(Pipeline { meta }))
    }

    /// All pipelines, newest first. Served from the SQLite index (one query)
    /// rather than reading every file; detail views use `get`, which reads the
    /// JSONL file.
    pub fn list(&self) -> Result<Vec<Pipeline>> {
        Ok(self
            .index
            .list_pipelines()?
            .into_iter()
            .map(|meta| Pipeline { meta })
            .collect())
    }
}

/// What the dashboard sends to start a pipeline.
pub struct StartPipeline {
    pub name: Option<String>,
    /// One task per stage, executed in order.
    pub tasks: Vec<String>,
    pub agent: String,
    pub model: Option<String>,
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    pub dir: Option<String>,
    pub auto_approve: bool,
}

pub struct PipelineRunner {
    store: PipelineStore,
    runner: Arc<Runner>,
    tx: broadcast::Sender<ServerEvent>,
    /// Per-pipeline stop signals, keyed by pipeline id.
    stops: Arc<Mutex<HashMap<Uuid, mpsc::Sender<()>>>>,
}

impl PipelineRunner {
    pub fn new(store: PipelineStore, runner: Arc<Runner>, tx: broadcast::Sender<ServerEvent>) -> PipelineRunner {
        PipelineRunner {
            store,
            runner,
            tx,
            stops: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn store(&self) -> &PipelineStore {
        &self.store
    }

    /// Start a pipeline: create the record, then run stages sequentially in
    /// a background task. Returns the pipeline id immediately.
    pub fn start(&self, req: StartPipeline) -> Result<Uuid> {
        if req.tasks.is_empty() {
            anyhow::bail!("pipeline needs at least one task");
        }
        let id = Uuid::new_v4();
        let meta = PipelineMeta {
            id,
            name: req.name.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()),
            agent: req.agent.clone(),
            model: req.model.clone(),
            base_url: req.base_url.clone(),
            dir: req.dir.clone(),
            auto_approve: req.auto_approve,
            session: format!("nexora-{id}"),
            stages: req
                .tasks
                .iter()
                .map(|t| StageState {
                    task: t.clone(),
                    status: StageStatus::Pending,
                    run_id: None,
                })
                .collect(),
            status: PipelineStatus::Running,
            started_at: Utc::now(),
            ended_at: None,
        };
        self.store.write(&meta)?;

        let (stop_tx, stop_rx) = mpsc::channel::<()>(1);
        self.stops.lock().unwrap().insert(id, stop_tx);

        let store = self.store.clone();
        let runner = self.runner.clone();
        let tx = self.tx.clone();
        let stop = StopHandle { registry: self.stops.clone(), rx: stop_rx };
        // The API key moves into the task and is never written to disk.
        let api_key = req.api_key;
        tokio::spawn(async move {
            run_pipeline(id, meta, api_key, runner, store, tx, stop).await;
        });
        Ok(id)
    }

    /// Signal a running pipeline to stop. Kills the current stage and marks
    /// the pipeline killed. Returns false if it is not running.
    pub fn stop(&self, id: Uuid) -> bool {
        let stops = self.stops.lock().unwrap();
        match stops.get(&id) {
            Some(tx) => tx.try_send(()).is_ok(),
            None => false,
        }
    }
}

/// Stop plumbing for one pipeline: the registry (to clean up on finish) and
/// the receiver the stage loop selects on.
struct StopHandle {
    registry: Arc<Mutex<HashMap<Uuid, mpsc::Sender<()>>>>,
    rx: mpsc::Receiver<()>,
}

/// Run all stages in order. A stage failure or a stop ends the pipeline;
/// remaining stages stay pending (killed) or untouched.
async fn run_pipeline(
    id: Uuid,
    mut meta: PipelineMeta,
    api_key: Option<String>,
    runner: Arc<Runner>,
    store: PipelineStore,
    tx: broadcast::Sender<ServerEvent>,
    mut stop: StopHandle,
) {
    let mut stop_signaled = false;
    let mut final_status = PipelineStatus::Done;

    // Index-based (not iter_mut) so each stage mutation's borrow ends before
    // the next `store.write(&meta)`.
    for i in 0..meta.stages.len() {
        if stop_signaled {
            meta.stages[i].status = StageStatus::Killed;
            final_status = PipelineStatus::Killed;
            break;
        }

        meta.stages[i].status = StageStatus::Running;
        if let Err(e) = store.write(&meta) {
            eprintln!("nexora: pipeline {id}: failed to persist stage state: {e}");
        }
        let _ = tx.send(ServerEvent::Pipeline {
            pipeline_id: id,
            phase: "stage".into(),
            stage: Some(i),
        });

        // Subscribe BEFORE starting so the stage's terminal status can't be
        // missed between start and subscribe.
        let status_rx = tx.subscribe();
        let run_req = StartRun {
            task: meta.stages[i].task.clone(),
            agent: meta.agent.clone(),
            model: meta.model.clone(),
            base_url: meta.base_url.clone(),
            api_key: api_key.clone(),
            dir: meta.dir.clone(),
            session: Some(meta.session.clone()),
            system: None,
            auto_approve: meta.auto_approve,
            pipeline: Some((id, i)),
        };
        let run_id = match runner.start(run_req) {
            Ok(run_id) => run_id,
            Err(e) => {
                eprintln!("nexora: pipeline {id}: stage {i} failed to start: {e}");
                meta.stages[i].status = StageStatus::Error;
                final_status = PipelineStatus::Error;
                break;
            }
        };
        meta.stages[i].run_id = Some(run_id);
        if let Err(e) = store.write(&meta) {
            eprintln!("nexora: pipeline {id}: failed to persist stage state: {e}");
        }

        let status = wait_stage(run_id, status_rx, &runner, &mut stop.rx, &mut stop_signaled).await;
        meta.stages[i].status = match status {
            RunStatus::Done => StageStatus::Done,
            RunStatus::Error => StageStatus::Error,
            RunStatus::Killed => StageStatus::Killed,
            RunStatus::Running => StageStatus::Error, // unreachable
        };
        if let Err(e) = store.write(&meta) {
            eprintln!("nexora: pipeline {id}: failed to persist stage state: {e}");
        }
        let _ = tx.send(ServerEvent::Pipeline {
            pipeline_id: id,
            phase: "stage".into(),
            stage: Some(i),
        });

        match meta.stages[i].status {
            StageStatus::Done => continue,
            StageStatus::Killed => {
                final_status = PipelineStatus::Killed;
                break;
            }
            _ => {
                final_status = PipelineStatus::Error;
                break;
            }
        }
    }

    meta.status = final_status;
    meta.ended_at = Some(Utc::now());
    if let Err(e) = store.write(&meta) {
        eprintln!("nexora: pipeline {id}: failed to finalize: {e}");
    }
    stop.registry.lock().unwrap().remove(&id);
    let _ = tx.send(ServerEvent::Pipeline {
        pipeline_id: id,
        phase: "status".into(),
        stage: None,
    });
}

/// Wait for a stage run's terminal status, forwarding any pipeline-stop
/// signal to the run (which kills the child and reports Killed).
async fn wait_stage(
    run_id: Uuid,
    mut status_rx: broadcast::Receiver<ServerEvent>,
    runner: &Runner,
    stop_rx: &mut mpsc::Receiver<()>,
    stop_signaled: &mut bool,
) -> RunStatus {
    loop {
        tokio::select! {
            ev = status_rx.recv() => {
                match ev {
                    Ok(ServerEvent::Status { run_id: rid, status }) if rid == run_id => return status,
                    Ok(_) => {}
                    // Channel closed without a status: treat as error.
                    Err(_) => return RunStatus::Error,
                }
            }
            // Precondition keeps this branch disabled after the first signal.
            _ = stop_rx.recv(), if !*stop_signaled => {
                *stop_signaled = true;
                runner.stop(run_id);
            }
        }
    }
}