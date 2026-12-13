//! Persistence: one NDJSON file per run under `<data-dir>/runs/<id>.jsonl`.
//!
//! Line 1 is the run metadata (`{"meta": {...}}`), every following line is an
//! AgentEvent. Append-only, so a crash never corrupts earlier records and a
//! partial final line is harmless (events.rs drops malformed lines).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::events::AgentEvent;
use crate::index::Index;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    Running,
    Done,
    Error,
    Killed,
}

impl RunStatus {
    pub fn label(&self) -> &'static str {
        match self {
            RunStatus::Running => "running",
            RunStatus::Done => "done",
            RunStatus::Error => "error",
            RunStatus::Killed => "killed",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunMeta {
    pub id: Uuid,
    pub task: String,
    pub agent: String,
    pub model: Option<String>,
    pub base_url: Option<String>,
    pub status: RunStatus,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    /// Set when this run is a stage of a pipeline (v2). `default` keeps
    /// pre-v2 run files loadable.
    #[serde(default)]
    pub pipeline_id: Option<Uuid>,
    /// 0-based stage index within the pipeline.
    #[serde(default)]
    pub stage: Option<usize>,
}

impl RunMeta {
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
}

#[derive(Debug, Clone)]
pub struct Run {
    pub meta: RunMeta,
    pub events: Vec<AgentEvent>,
}

impl Run {
    pub fn duration_ms(&self) -> Option<u64> {
        match (self.meta.started_at, self.meta.ended_at) {
            (_, Some(end)) => Some((end - self.meta.started_at).num_milliseconds().max(0) as u64),
            (start, None) if self.meta.status == RunStatus::Running => {
                Some((Utc::now() - start).num_milliseconds().max(0) as u64)
            }
            _ => None,
        }
    }

    /// Human-readable duration for templates ("842 ms", "12s", "3m 04s").
    pub fn duration_fmt(&self) -> String {
        format_duration(self.duration_ms())
    }
}

/// Shared duration formatting for runs and pipelines.
pub fn format_duration(ms: Option<u64>) -> String {
    match ms {
        None => "—".to_string(),
        Some(ms) if ms < 1_000 => format!("{ms} ms"),
        Some(ms) => {
            let s = ms / 1_000;
            if s < 60 {
                format!("{s}s")
            } else {
                format!("{}m {:02}s", s / 60, s % 60)
            }
        }
    }
}

/// A persisted run: the in-memory record plus its file on disk.
pub struct StoredRun {
    pub run: Run,
    path: PathBuf,
    /// Derived index, so status changes refresh the list view's cache.
    index: Arc<Index>,
}

pub struct Store {
    dir: PathBuf,
    /// Derived SQLite index (shared with the pipeline store) so `list` is one
    /// query instead of reading every file. JSONL remains the source of truth.
    index: Arc<Index>,
}

impl Store {
    pub fn new(data_dir: &Path, index: Arc<Index>) -> Result<Store> {
        let dir = data_dir.join("runs");
        std::fs::create_dir_all(&dir)
            .with_context(|| format!("creating run directory {}", dir.display()))?;
        Ok(Store { dir, index })
    }

    /// Create a new run record (status Running) and write its meta line.
    /// `pipeline` links the run to a pipeline stage: (pipeline_id, stage_index).
    pub fn create(
        &self,
        task: &str,
        agent: &str,
        model: Option<&str>,
        base_url: Option<&str>,
        pipeline: Option<(Uuid, usize)>,
    ) -> Result<StoredRun> {
        let id = Uuid::new_v4();
        let path = self.dir.join(format!("{id}.jsonl"));
        let meta = RunMeta {
            id,
            task: task.to_string(),
            agent: agent.to_string(),
            model: model.map(str::to_string),
            base_url: base_url.map(str::to_string),
            status: RunStatus::Running,
            started_at: Utc::now(),
            ended_at: None,
            pipeline_id: pipeline.map(|(id, _)| id),
            stage: pipeline.map(|(_, stage)| stage),
        };
        let mut file = std::fs::File::create(&path)
            .with_context(|| format!("creating run file {}", path.display()))?;
        write_meta_line(&mut file, &meta)?;
        // Index the new record so list views see it without a file scan. A
        // failed index write is logged, not fatal: the JSONL file is already
        // durable and reconciliation will pick this up later.
        if let Err(e) = self.index.upsert_run(&meta) {
            eprintln!("nexora: index: failed to upsert run {id}: {e}");
        }
        Ok(StoredRun {
            run: Run {
                meta,
                events: Vec::new(),
            },
            path,
            index: self.index.clone(),
        })
    }

    /// All runs, newest first. Served from the SQLite index (one query) rather
    /// than reading every file; events are not loaded here because list views
    /// don't render them. Detail views use `get`, which reads the JSONL file.
    pub fn list(&self) -> Result<Vec<Run>> {
        let metas = self.index.list_runs()?;
        Ok(metas
            .into_iter()
            .map(|meta| Run {
                meta,
                events: Vec::new(),
            })
            .collect())
    }

    pub fn get(&self, id: Uuid) -> Result<Option<Run>> {
        let path = self.dir.join(format!("{id}.jsonl"));
        if !path.exists() {
            return Ok(None);
        }
        Ok(Some(load_run(&path)?))
    }
}

impl StoredRun {
    /// Append one event to the file and the in-memory record.
    pub fn push_event(&mut self, ev: &AgentEvent) -> Result<()> {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.path)
            .with_context(|| format!("appending to {}", self.path.display()))?;
        let line = serde_json::to_string(ev).context("serializing event")?;
        writeln!(file, "{line}").context("writing event line")?;
        self.run.events.push(ev.clone());
        Ok(())
    }

    /// Update status (and ended_at for terminal statuses) in the meta line by
    /// rewriting the file: meta first, then all events. Runs are small, so a
    /// rewrite is simpler than maintaining a second index.
    pub fn set_status(&mut self, status: RunStatus) -> Result<()> {
        self.run.meta.status = status;
        if matches!(status, RunStatus::Done | RunStatus::Error | RunStatus::Killed)
            && self.run.meta.ended_at.is_none()
        {
            self.run.meta.ended_at = Some(Utc::now());
        }
        self.rewrite()?;
        // Keep the list cache in sync with the new status; a failure here is
        // logged, not fatal (the file is durable, reconciliation heals drift).
        if let Err(e) = self.index.upsert_run(&self.run.meta) {
            eprintln!("nexora: index: failed to update run status: {e}");
        }
        Ok(())
    }

    fn rewrite(&self) -> Result<()> {
        let mut out = String::new();
        out.push_str(&meta_line(&self.run.meta)?);
        out.push('\n');
        for ev in &self.run.events {
            out.push_str(&serde_json::to_string(ev)?);
            out.push('\n');
        }
        std::fs::write(&self.path, out).with_context(|| format!("rewriting {}", self.path.display()))
    }
}

fn meta_line(meta: &RunMeta) -> Result<String> {
    #[derive(Serialize)]
    struct Wrapper<'a> {
        meta: &'a RunMeta,
    }
    serde_json::to_string(&Wrapper { meta }).context("serializing run meta")
}

fn write_meta_line(file: &mut std::fs::File, meta: &RunMeta) -> Result<()> {
    use std::io::Write;
    writeln!(file, "{}", meta_line(meta)?).context("writing meta line")?;
    Ok(())
}

fn load_run(path: &Path) -> Result<Run> {
    let content = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let mut lines = content.lines();
    let first = lines.next().context("run file has no meta line")?;
    #[derive(Deserialize)]
    struct Wrapper {
        meta: RunMeta,
    }
    let meta: RunMeta = serde_json::from_str::<Wrapper>(first)
        .with_context(|| format!("parsing meta of {}", path.display()))?
        .meta;
    let mut events = Vec::new();
    for line in lines {
        if let Some(ev) = AgentEvent::parse_line(line) {
            events.push(ev);
        }
    }
    Ok(Run { meta, events })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_append_status_round_trip() {
        let dir = std::env::temp_dir().join(format!("nexora-test-{}", Uuid::new_v4()));
        let store = Store::new(&dir, Arc::new(Index::new(&dir).unwrap())).unwrap();

        let mut stored = store
            .create(
                "fix the tests",
                "/bin/true",
                Some("llama3"),
                Some("http://localhost:8080"),
                None,
            )
            .unwrap();
        let id = stored.run.meta.id;
        assert_eq!(stored.run.meta.status, RunStatus::Running);

        stored.push_event(&AgentEvent::Step { step: 1 }).unwrap();
        stored
            .push_event(&AgentEvent::Text { step: 1, text: "hello".into() })
            .unwrap();
        stored.push_event(&AgentEvent::Done { step: 2, text: "ok".into() }).unwrap();
        stored.set_status(RunStatus::Done).unwrap();

        // Re-read from disk: everything must survive.
        let run = store.get(id).unwrap().unwrap();
        assert_eq!(run.meta.task, "fix the tests");
        assert_eq!(run.meta.status, RunStatus::Done);
        assert!(run.meta.ended_at.is_some());
        assert_eq!(run.events.len(), 3);
        assert!(matches!(run.events[1], AgentEvent::Text { ref text, .. } if text == "hello"));

        // List sees it too.
        let list = store.list().unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].meta.id, id);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn malformed_event_line_is_skipped_on_load() {
        let dir = std::env::temp_dir().join(format!("nexora-test-{}", Uuid::new_v4()));
        let store = Store::new(&dir, Arc::new(Index::new(&dir).unwrap())).unwrap();
        let mut stored = store.create("t", "/bin/true", None, None, None).unwrap();
        stored.push_event(&AgentEvent::Step { step: 1 }).unwrap();
        // Simulate a torn write: append garbage directly.
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().append(true).open(&stored.path).unwrap();
        writeln!(f, "{{broken").unwrap();
        drop(f);

        let run = store.get(stored.run.meta.id).unwrap().unwrap();
        assert_eq!(run.events.len(), 1); // garbage skipped, good event kept
        std::fs::remove_dir_all(&dir).ok();
    }
}