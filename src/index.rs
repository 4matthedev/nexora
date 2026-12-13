//! SQLite index over the JSONL records.
//!
//! List views (`/`, `/fragment`) used to re-read and re-parse every run and
//! pipeline file on each refresh. That is fine at a handful of records and
//! slow once history grows. This module keeps a derived SQLite cache so the
//! list is one query instead of N file reads.
//!
//! Design choices:
//! - **JSONL stays the source of truth.** The index stores each record's
//!   serialized meta blob (plus `started_at` for ordering) and is only ever a
//!   cache: detail views (`get`) still read the JSONL file for events. If the
//!   index is lost or out of date it is reconciled from the files, so a
//!   corrupted or deleted `index.db` can never lose data or hide records.
//! - **A blob, not columns.** We store the meta as JSON rather than mapping
//!   every field to a column: the index only needs to hand back whole metas
//!   in start order, and the blob keeps this module from drifting out of sync
//!   with `RunMeta`/`PipelineMeta` field changes. `started_at` is a real
//!   column because ordering is the one thing the query must do.
//! - **One connection behind a mutex.** SQLite serializes writers anyway; the
//!   queries here are tiny, so a mutex is simpler and faster than a pool.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use rusqlite::{Connection, params};

use crate::pipeline::PipelineMeta;
use crate::store::RunMeta;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS runs (
    id         TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    meta       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS runs_started_at ON runs (started_at);
CREATE TABLE IF NOT EXISTS pipelines (
    id         TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    meta       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS pipelines_started_at ON pipelines (started_at);
";

pub struct Index {
    conn: Mutex<Connection>,
}

impl Index {
    /// Open (or create) `<data-dir>/index.db` and reconcile it against the
    /// JSONL records so pre-existing history shows up in list views.
    pub fn new(data_dir: &Path) -> Result<Index> {
        // The data dir may not exist yet (fresh install); SQLite cannot create
        // a file inside a missing directory.
        std::fs::create_dir_all(data_dir)
            .with_context(|| format!("creating data directory {}", data_dir.display()))?;
        let path = data_dir.join("index.db");
        let conn = Connection::open(&path)
            .with_context(|| format!("opening index {}", path.display()))?;
        conn.execute_batch(SCHEMA)
            .context("creating index schema")?;
        let index = Index {
            conn: Mutex::new(conn),
        };
        index.reconcile(data_dir)?;
        Ok(index)
    }

    fn conn(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        // Recover from poison instead of panicking: one failed writer must not
        // take the whole dashboard down.
        Ok(self.conn.lock().unwrap_or_else(|e| e.into_inner()))
    }

    pub fn upsert_run(&self, meta: &RunMeta) -> Result<()> {
        let blob = serde_json::to_string(meta).context("serializing run meta for index")?;
        self.conn()?
            .execute(
                "INSERT INTO runs (id, started_at, meta) VALUES (?1, ?2, ?3)
                 ON CONFLICT(id) DO UPDATE SET started_at = excluded.started_at, meta = excluded.meta",
                params![meta.id.to_string(), meta.started_at.to_rfc3339(), blob],
            )
            .context("upserting run into index")?;
        Ok(())
    }

    pub fn upsert_pipeline(&self, meta: &PipelineMeta) -> Result<()> {
        let blob = serde_json::to_string(meta).context("serializing pipeline meta for index")?;
        self.conn()?
            .execute(
                "INSERT INTO pipelines (id, started_at, meta) VALUES (?1, ?2, ?3)
                 ON CONFLICT(id) DO UPDATE SET started_at = excluded.started_at, meta = excluded.meta",
                params![meta.id.to_string(), meta.started_at.to_rfc3339(), blob],
            )
            .context("upserting pipeline into index")?;
        Ok(())
    }

    /// All run metas, newest first. One query; no file reads.
    pub fn list_runs(&self) -> Result<Vec<RunMeta>> {
        let conn = self.conn()?;
        let mut stmt = conn
            .prepare("SELECT meta FROM runs ORDER BY started_at DESC")
            .context("preparing run list query")?;
        let blobs: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .context("querying run index")?
            .collect::<rusqlite::Result<Vec<_>>>()
            .context("reading run index rows")?;
        blobs
            .iter()
            .map(|blob| serde_json::from_str(blob).context("parsing run meta from index"))
            .collect()
    }

    /// All pipeline metas, newest first. One query; no file reads.
    pub fn list_pipelines(&self) -> Result<Vec<PipelineMeta>> {
        let conn = self.conn()?;
        let mut stmt = conn
            .prepare("SELECT meta FROM pipelines ORDER BY started_at DESC")
            .context("preparing pipeline list query")?;
        let blobs: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .context("querying pipeline index")?
            .collect::<rusqlite::Result<Vec<_>>>()
            .context("reading pipeline index rows")?;
        blobs
            .iter()
            .map(|blob| serde_json::from_str(blob).context("parsing pipeline meta from index"))
            .collect()
    }

    /// Fill in any JSONL records the index is missing (first run, or drift
    /// after a crash between writing a file and upserting it). Reads only the
    /// files that are actually absent from the index, so a current index makes
    /// this a directory listing plus a couple of small queries — not a full
    /// re-parse.
    fn reconcile(&self, data_dir: &Path) -> Result<()> {
        let known_runs: HashSet<String> = self.id_set("runs")?;
        for path in jsonl_files(&data_dir.join("runs"))? {
            let id = file_stem(&path);
            if known_runs.contains(&id) {
                continue;
            }
            if let Ok(meta) = load_run_meta(&path) {
                if let Err(e) = self.upsert_run(&meta) {
                    eprintln!("nexora: index: failed to reconcile run {id}: {e}");
                }
            }
        }

        let known_pipelines: HashSet<String> = self.id_set("pipelines")?;
        for path in jsonl_files(&data_dir.join("pipelines"))? {
            let id = file_stem(&path);
            if known_pipelines.contains(&id) {
                continue;
            }
            if let Ok(meta) = load_pipeline_meta(&path) {
                if let Err(e) = self.upsert_pipeline(&meta) {
                    eprintln!("nexora: index: failed to reconcile pipeline {id}: {e}");
                }
            }
        }
        Ok(())
    }

    fn id_set(&self, table: &str) -> Result<HashSet<String>> {
        // Table name is a compile-time constant from this module, never user
        // input, so interpolating it is safe.
        let sql = format!("SELECT id FROM {table}");
        let conn = self.conn()?;
        let mut stmt = conn.prepare(&sql).context("preparing id query")?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .context("querying index ids")?;
        let mut out = HashSet::new();
        for id in rows {
            out.insert(id?);
        }
        Ok(out)
    }
}

fn jsonl_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        // Directory not created yet (no runs/pipelines ever): nothing to index.
        Err(_) => return Ok(Vec::new()),
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) == Some("jsonl") {
            out.push(path);
        }
    }
    Ok(out)
}

fn file_stem(path: &Path) -> String {
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string()
}

/// Read just the meta line of a run file (no event parsing) for reconciliation.
fn load_run_meta(path: &Path) -> Result<RunMeta> {
    let content = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let first = content.lines().next().context("run file has no meta line")?;
    #[derive(serde::Deserialize)]
    struct Wrapper {
        meta: RunMeta,
    }
    Ok(serde_json::from_str::<Wrapper>(first)?.meta)
}

/// Read just the meta line of a pipeline file for reconciliation.
fn load_pipeline_meta(path: &Path) -> Result<PipelineMeta> {
    let content = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let first = content.lines().next().context("pipeline file is empty")?;
    #[derive(serde::Deserialize)]
    struct Wrapper {
        meta: PipelineMeta,
    }
    Ok(serde_json::from_str::<Wrapper>(first)?.meta)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::{PipelineStatus, StageState, StageStatus};
    use crate::store::RunStatus;
    use chrono::Utc;
    use uuid::Uuid;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("nexora-index-{}-{}", tag, Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn run_meta(id: Uuid, status: RunStatus) -> RunMeta {
        RunMeta {
            id,
            task: "do the thing".into(),
            agent: "/bin/true".into(),
            model: None,
            base_url: None,
            status,
            started_at: Utc::now(),
            ended_at: None,
            pipeline_id: None,
            stage: None,
        }
    }

    fn pipeline_meta(id: Uuid) -> PipelineMeta {
        PipelineMeta {
            id,
            name: Some("pipe".into()),
            agent: "/bin/true".into(),
            model: None,
            base_url: None,
            dir: None,
            auto_approve: false,
            session: format!("nexora-{id}"),
            stages: vec![StageState {
                task: "stage one".into(),
                status: StageStatus::Pending,
                run_id: None,
            }],
            status: PipelineStatus::Running,
            started_at: Utc::now(),
            ended_at: None,
        }
    }

    #[test]
    fn upsert_and_list_round_trip() {
        let dir = temp_dir("roundtrip");
        let index = Index::new(&dir).unwrap();

        let run_id = Uuid::new_v4();
        let meta = run_meta(run_id, RunStatus::Running);
        index.upsert_run(&meta).unwrap();
        // Upsert is idempotent and overwrites.
        let mut updated = meta.clone();
        updated.status = RunStatus::Done;
        index.upsert_run(&updated).unwrap();

        let listed = index.list_runs().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, run_id);
        assert_eq!(listed[0].status, RunStatus::Done);

        let pipe_id = Uuid::new_v4();
        index.upsert_pipeline(&pipeline_meta(pipe_id)).unwrap();
        let pipelines = index.list_pipelines().unwrap();
        assert_eq!(pipelines.len(), 1);
        assert_eq!(pipelines[0].id, pipe_id);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn list_is_ordered_newest_first() {
        let dir = temp_dir("order");
        let index = Index::new(&dir).unwrap();
        let mut older = run_meta(Uuid::new_v4(), RunStatus::Done);
        older.started_at = Utc::now() - chrono::Duration::hours(1);
        index.upsert_run(&older).unwrap();
        let newer = run_meta(Uuid::new_v4(), RunStatus::Done);
        index.upsert_run(&newer).unwrap();

        let listed = index.list_runs().unwrap();
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[0].id, newer.id);
        assert_eq!(listed[1].id, older.id);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn reconcile_indexes_existing_files() {
        let dir = temp_dir("reconcile");
        // Write a run file *before* the index exists, then open the index:
        // reconciliation must pick it up.
        let runs_dir = dir.join("runs");
        std::fs::create_dir_all(&runs_dir).unwrap();
        let id = Uuid::new_v4();
        let meta = run_meta(id, RunStatus::Done);
        let line = serde_json::to_string(&serde_json::json!({ "meta": meta })).unwrap();
        std::fs::write(runs_dir.join(format!("{id}.jsonl")), format!("{line}\n")).unwrap();

        let index = Index::new(&dir).unwrap();
        let listed = index.list_runs().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, id);
        std::fs::remove_dir_all(&dir).ok();
    }
}