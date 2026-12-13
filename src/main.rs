//! Nexora — AI agent orchestration platform.
//!
//! v1: run metis-compatible agents and watch them live. `nexora serve` starts
//! the dashboard (localhost-only); agents are spawned with `--json --once`
//! and their NDJSON event stream is ingested, persisted, and streamed to the
//! browser.

use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use tokio::sync::broadcast;

use nexora::auth;
use nexora::index;
use nexora::pipeline;
use nexora::server::{router, AppState};
use nexora::spawn::{Runner, ServerEvent};
use nexora::store::Store;

#[derive(Parser)]
#[command(version, about = "Nexora — AI agent orchestration platform")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    /// Where run records live (default: ~/.local/share/nexora)
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Start the dashboard (this is also the default when no subcommand is given)
    Serve {
        /// Address to bind. Loopback keeps the no-auth default; a non-loopback
        /// address turns auth on automatically.
        #[arg(long, default_value = "127.0.0.1:7777")]
        listen: String,
        /// Require a token even on loopback (off by default locally)
        #[arg(long)]
        auth: bool,
    },
}

fn data_dir(cli: &Cli) -> PathBuf {
    if let Some(d) = &cli.data_dir {
        return d.clone();
    }
    if let Ok(d) = std::env::var("XDG_DATA_HOME") {
        if !d.is_empty() {
            return PathBuf::from(d).join("nexora");
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        return PathBuf::from(home).join(".local/share/nexora");
    }
    PathBuf::from("nexora-data")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let (listen, force_auth) = match &cli.command {
        Some(Command::Serve { listen, auth }) => (listen.clone(), *auth),
        None => ("127.0.0.1:7777".to_string(), false),
    };

    let data = data_dir(&cli);
    // Auth is off on loopback unless --auth is given; a non-loopback bind turns
    // it on automatically. The token is resolved (or generated) here.
    let auth = auth::Auth::resolve(&data, &listen, force_auth)?;
    // One SQLite index shared by the run and pipeline stores; it reconciles
    // itself against the JSONL records on open, so list views never re-read
    // every file. JSONL stays the source of truth.
    let index = Arc::new(index::Index::new(&data)?);
    let store = Store::new(&data, index.clone())?;
    // Capacity headroom for streamed text deltas; a lagging SSE client drops
    // messages but self-heals because live pages re-fetch fragments anyway.
    let (tx, _rx) = broadcast::channel::<ServerEvent>(1024);
    let runner = Arc::new(Runner::new(store, tx.clone()));
    let pipeline_store = pipeline::PipelineStore::new(&data, index)?;
    let pipelines = Arc::new(pipeline::PipelineRunner::new(pipeline_store, runner.clone(), tx));
    let auth_on = auth.is_some();
    let app = router(AppState { runner, pipelines, auth });

    let listener = tokio::net::TcpListener::bind(&listen).await?;
    let auth_note = if auth_on { "  (auth on — log in at /login)" } else { "" };
    println!(
        "nexora dashboard on http://{listen}{auth_note}  (data: {})",
        data.display()
    );
    axum::serve(listener, app).await?;
    Ok(())
}