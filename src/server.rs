//! HTTP layer: dashboard pages (server-rendered), form actions, and a global
//! SSE stream. Live pages re-fetch a server-rendered fragment on each SSE
//! message, so rendering logic lives in exactly one place (the templates).

use askama::Template;
use axum::{
    extract::{Form, Path, Query, State},
    response::{Html, Redirect, Sse, sse::KeepAlive},
    routing::{get, post},
    Router,
};
use serde::Deserialize;
use std::sync::Arc;
use tokio_stream::{StreamExt, wrappers::BroadcastStream};
use uuid::Uuid;

use crate::events::AgentEvent;
use crate::spawn::{Runner, StartRun};
use crate::store::Run;

#[derive(Clone)]
pub struct AppState {
    pub runner: Arc<Runner>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/fragment", get(list_fragment))
        .route("/runs", post(start_run))
        .route("/runs/{id}", get(run_detail))
        .route("/runs/{id}/fragment", get(run_fragment))
        .route("/runs/{id}/stop", post(stop_run))
        .route("/api/events", get(sse_stream))
        .with_state(state)
}

// ---------- templates ----------

#[derive(Template)]
#[template(path = "index.html")]
struct IndexTemplate<'a> {
    runs: &'a [Run],
    error: Option<&'a str>,
    default_agent: &'a str,
}

#[derive(Template)]
#[template(path = "run.html")]
struct RunTemplate<'a> {
    run: &'a Run,
    events: Vec<EventView>,
}

#[derive(Template)]
#[template(path = "fragment.html")]
struct FragmentTemplate<'a> {
    run: &'a Run,
    events: Vec<EventView>,
}

#[derive(Template)]
#[template(path = "list_fragment.html")]
struct ListFragmentTemplate<'a> {
    runs: &'a [Run],
}

/// A pre-rendered event row. Built in Rust so templates never match on enums
/// and list/detail views render events identically.
pub struct EventView {
    pub css: &'static str,
    pub title: String,
    pub body: String,
}

impl EventView {
    pub fn new(ev: &AgentEvent) -> EventView {
        let (css, title, body) = match ev {
            AgentEvent::Step { step } => ("step", format!("Step {step}"), String::new()),
            AgentEvent::Text { text, .. } => ("text", "Assistant".into(), text.clone()),
            AgentEvent::ToolCall { tool, args, .. } => (
                "tool",
                format!("Tool: {tool}"),
                serde_json::to_string_pretty(args).unwrap_or_default(),
            ),
            AgentEvent::ToolResult { tool, result, duration_ms, .. } => (
                "tool",
                format!("Tool result: {tool} ({duration_ms} ms)"),
                result.clone(),
            ),
            AgentEvent::Done { text, .. } => ("done", "Done".into(), text.clone()),
            AgentEvent::Error { error, .. } => ("error", "Error".into(), error.clone()),
            AgentEvent::Compact { text, .. } => ("compact", "Context compacted".into(), text.clone()),
            AgentEvent::Other { kind, raw } => (
                "other",
                format!("Unknown event: {kind}"),
                serde_json::to_string_pretty(raw).unwrap_or_default(),
            ),
        };
        EventView { css, title, body }
    }
}

fn views(events: &[AgentEvent]) -> Vec<EventView> {
    events.iter().map(EventView::new).collect()
}

// ---------- handlers ----------

fn render<T: Template>(t: T) -> Html<String> {
    Html(t.render().unwrap_or_else(|e| format!("<h1>Template error</h1><pre>{e}</pre>")))
}

/// Agent binary used when the form leaves it blank (env: NEXORA_AGENT).
fn default_agent() -> String {
    std::env::var("NEXORA_AGENT").unwrap_or_else(|_| "metis-agent".into())
}

fn non_empty(s: Option<String>) -> Option<String> {
    s.map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

/// Minimal percent-encoding for error messages in redirect URLs.
fn pct_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[derive(Deserialize)]
struct IndexQuery {
    error: Option<String>,
}

async fn index(State(state): State<AppState>, Query(q): Query<IndexQuery>) -> Html<String> {
    match state.runner.store().list() {
        Ok(runs) => render(IndexTemplate {
            runs: &runs,
            error: q.error.as_deref(),
            default_agent: &default_agent(),
        }),
        Err(e) => Html(format!("<h1>Store error</h1><pre>{e}</pre>")),
    }
}

/// Runs table only (no layout); re-fetched by the dashboard on every SSE
/// message so the list stays live without a full page reload.
async fn list_fragment(State(state): State<AppState>) -> Html<String> {
    match state.runner.store().list() {
        Ok(runs) => render(ListFragmentTemplate { runs: &runs }),
        Err(e) => Html(format!("<pre>{e}</pre>")),
    }
}

#[derive(Deserialize)]
struct StartForm {
    task: String,
    agent: Option<String>,
    model: Option<String>,
    base_url: Option<String>,
    api_key: Option<String>,
    dir: Option<String>,
}

async fn start_run(State(state): State<AppState>, Form(form): Form<StartForm>) -> Redirect {
    let task = form.task.trim().to_string();
    if task.is_empty() {
        return Redirect::to("/?error=task+is+required");
    }
    let req = StartRun {
        task,
        agent: non_empty(form.agent).unwrap_or_else(default_agent),
        model: non_empty(form.model),
        base_url: non_empty(form.base_url),
        api_key: non_empty(form.api_key),
        dir: non_empty(form.dir),
    };
    match state.runner.start(req) {
        Ok(id) => Redirect::to(&format!("/runs/{id}")),
        Err(e) => Redirect::to(&format!("/?error={}", pct_encode(&e.to_string()))),
    }
}

async fn run_detail(State(state): State<AppState>, Path(id): Path<Uuid>) -> Html<String> {
    match state.runner.store().get(id) {
        Ok(Some(run)) => render(RunTemplate {
            run: &run,
            events: views(&run.events),
        }),
        Ok(None) => Html("<h1>Run not found</h1><p><a href=\"/\">Back to dashboard</a></p>".into()),
        Err(e) => Html(format!("<h1>Error</h1><pre>{e}</pre>")),
    }
}

/// Server-rendered transcript + status block, re-fetched by live pages on
/// every SSE message so the templates stay the single source of rendering.
async fn run_fragment(State(state): State<AppState>, Path(id): Path<Uuid>) -> Html<String> {
    match state.runner.store().get(id) {
        Ok(Some(run)) => render(FragmentTemplate {
            run: &run,
            events: views(&run.events),
        }),
        Ok(None) => Html(String::new()),
        Err(e) => Html(format!("<pre>{e}</pre>")),
    }
}

async fn stop_run(State(state): State<AppState>, Path(id): Path<Uuid>) -> Redirect {
    state.runner.stop(id);
    Redirect::to(&format!("/runs/{id}"))
}

/// Global event stream. One channel carries every run's events and status
/// changes; clients filter by run id.
async fn sse_stream(
    State(state): State<AppState>,
) -> Sse<impl tokio_stream::Stream<Item = Result<axum::response::sse::Event, std::convert::Infallible>>>
{
    let rx = state.runner.subscribe();
    let stream = BroadcastStream::new(rx)
        .filter_map(|r| r.ok())
        .map(|ev| {
            Ok(axum::response::sse::Event::default()
                .data(serde_json::to_string(&ev).unwrap_or_default()))
        });
    Sse::new(stream).keep_alive(KeepAlive::default())
}
