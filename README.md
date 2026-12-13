<div align="center">

# Nexora

**AI agent orchestration platform**

Run local coding agents from a dashboard — watch them think, stop them when
they go off the rails, keep the history.

[![Release](https://img.shields.io/github/v/release/4matthedev/nexora)](https://github.com/4matthedev/nexora/releases)
![Rust](https://img.shields.io/badge/rust-1.100%2B-orange?logo=rust)
![License](https://img.shields.io/badge/license-MIT-blue)
![Scope](https://img.shields.io/badge/v1.3-scope%3A_auth-lightgrey)

</div>

---

Nexora spawns any [metis-compatible](https://github.com/4matthedev/metis-agent)
agent binary, ingests its NDJSON event stream, and streams it live to your
browser. One Rust binary, no external database (a bundled SQLite index keeps
lists fast), no Node build step, no cloud.

v1 was deliberately narrow — **monitor and control agent runs**. v1.1 added the
first orchestration layer: **pipelines** — sequential agent stages sharing one
session context — plus secure API-key handoff and auto-approve passthrough.
v1.3 adds **authentication** for when the dashboard is reachable beyond
loopback. Routing and multi-agent coordination remain roadmap; see
[Roadmap](#roadmap).

## Features

- **Live transcripts** — streamed assistant text, tool calls with arguments,
  tool results with durations, errors, and context-compaction notices, updated
  over SSE without a page reload.
- **Start / stop runs from the browser** — task, agent binary, model, base URL,
  API key, working directory.
- **Pipelines** — chain tasks into sequential agent stages that share one
  metis session (`nexora-<pipeline-id>`) for real context continuity. Stop a
  pipeline and the current stage dies with it; the rest never start.
- **API keys via environment** — the key is handed to the agent as
  `METIS_API_KEY` in its process environment, never in `argv` (invisible to
  `ps`).
- **Auto-approve passthrough** — one checkbox forwards `--auto-approve` to the
  agent so unattended stages can use dangerous tools.
- **Bring your own agent** — anything that speaks the metis `--json` NDJSON
  contract works. Ships great with
  [metis-agent](https://github.com/4matthedev/metis-agent) + llama.cpp /
  LM Studio / Ollama, or any OpenAI-compatible endpoint.
- **History that survives** — every run is an append-only NDJSON file; torn
  writes and crashes never corrupt earlier records.
- **Fast lists at any scale** — a bundled SQLite index (reconciled from the
  JSONL files on startup) serves the run/pipeline lists in one query instead
  of re-reading every file. The JSONL files stay the source of truth, so the
  index is a cache: delete it and Nexora rebuilds it.
- **Local-first** — binds `127.0.0.1` only, works fully offline.
- **Auth when you need it** — loopback stays auth-free by default; binding a
  non-loopback address (or passing `--auth`) turns on a single-token login.
  Cookie or `Authorization: Bearer` for scripts. See [Security](#security).

## Quick start

```sh
cargo build --release          # or: cargo install --path .
./target/release/nexora        # → http://127.0.0.1:7777
```

Open the dashboard, type a task, press **Start run**. The default agent binary
is `metis-agent` (override via the form or `NEXORA_AGENT`).

```sh
nexora serve --listen 127.0.0.1:7777    # defaults (loopback, no auth)
nexora --data-dir /tmp/nexora serve     # where run records live
nexora serve --listen 0.0.0.0:7777      # non-loopback: auth turns on automatically
nexora serve --auth                     # force auth even on loopback
```

On a loopback bind there is no login. Bind a non-loopback address (or pass
`--auth`) and Nexora prints a one-time token — log in with it at `/login`, or
set `NEXORA_TOKEN` to supply your own.

Run records live in `~/.local/share/nexora/runs/<id>.jsonl`
(`$XDG_DATA_HOME/nexora` wins if set); pipelines in
`~/.local/share/nexora/pipelines/<id>.jsonl`.

## How it works

```
 browser ──HTTP/SSE──▶ nexora (axum)
                          │
                          ├─ spawns:  <agent> --json --once "<task>"
                          │             (+ --model --base-url --session
                          │              --system --auto-approve, cwd)
                          │             API key via METIS_API_KEY env, not argv
                          │
            NDJSON stdout│
                          ▼
                    reader task ── the ONLY writer & reaper of the run
                          │
              ┌───────────┴───────────┐
              ▼                       ▼
     runs/<id>.jsonl            SSE broadcast
     (append-only history)      (drives fragment re-fetch)
```

Pages never patch DOM from SSE payloads — on any event they re-fetch a
server-rendered fragment and swap it in, so dropped messages self-heal and
templates remain the single source of rendering.

## Event contract (NDJSON)

One JSON object per line on the agent's stdout. This is exactly the
metis-agent `--json` schema; any agent that speaks it works.

| Line | Fields | Meaning |
|---|---|---|
| `{"step":N,"type":"step"}` | step | Agent started step N |
| `{"step":N,"type":"text","text":"..."}` | step, text | Streamed assistant text |
| `{"step":N,"type":"tool_call","tool":"...","args":{...}}` | step, tool, args | Tool invocation |
| `{"step":N,"type":"tool_result","tool":"...","result":"...","duration_ms":N}` | step, tool, result, duration_ms | Tool finished |
| `{"step":N,"type":"done","text":"..."}` | step, text | Run finished successfully |
| `{"step":N,"type":"error","error":"..."}` | step, error | Run failed |
| `{"step":N,"type":"compact","text":"..."}` | step, text | Context was compacted |

Unknown event types are preserved (shown as "Unknown event"), so the contract
can grow without breaking older Nexora builds. Malformed lines are dropped,
never fatal.

## Run lifecycle

| Status | When |
|---|---|
| `running` | Process alive, streaming |
| `done` | Agent emitted a `done` terminal event |
| `error` | Agent emitted `error`, or exited without any terminal event (a synthetic event explains why) |
| `killed` | You pressed **Stop run** |

## HTTP surface

| Route | Method | Purpose |
|---|---|---|
| `/` | GET | Dashboard (start form + pipelines + run history) |
| `/runs` | POST | Start a run (form: task, agent, model, base_url, api_key, dir) |
| `/runs/{id}` | GET | Run detail + transcript |
| `/runs/{id}/fragment` | GET | Server-rendered run panel (live refresh) |
| `/runs/{id}/stop` | POST | Stop a running run |
| `/pipelines` | POST | Start a pipeline (form: name, tasks one-per-line, agent, model, base_url, api_key, dir, auto_approve) |
| `/pipelines/{id}` | GET | Pipeline detail + stage table |
| `/pipelines/{id}/fragment` | GET | Server-rendered pipeline panel (live refresh) |
| `/pipelines/{id}/stop` | POST | Stop a pipeline (kills current stage, remaining stages never start) |
| `/fragment` | GET | Server-rendered run list (live refresh) |
| `/api/events` | GET | SSE stream of run events, status changes, and pipeline progress |
| `/login` | GET/POST | Sign in with the token (sets the session cookie). Public |
| `/healthz` | GET | Liveness probe. Public |

## Security

- **Loopback is auth-free; anywhere else is not.** The default bind is
  `127.0.0.1` with no login (the v1 posture). Binding a non-loopback address —
  or passing `--auth` — turns on authentication. Treat any non-loopback bind as
  requiring the token.
- **One shared token, three sources.** In priority order: `NEXORA_TOKEN` env →
  `<data>/token` (generated `0600` on first run and printed once) → a fresh
  random token. Log in at `/login` (sets an `HttpOnly`, `SameSite=Strict`
  cookie) or send `Authorization: Bearer <token>` for scripts. `/login` and
  `/healthz` are the only public routes.
- **CSRF** is mitigated by the `SameSite=Strict` cookie — a cross-site form POST
  carries no cookie and is rejected. There is **no TLS in the process**; put a
  reverse proxy (Caddy, nginx, Tailscale Funnel, …) in front if you expose it
  past localhost, and forward the original scheme/host.
- Starting a run spawns the agent binary you name, with the task you typed.
  That is the point of the tool, but it means the dashboard is a control
  surface for whatever it can execute — keep it local or behind auth + TLS.
- An API key passed through the form is handed to the agent via the
  `METIS_API_KEY` **environment variable** — never in `argv`, so it is not
  readable in `ps` by other processes on the same machine. It is still only
  in the agent process's environment: treat the dashboard as trusted software.
- `--auto-approve` lets the agent execute dangerous tool calls unattended.
  Only enable it for pipelines you would let run unsupervised anyway.
- Agent stderr is discarded — the NDJSON contract carries everything
  the dashboard needs.

## Development

```sh
cargo test        # unit (parser, store) + integration (fake agent, no model)
cargo clippy      # keep it clean
cargo run         # serve on 127.0.0.1:7777
```

Integration tests (`tests/integration.rs`) spawn a fake bash agent emitting
canned NDJSON — no real model or network needed. They cover: full completion
+ persistence, stop → killed, process-group kill (no orphaned subprocesses),
crash-without-terminal-event → error, sequential pipeline stages, and the auth
middleware (gated routes, cookie/Bearer, loopback no-auth default).

Working on the code? Read **[`AGENT.md`](AGENT.md)** — the project handbook
(structure, invariants, conventions, how to change things safely).

## Roadmap

- **v1 (done)** — monitor/dashboard: start, watch, stop runs; live transcripts;
  persisted history; NDJSON event contract.
- **v1.1 (done)** — orchestration, first slice: pipelines (sequential stages,
  shared session context), `METIS_API_KEY` env handoff, `--auto-approve`
  passthrough, process-group kill on stop.
- **v1.2 (done)** — bundled SQLite index so list views stay fast at scale;
  JSONL remains the source of truth and the index reconciles from it.
- **v1.3 (done)** — authentication: auto-enabled on non-loopback binds or
  `--auth`; single token via `NEXORA_TOKEN` / `<data>/token`; cookie + Bearer;
  `/login` and `/healthz` public. Loopback stays auth-free.
- **v2+** — agent routing, multi-agent coordination, agent-to-agent
  pipelines.

## Versioning & releases

Every breakthrough is tagged and released on GitHub (`git tag v0.1.0 && git
push --tags`). The release workflow builds the binary on any `v*` tag and
attaches it to a GitHub Release. v1 completion: **v1.0.0**; first
orchestration slice: **v1.1.0**; SQLite list index: **v1.2.0**; auth:
**v1.3.0**.

## License

MIT