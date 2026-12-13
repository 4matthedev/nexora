<div align="center">

# Nexora

**AI agent orchestration platform**

Run local coding agents from a dashboard — watch them think, stop them when
they go off the rails, keep the history.

[![Release](https://img.shields.io/github/v/release/4matthedev/nexora)](https://github.com/4matthedev/nexora/releases)
![Rust](https://img.shields.io/badge/rust-1.100%2B-orange?logo=rust)
![License](https://img.shields.io/badge/license-MIT-blue)
![Scope](https://img.shields.io/badge/v1-scope%3A_monitor%2Fdashboard-lightgrey)

</div>

---

Nexora spawns any [metis-compatible](https://github.com/4matthedev/metis-agent)
agent binary, ingests its NDJSON event stream, and streams it live to your
browser. One Rust binary, no database, no Node build step, no cloud.

v1 is deliberately narrow — **monitor and control agent runs**. The event
contract and run model are the seed for what Nexora becomes: an orchestration
platform (routing, pipelines, multi-agent coordination). That direction is
v2+; see [Roadmap](#roadmap).

## Features

- **Live transcripts** — streamed assistant text, tool calls with arguments,
  tool results with durations, errors, and context-compaction notices, updated
  over SSE without a page reload.
- **Start / stop runs from the browser** — task, agent binary, model, base URL,
  API key, working directory.
- **Bring your own agent** — anything that speaks the metis `--json` NDJSON
  contract works. Ships great with
  [metis-agent](https://github.com/4matthedev/metis-agent) + llama.cpp /
  LM Studio / Ollama, or any OpenAI-compatible endpoint.
- **History that survives** — every run is an append-only NDJSON file; torn
  writes and crashes never corrupt earlier records.
- **Local-first** — binds `127.0.0.1` only, works fully offline.

## Quick start

```sh
cargo build --release          # or: cargo install --path .
./target/release/nexora        # → http://127.0.0.1:7777
```

Open the dashboard, type a task, press **Start run**. The default agent binary
is `metis-agent` (override via the form or `NEXORA_AGENT`).

```sh
nexora serve --listen 127.0.0.1:7777    # defaults
nexora --data-dir /tmp/nexora serve     # where run records live
```

Run records live in `~/.local/share/nexora/runs/<id>.jsonl`
(`$XDG_DATA_HOME/nexora` wins if set).

## How it works

```
 browser ──HTTP/SSE──▶ nexora (axum)
                          │
                          ├─ spawns:  <agent> --json --once "<task>"
                          │             (+ --model --base-url --api-key, cwd)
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
| `/` | GET | Dashboard (start form + run history) |
| `/runs` | POST | Start a run (form: task, agent, model, base_url, api_key, dir) |
| `/runs/{id}` | GET | Run detail + transcript |
| `/runs/{id}/fragment` | GET | Server-rendered run panel (live refresh) |
| `/runs/{id}/stop` | POST | Stop a running run |
| `/fragment` | GET | Server-rendered run list (live refresh) |
| `/api/events` | GET | SSE stream of all run events + status changes |

## Security

- **Binds `127.0.0.1` only. There is no auth** — this is a single-user local
  tool. Do not expose it to a network without adding auth first.
- Starting a run spawns the agent binary you name, with the task you typed.
  That is the point of the tool, but it means the dashboard is a control
  surface for whatever it can execute — keep it local.
- An API key passed through the form is handed to the agent via `argv`,
  visible in `ps` to other processes on the same machine. Acceptable for
  localhost single-user use; a config-file handoff is the v2 fix.
- Agent stderr is discarded in v1 — the NDJSON contract carries everything
  the dashboard needs.

## Development

```sh
cargo test        # unit (parser, store) + integration (fake agent, no model)
cargo clippy      # keep it clean
cargo run         # serve on 127.0.0.1:7777
```

Integration tests (`tests/integration.rs`) spawn a fake bash agent emitting
canned NDJSON — no real model or network needed. They cover: full completion
+ persistence, stop → killed, and crash-without-terminal-event → error.

Working on the code? Read **[`AGENT.md`](AGENT.md)** — the project handbook
(structure, invariants, conventions, how to change things safely).

## Roadmap

- **v1 (done)** — monitor/dashboard: start, watch, stop runs; live transcripts;
  persisted history; NDJSON event contract.
- **v2+** — orchestration: agent routing, pipelines, multi-agent coordination;
  indexed storage (SQLite) for large histories; API-key file handoff; auth if
  the dashboard is ever exposed beyond localhost.

## Versioning & releases

Every breakthrough is tagged and released on GitHub (`git tag v0.1.0 && git
push --tags`). The release workflow builds the binary on any `v*` tag and
attaches it to a GitHub Release. Final v1 completion: **v1.0.0**.

## License

MIT