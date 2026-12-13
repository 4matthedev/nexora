# Nexora

**AI agent orchestration platform.** v1 is a local-first dashboard: start agent
runs, watch them live, stop them, keep the history. It spawns any
[metis-compatible](https://github.com/4matthedev/metis-agent) agent binary with
`--json --once`, ingests its NDJSON event stream, persists every run, and
streams updates to the browser over SSE.

The event contract and run model are the seed for what Nexora becomes: an
orchestration platform (routing, pipelines, multi-agent coordination) — that is
**v2+**, not v1.

## Quick start

```sh
cargo build --release          # or: cargo install --path .
./target/release/nexora        # = nexora serve → http://127.0.0.1:7777
```

Open the dashboard, type a task, pick an agent binary and (optionally) model /
base URL / API key, press **Start run**. The default agent binary is
`metis-agent` (override with the form field or the `NEXORA_AGENT` env var).

```sh
nexora serve --listen 127.0.0.1:7777   # defaults
nexora --data-dir /tmp/nexora serve    # where run records live
```

Run records default to `~/.local/share/nexora/runs/<id>.jsonl`
(`$XDG_DATA_HOME/nexora` wins if set).

## How a run works

1. The dashboard POSTs `/runs` → Nexora creates a run record and spawns
   `<agent> --json --once "<task>"` (+ `--model`, `--base-url`, `--api-key`
   when given; the form's working directory becomes the child's cwd).
2. A reader task owns the child end to end: it parses stdout NDJSON line by
   line, appends each event to the run file, and broadcasts to SSE subscribers.
   It is the only writer and the only reaper — no races, no zombies.
3. **Stop run** signals the reader, which kills the child and finalizes the
   run as `killed`. A process that exits without a terminal event is recorded
   as `error` with a synthetic explanatory event.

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

Unknown event types are preserved (shown as "Unknown event" in the
transcript), so the contract can grow without breaking older Nexora builds.
Malformed lines are dropped, never fatal.

## Security notes

- **Binds 127.0.0.1 only. There is no auth** — this is a single-user local
  tool. Do not expose it to a network without adding auth first.
- Starting a run spawns the agent binary you name, with the task you typed.
  That is the point of the tool, but it means the dashboard is a control
  surface for whatever it can execute — keep it local.
- An API key passed through the form is handed to the agent via `argv`, which
  is visible in `ps` to other processes on the same machine. Acceptable for
  localhost single-user use; a config-file path is the v2 fix.
- Agent stderr is discarded in v1 (the NDJSON contract carries everything the
  dashboard needs).

## Development

```sh
cargo test        # unit (parser, store) + integration (fake agent, no model)
cargo clippy      # keep it clean
```

Integration tests (`tests/integration.rs`) spawn a fake bash agent emitting
canned NDJSON — no real model or network needed. They cover: full completion
+ persistence, stop → killed, and crash-without-terminal-event → error.

## Versioning & releases

Every breakthrough is tagged and released on GitHub
(`git tag v0.1.0 && git push --tags`). The `release` workflow builds the
binary on any `v*` tag and attaches it to a GitHub Release with generated
notes. Final completion target: **v1.0.0**.

## License

MIT