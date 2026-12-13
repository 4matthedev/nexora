# Changelog

All notable changes to this project are documented here. Versions follow
semantic versioning; every breakthrough is tagged and released on GitHub.

## [1.3.0] - 2026-12-13

### Added
- **Authentication** for when the dashboard is reachable beyond loopback. The
  loopback default is unchanged (no login); binding a non-loopback address — or
  passing `--auth` — turns auth on automatically.
- Single shared token, resolved in priority order: `NEXORA_TOKEN` env →
  `<data>/token` (generated `0600` on first run, printed once at startup) → a
  fresh 32-byte random token. Log in at `/login` (sets an `HttpOnly`,
  `SameSite=Strict` cookie) or send `Authorization: Bearer <token>` for
  scripts. `/login` and `/healthz` are the only public routes; HTML pages
  redirect to `/login`, machine endpoints get `401`.
- CSRF is mitigated by the `SameSite=Strict` cookie. No TLS in-process — a
  reverse proxy is the documented path for exposing it.

### Tests
- 23/23 green (16 unit + 7 integration), clippy clean. New auth unit tests
  (loopback detection, constant-time compare, cookie parsing, token
  resolve/persist/0600/force) and integration tests driving the real router via
  `tower::oneshot`: gated routes, cookie + Bearer acceptance, wrong-token
  rejection, and the loopback no-auth default. Live smoke test confirmed every
  behavior plus both auto-auth regressions (loopback stays open, non-loopback
  generates a `0600` token).

## [1.2.0] - 2026-12-13

### Added
- **SQLite list index**: run and pipeline lists are served from a bundled
  SQLite index (`<data-dir>/index.db`) in one query instead of re-reading and
  re-parsing every JSONL file. Compiled in via `rusqlite` `bundled` — no
  system dependency, single binary preserved.
- The index is a **derived cache**: JSONL files stay the source of truth,
  detail views still read them, and the index reconciles from them on startup
  (only records missing from the index). Deleting or corrupting `index.db`
  never loses data — Nexora rebuilds it.

### Tests
- 14/14 green (9 unit + 5 integration), clippy clean. New index unit tests:
  upsert/list round-trip, newest-first ordering, and reconciliation of
  pre-existing files. Live smoke test verified list-via-index and
  cross-restart persistence.

## [1.1.0] - 2026-12-13

### Added
- **Pipelines**: sequential agent stages from the dashboard, sharing one
  metis session (`nexora-<pipeline-id>`) for context continuity. Each stage is
  a normal run linked back via `pipeline_id` + `stage`; pipeline detail page
  with a live stage table; stopping a pipeline kills the current stage and
  prevents the rest from starting.
- **API-key env handoff**: the form key is passed as `METIS_API_KEY` in the
  agent's environment instead of `argv` — no longer visible in `ps`.
- **Auto-approve passthrough**: dashboard checkbox forwards `--auto-approve`
  to the agent for unattended stages.
- **Process-group kill**: children spawn with `process_group(0)`; stop does
  `killpg(SIGKILL)` so grandchild subprocesses die and the reader sees EOF
  (fixes runs stuck in `running` after stop).
- Pipeline persistence under `~/.local/share/nexora/pipelines/<id>.jsonl`.

### Tests
- 11/11 green (6 unit + 5 integration), clippy clean. New integration cases:
  stop kills the whole process group (regression for the orphan bug), pipeline
  runs stages sequentially and links runs.

## [1.0.0] - 2026-12-13

### Added
- **v1 scope complete: monitor/dashboard**, verified end-to-end against a real
  metis-agent run on a local OpenAI-compatible model endpoint (run started,
  streamed, completed with status `done`; transcript persisted).
- Rewritten README: architecture diagram, run lifecycle table, HTTP surface
  reference, roadmap.

No functional changes since 0.1.0 — 1.0.0 marks completion of the v1 plan
(start/watch/stop agent runs, live transcripts, history, localhost security
model) with every stage verified: unit + integration tests (9/9), clippy
clean, live smoke test, and a real end-to-end agent run.

## [0.1.0] - 2026-12-13

### Added
- Initial release: **Nexora v1 — monitor/dashboard**.
- `nexora serve` (default subcommand): localhost dashboard on
  `127.0.0.1:7777`, server-rendered with Askama, live updates over SSE.
- Start / watch / stop agent runs: spawns any metis-compatible agent with
  `--json --once "<task>"` (+ `--model` / `--base-url` / `--api-key` / cwd).
- NDJSON event ingestion adopting the metis-agent `--json` contract
  (step / text / tool_call / tool_result / done / error / compact; unknown
  types preserved, malformed lines dropped).
- Per-run JSONL persistence under `~/.local/share/nexora/runs/<id>.jsonl`
  (append-only events, meta-line rewrite on status change; torn-write safe).
- Run lifecycle: graceful stop (killed), crash-without-terminal-event
  recorded as error with an explanatory synthetic event.
- Integration tests with a fake bash agent emitting canned NDJSON
  (completion+persistence, stop→killed, crash→error) — no model needed.
- GitHub release workflow: builds and attaches the binary on any `v*` tag.
- Docs: README (event contract, security notes), AGENT.md handbook.