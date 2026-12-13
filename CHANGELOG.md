# Changelog

All notable changes to this project are documented here. Versions follow
semantic versioning; every breakthrough is tagged and released on GitHub.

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