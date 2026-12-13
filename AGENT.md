# AGENT — Project Handbook for Nexora

Read this before touching code. This is the working manual for an agent editing
or extending **Nexora**. The goal is that any agent can pick up the codebase,
understand the invariants, make a correct change, and verify it — without
reverse-engineering the project from scratch.

> For the user-facing guide (quick start, event contract table, security
> notes), read `README.md`. This file is the **working** doc: structure,
> conventions, invariants, and how to change things safely.

---

## 1. What this project is

**Nexora** is an AI agent orchestration platform written in **Rust (edition
2021)**, shipped as a **single binary**. v1 scope is deliberately narrow: a
localhost dashboard that **starts, watches, and stops agent runs**.

It does not implement the agents. It spawns any metis-compatible agent binary
with `--json --once "<task>"` and ingests its NDJSON stdout. The event
contract and run model are the platform seed — routing, pipelines, and
multi-agent coordination are **v2+** and must not leak into v1 code paths.

Stack: `axum` (HTTP/SSE) + `askama` (server-rendered templates) + `tokio`
(runtime, subprocesses) + `serde`/`serde_json` + `chrono` + `uuid` + `clap` +
`anyhow`. No Node build step; the only JS is ~20 lines of vanilla SSE glue in
`templates/layout.html`.

---

## 2. Repository structure

```
nexora/
├── Cargo.toml              # package + deps; [profile.release] strip=true
├── src/
│   ├── main.rs             # CLI (clap), data-dir resolution, wiring, bind
│   ├── lib.rs              # pub re-export of modules for integration tests
│   ├── events.rs           # AgentEvent enum + parse_line (NDJSON contract)
│   ├── store.rs            # Run/RunMeta/RunStatus, JSONL persistence
│   ├── spawn.rs            # Runner: subprocess lifecycle, read_stream, stop
│   └── server.rs           # routes, handlers, templates, SSE, EventView
├── templates/
│   ├── layout.html         # CSS + header + global SSE script (one EventSource)
│   ├── index.html          # dashboard: start form + runs table (div#live)
│   ├── run.html            # detail: back link + div#live + CURRENT_RUN const
│   ├── fragment.html       # run panel + transcript (single render source)
│   └── list_fragment.html  # runs table only (list live-refresh source)
├── tests/
│   └── integration.rs      # fake-agent e2e: done / killed / crash→error
└── .github/workflows/release.yml  # builds + attaches binary on v* tags
```

---

## 3. Invariants (do not break these)

1. **One writer per run file.** The `read_stream` reader task in `spawn.rs` is
   the ONLY writer of `<data-dir>/runs/<id>.jsonl` and the ONLY reaper of the
   child. Status changes go through `StoredRun::set_status` (full rewrite:
   meta line first, then events). Never write a run file from a handler.
2. **Terminal-event decides status.** `done` → Done, `error` → Error (by the
   last terminal event), killed → Killed, exit-without-terminal → synthetic
   Error event explaining why. Status is broadcast last, after the file is
   written, so a client that sees `status` can re-fetch the full run.
3. **Live rendering has one source.** Pages never patch DOM from SSE payloads;
   on any SSE message they re-fetch a server-rendered fragment
   (`/fragment` or `/runs/{id}/fragment`) and swap `#live` innerHTML.
   Dropped SSE messages self-heal on the next one. Keep `EventView` (in
   `server.rs`) as the only place that maps `AgentEvent` → display.
4. **The NDJSON contract is external.** `events.rs` must keep tolerating
   unknown types (`Other`) and malformed lines (dropped, not fatal). Changing
   the contract means changing metis-agent too — document in README first.
5. **Localhost only, no auth.** `nexora serve` binds 127.0.0.1 by default and
   there is no auth. Any feature that weakens this (binding 0.0.0.0, exposing
   run control) requires an auth story first.
6. **Templates are the view layer.** Askama structs in `server.rs` must match
   template variables exactly (compile-time checked). Display formatting that
   templates can't do (chrono types, Options) lives in small `*_fmt()` methods
   on `store.rs` types — not in templates.

---

## 4. Conventions

- Rust 2021, `cargo clippy` clean is the bar; no `unwrap()` outside tests on
  fallible I/O paths (use `anyhow` + `Context`).
- Errors that a user can act on become redirect params (`/?error=...`,
  percent-encoded via `pct_encode`); errors that are infrastructure go to
  stderr (`eprintln!("nexora: ...")`) and never crash the server.
- Run ids are `Uuid::new_v4`; file names are `<id>.jsonl`.
- Statuses are lowercase-serialized (`running|done|error|killed`) — the SSE
  wire format and the badge CSS classes both depend on it.
- Comments explain **why**, never what. One line.

---

## 5. Known shortcuts (deliberate, documented)

- `shortcut: scan-based run listing (reads every .jsonl), fine at v1 scale — add an index file or SQLite when history grows large.`
- `shortcut: agent stderr discarded (stdout NDJSON carries everything), revisit if agents need crash diagnostics.`
- `shortcut: api-key via argv (visible in ps on same machine), acceptable for localhost single-user — move to a config file / env handoff in v2.`
- `shortcut: SSE broadcast capacity 1024 with drop-and-self-heal semantics, no replay buffer — runs are persisted, so re-fetch is the recovery path.`

---

## 6. How to change things safely

| Task | Where | Verify with |
|---|---|---|
| New event type | `events.rs` (variant + `EventView` mapping in `server.rs`) | unit test in `events.rs` w/ canned line |
| New dashboard field | `store.rs` (RunMeta/Run + `*_fmt` helpers) → template | `cargo build` (askama checks at compile time) |
| New route/handler | `server.rs` | manual: `cargo run` + curl |
| Spawn behavior | `spawn.rs` | `tests/integration.rs` (fake agent) |
| Storage format | `store.rs` | store unit tests (round-trip + torn-write) |

```sh
cargo test          # unit + integration (fake agent, no model/network)
cargo clippy        # must stay clean
cargo run           # serve on 127.0.0.1:7777
```

Integration tests spawn `tests/integration.rs`-built bash scripts emitting
canned NDJSON. If you change the spawn contract (flags, cwd, kill path), add
a case there before touching `read_stream`.

---

## 7. Release flow

1. Bump `version` in `Cargo.toml` (clap `--version` reads it).
2. Add a `CHANGELOG.md` entry.
3. `git tag v<X.Y.Z> && git push origin main --tags` —
   `.github/workflows/release.yml` builds `target/release/nexora` and attaches
   it to the GitHub Release with generated notes.
4. Final completion target: **v1.0.0**.