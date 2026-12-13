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
2021)**, shipped as a **single binary**. v1 was deliberately narrow: a
localhost dashboard that **starts, watches, and stops agent runs**. v1.1 added
the first orchestration layer (**pipelines** — sequential agent stages sharing
one session context); v1.3 added **authentication** for non-loopback use.

It does not implement the agents. It spawns any metis-compatible agent binary
with `--json --once "<task>"` and ingests its NDJSON stdout. The event
contract and run model are the platform seed — routing and multi-agent
coordination are **v2+** and must not leak into current code paths.

Stack: `axum` (HTTP/SSE) + `askama` (server-rendered templates) + `tokio`
(runtime, subprocesses) + `serde`/`serde_json` + `chrono` + `uuid` + `clap` +
`anyhow` + `rusqlite` (bundled SQLite list index) + `rand` (auth token).
No Node build step; the only JS is ~20 lines of vanilla SSE glue in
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
│   ├── index.rs            # SQLite list index (derived cache over the JSONL)
│   ├── auth.rs             # single-token auth: resolve/validate + require_auth middleware
│   ├── pipeline.rs         # PipelineMeta/PipelineStore/PipelineRunner: sequential stages
│   ├── spawn.rs            # Runner: subprocess lifecycle, read_stream, stop
│   └── server.rs           # routes, handlers, templates, SSE, EventView
├── templates/
│   ├── layout.html         # CSS + header + global SSE script (one EventSource)
│   ├── index.html          # dashboard: run form + pipeline form + runs table (div#live)
│   ├── run.html            # detail: back link + div#live + CURRENT_RUN const
│   ├── pipeline.html       # detail: div#live + CURRENT_PIPELINE const
│   ├── login.html          # standalone sign-in page (no SSE script)
│   ├── fragment.html       # run panel + transcript (single render source)
│   ├── pipeline_fragment.html  # pipeline panel + stage table (single render source)
│   └── list_fragment.html  # runs table only (list live-refresh source)
├── tests/
│   └── integration.rs      # fake-agent e2e: done / killed / process-group / crash / pipeline / auth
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
5. **Auth posture: loopback is open, anywhere else is gated.** `nexora serve`
   binds 127.0.0.1 by default with no login (the v1 posture). A non-loopback
   bind — or `--auth` — turns auth on: one shared token (`NEXORA_TOKEN` env →
   `<data>/token` written `0600` → generated and printed once) checked by the
   `require_auth` middleware in `auth.rs`. Only `/login` and `/healthz` are
   public; HTML pages redirect to `/login`, machine endpoints (fragments, SSE,
   POSTs) get 401. CSRF rides on the `SameSite=Strict` cookie. Never add a route
   that bypasses the middleware without a deliberate reason; never re-print or
   log the token after the one-time startup line.
6. **Templates are the view layer.** Askama structs in `server.rs` must match
   template variables exactly (compile-time checked). Display formatting that
   templates can't do (chrono types, Options) lives in small `*_fmt()` methods
   on `store.rs` types (`format_duration` is shared by runs and pipelines) —
   not in templates.
7. **Pipelines are sequential and linked.** Stages run one at a time in order,
   each a normal run with its own JSONL file, linked back via
   `RunMeta.pipeline_id` + `stage`. All stages of one pipeline share the
   metis session `nexora-<pipeline-id>` for context continuity. Never run
   stages in parallel; never start a stage after the pipeline is stopped.
8. **Stopping kills the whole process group.** `read_stream`'s stop path does
   `killpg(SIGKILL)` on the child's process group (children are spawned with
   `process_group(0)`), then falls back to `child.start_kill()`. Grandchild
   shell-tool subprocesses inherit the stdout pipe — without the group kill
   the reader never sees EOF and the run hangs in `running` forever.
   Regression-tested in `tests/integration.rs`.
9. **JSONL is the truth; the SQLite index is a cache.** `index.rs` keeps a
   derived index (`<data-dir>/index.db`) of serialized metas so list views are
   one query instead of reading every file. The JSONL files stay the source of
   truth: detail views (`get`) read the files, and the index reconciles from
   them on startup (only records missing from the index). Never treat the
   index as authoritative — deleting or corrupting it must never lose data;
   Nexora rebuilds it. Every meta change (`Store::create`, `set_status`,
   `PipelineStore::write`) upserts the index; a failed upsert is logged, not
   fatal, because reconciliation heals drift.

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

- `shortcut: agent stderr discarded (stdout NDJSON carries everything), revisit if agents need crash diagnostics.`
- `shortcut: SSE broadcast capacity 1024 with drop-and-self-heal semantics, no replay buffer — runs are persisted, so re-fetch is the recovery path.`
- API keys are handed via `METIS_API_KEY` env (fixed in 1.1.0; was argv before).
- `shortcut: auth is a single shared token (one user), no accounts/rotation — add a user store only if multi-user is ever needed.`
- `shortcut: no TLS in-process — put a reverse proxy (Caddy/nginx/Tailscale) in front for anything beyond localhost.`
- `shortcut: CSRF via SameSite=Strict cookie only (no separate Origin check) — fine for same-host deploys; add Origin validation behind unusual proxies.`

---

## 6. How to change things safely

| Task | Where | Verify with |
|---|---|---|
| New event type | `events.rs` (variant + `EventView` mapping in `server.rs`) | unit test in `events.rs` w/ canned line |
| New dashboard field | `store.rs` (RunMeta/Run + `*_fmt` helpers) → template | `cargo build` (askama checks at compile time) |
| New route/handler | `server.rs` | manual: `cargo run` + curl |
| Spawn behavior | `spawn.rs` | `tests/integration.rs` (fake agent) |
| Pipeline behavior | `pipeline.rs` | `tests/integration.rs` (2-stage pipeline test) |
| Auth / middleware | `auth.rs` | `tests/integration.rs` (auth gating + loopback-default tests) |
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
4. Released: **v1.0.0** (v1 complete), **v1.1.0** (pipelines + env key
   handoff + auto-approve), **v1.2.0** (SQLite list index), **v1.3.0** (auth).