# ai-digest on collectors v0.2.0 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** ai-digest installs the shared `collectors` library (package `connectors`) from the v0.2.0 tag, reports collector failures by their shared error class, keeps breaker state in its own database, shows it in `/health/deep`, and stops a hung collection.

**Architecture:** The requirement line pins the tag tarball, so the Dockerfile, deploy.sh and the Mac runner stop copying a sibling checkout. `CollectionOrchestrator` turns every collector failure into a `CollectionError` whose `kind` is the library's class name. `SchedulerService` wraps each collection in an outer timeout and flags an unexpected empty result. A `source_status` table backs the library's `StatusStore`, installed with `connectors.configure()` at app start and in the Mac runner; `/health/deep` gains a non-critical `sources` check.

**Tech Stack:** Python 3.11+, FastAPI, SQLAlchemy 2 async, Alembic, pytest-asyncio (asyncio_mode=auto), connectors 0.2.0.

**Spec:** `git -C /Users/ziv.a/repos_/collectors/collectors show v0.2.0:docs/superpowers/specs/2026-12-24-shared-source-layer-design.md` (step 2, ai-digest part), plus the library README "Source guard" section and CHANGELOG at v0.2.0.

## Global Constraints

- Work only in `/Users/ziv.a/repos_/_wt/ai-digest-collectors` (branch `feat/collectors-v0.2.0`). Never touch the main checkout, `_local-stack`, or running containers.
- Tests: `cd backend && ../.venv/bin/python -m pytest -q -o addopts="" -o log_cli=false -W ignore`. Baseline: 320 passed. No live network in tests; never reach localhost:5432.
- Never read `.env*` files (use `.env.example`), `~/.config`, `*.session` or cookie files.
- The pin, verbatim: `connectors[reddit,telegram,youtube,twitter,gnews,pytrends] @ https://github.com/zivalx/collectors/archive/refs/tags/v0.2.0.tar.gz`.
- Error kinds are the library class names: `RateLimited`, `Blocked`, `SourceDown`, `AuthFailed`, `SourceCoolingDown`, `Incomplete`, `NotFound`, `BadData`; app kinds: `MissingCredentials`, `Timeout`, `Unexpected`.
- Health details never contain error text (the route has no auth): no `last_error` anywhere in `/health/deep`.
- Out of scope, unchanged: LLM calls, the LLM abort rule and budget, the trender push path, outbound Telegram.
- Commits end with a blank line then `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. No push.

## Review Focus

1. Telegram/Reddit/YouTube swallow a failing channel and return zero items: a single-channel collector run must then be `partial`, not `ok` (Task 3 test `test_collector_run_is_partial_when_a_usually_busy_channel_comes_back_empty`).
2. YouTube collector runs pass `skip_video_ids`; an empty result there is normal and must not be flagged (Task 3 test `test_empty_youtube_result_with_skip_ids_is_not_flagged`).
3. GNews/PyTrends return `status="failed"` with only a string; the kind must still come out right for a cooling-down source (Task 2 test `test_gnews_failed_result_is_classified_from_the_breaker_status`).
4. The `source_status` table missing (migration not yet run) or the DB down must never fail a collection or the health route (Task 4 `test_store_errors_do_not_raise_out_of_a_collection`, Task 5 `test_sources_check_survives_a_failing_loader`).
5. A row written by SQLite comes back with naive datetimes; reloading must give aware UTC (Task 4 `test_roundtrip_keeps_times_utc`).

---

### Task 1: Pin the library by tag; drop the collectors_src copy

**Files:**
- Modify: `backend/requirements.txt` (replace the "NOT installed from here" comment block with the pin plus a comment: why a direct URL, how to bump, and the local-dev override `pip install -e "../collectors/collectors[reddit,telegram,youtube,twitter,gnews,pytrends]"` after `-r requirements.txt`; to try an unreleased collectors commit in Docker, point the URL at `https://github.com/zivalx/collectors/archive/<sha>.tar.gz` on a branch)
- Modify: `backend/Dockerfile` (delete the `COPY backend/collectors_src/` step and its `pip install` RUN; fix header and the "App source" comments; `pip install -r requirements.txt` now installs connectors)
- Modify: `deploy.sh` (remove `find_collectors`, `COLLECTORS_SRC`, `BUILD_CONTEXT`, the tar copy, the trap and `DEPLOY_PREPARE_ONLY`; header says the library comes from the pinned tag)
- Modify: `.gitignore` (drop `backend/collectors_src/`)
- Modify: `backend/scripts/mac/install.sh`, `backend/scripts/mac/ai-digest-daily-runner.plist.template` (`--collectors-src` becomes optional: a local override; without it PYTHONPATH is empty and the venv's pinned connectors is used)
- Modify: `README.md` (lines near 328 and 405: install/deploy text)
- Test: `backend/tests/test_deploy_files.py`, `backend/tests/test_mac_runner_files.py`

- [ ] **Step 1: Write failing tests** in `test_deploy_files.py`:
  - replace `test_requirements_do_not_pull_the_wrong_connectors_package` with `test_requirements_pin_connectors_to_the_collectors_tag`: exactly one non-comment line starting with `connectors`, equal to the pin in Global Constraints (assert the `@ https://github.com/zivalx/collectors/archive/refs/tags/v` prefix and `.tar.gz` suffix, and that every extra in `reddit,telegram,youtube,twitter,gnews,pytrends` is present).
  - `test_dockerfile_does_not_copy_a_collectors_checkout`: `"collectors_src" not in Dockerfile text` and `"collectors_src" not in deploy.sh text`.
  - In `test_dockerfile_copies_only_paths_that_exist` drop the `backend/collectors_src` exemption; in `test_dockerignore_keeps_secrets_out_of_the_context` drop the collectors_src assertion.
  - In `test_mac_runner_files.py`: `test_collectors_src_is_optional` — rendering with `--print` and no `--collectors-src` succeeds and the plist's PYTHONPATH is `""`; keep the existing test that `--collectors-src /opt/collectors/src` sets PYTHONPATH; remove the "is required" assertion.
- [ ] **Step 2: Run** `pytest tests/test_deploy_files.py tests/test_mac_runner_files.py` — expect the new tests to FAIL.
- [ ] **Step 3: Make the file changes listed above.** `bash -n deploy.sh` and `bash -n backend/scripts/mac/install.sh` must pass.
- [ ] **Step 4: Run the two test files, then the full suite** — all pass.
- [ ] **Step 5: Commit** `build: install connectors from the v0.2.0 tag instead of copying a checkout`.

The Docker build check (`DOCKER_BUILDKIT=1 docker build --secret id=corp_ca,src=/Users/ziv.a/certs/sfw-esh-root-ca.pem -f backend/Dockerfile -t ai-digest:collectors-test .` from the repo root) is run by the lead after Task 5, not by the implementer.

### Task 2: Classify collector failures in the orchestrator

**Files:**
- Modify: `backend/src/services/collection_orchestrator.py`
- Test: `backend/tests/test_collection_errors.py` (new)

**Interfaces:**
- Produces:
  - `class CollectionError(Exception)` with `__init__(self, message: str, *, source_type: str | None = None, kind: str = "Unexpected", retry_after: float | None = None, until: datetime | None = None)`; attributes of the same names; `str(e)` is `f"{kind}: {message}"` (so a run's `f"{type(e).__name__}: {e}"` reads `CollectionError: RateLimited: telegram ...`). `kind` values: Global Constraints.
  - `SOURCE_ERROR_KINDS: tuple[str, ...] = ("RateLimited", "Blocked", "SourceDown", "AuthFailed", "SourceCoolingDown", "Incomplete", "NotFound", "BadData")`.
  - `def classify_exception(exc: BaseException) -> str`: the most specific of `SOURCE_ERROR_KINDS` the exception is an instance of (import the classes from `connectors`), `"Timeout"` for `asyncio.TimeoutError`/`TimeoutError`, else `"Unexpected"`. An existing `CollectionError` keeps its kind.
  - `CollectionOrchestrator.collect(...)` raises only `UnsupportedSourceError` or `CollectionError` (same signature as today). Missing-credential errors use `kind="MissingCredentials"`; the Telegram no-TTY login error uses `kind="AuthFailed"`.
  - Result dicts from `collect_multiple` failures gain `"error_kind": <kind>`.

- [ ] **Step 1: Write failing tests** (monkeypatch `CollectionOrchestrator._collect_<type>` to raise; no network):
  - `test_each_shared_error_becomes_a_collection_error_of_that_kind` — parametrized over `RateLimited("x", source="telegram", retry_after=30)`, `Blocked`, `SourceDown`, `AuthFailed`, `SourceCoolingDown("telegram", until=<aware dt>)`, `Incomplete("x", got=1, required=5)`, `NotFound`, `BadData`: `exc.kind == type(err).__name__`, `exc.source_type == "telegram"`, `exc.__cause__ is err`; RateLimited carries `retry_after == 30`, SourceCoolingDown carries `until`.
  - `test_unknown_exception_is_unexpected` — `ValueError` → `kind == "Unexpected"`.
  - `test_missing_credentials_kind` — Twitter with no `<ref>_BEARER_TOKEN` env → `kind == "MissingCredentials"`.
  - `test_gnews_failed_result_is_classified_from_the_breaker_status` — fake `connectors.gnews` module (pattern: `tests/test_telegram_collection.py` `fake_telegram`) whose collector returns `status="failed", error="gnews is cooling down until ..."`; monkeypatch the orchestrator's status lookup (below) to return a `SourceStatus(source="gnews", state=SourceState.COOLING_DOWN, cooldown_until=...)` → `kind == "SourceCoolingDown"`; with `last_failure_class="RateLimited"` and `last_failure_at` after the call start → `"RateLimited"`; with no status → `"Unexpected"`.
  - `test_collect_multiple_reports_error_kind` — one source raising `RateLimited` → its dict has `status == "failed"` and `error_kind == "RateLimited"`.
- [ ] **Step 2: Run** `pytest tests/test_collection_errors.py` — FAIL.
- [ ] **Step 3: Implement.** In `collect()`, replace the broad wrap with: re-raise `CollectionError` unchanged (after filling `source_type` if unset); wrap everything else as `CollectionError(f"{source_type}: {e}", source_type=..., kind=classify_exception(e), retry_after=getattr(e, "retry_after", None), until=getattr(e, "until", None)) from e`. Log `SourceCoolingDown` at WARNING without traceback; others at ERROR as today. For GNews and PyTrends `status != "success"` results add `async def _failed_result_kind(self, source: str, started: datetime) -> str`: a `"... is cooling down"` error text → `"SourceCoolingDown"`; else look up `connectors.source_statuses()` for that source name (`"gnews"`, `"pytrends"`) — state `cooling_down` → `"SourceCoolingDown"`; `last_failure_at >= started` with a `last_failure_class` in `SOURCE_ERROR_KINDS` → that class; else `"Unexpected"`. Update the module docstring (error vocabulary, and that Telegram/Reddit/YouTube swallow per-channel errors in 0.2.0, so empties are handled by the scheduler).
- [ ] **Step 4: Run the new tests, then the full suite** — pass (existing `test_telegram_collection.py::test_collect_missing_credentials_raises` still passes).
- [ ] **Step 5: Commit** `feat(collection): classify collector failures by the shared error class`.

### Task 3: Scheduler outer timeout and unexpected-empty reporting

**Files:**
- Modify: `backend/src/config.py` (`FeederSettings.collection_timeout_seconds: float = 7200.0`, read with `_non_negative("COLLECTION_TIMEOUT_SECONDS", 7200)`; 0 = no timeout)
- Modify: `.env.example` (document `COLLECTION_TIMEOUT_SECONDS=7200` with a one-line comment)
- Modify: `backend/src/services/scheduler_service.py`
- Modify: `backend/src/services/collector_runs.py`
- Test: `backend/tests/test_scheduler_collection_guard.py` (new; use `tests/collector_fakes.py` and the `session_factory` fixture)

**Interfaces:**
- Consumes: `CollectionError(message, *, source_type, kind)` from Task 2.
- Produces:
  - `SchedulerService.__init__(..., collection_timeout_seconds: Optional[float] = None)` (None → settings).
  - `ALWAYS_EXPECT_DATA = ("gnews", "pytrends", "twitter", "reddit")`, `EMPTY_HISTORY_RUNS = 3` in scheduler_service.
  - New stats key `"empty_unexpected"` (0/1) in `_new_stats()`.
  - In collector_runs: `_PARTIAL_STATS` gains `"empty_unexpected"`; `EMPTY_UNEXPECTED = "no items collected (earlier runs of this channel had some)"`.

- [ ] **Step 1: Write failing tests:**
  - `test_collection_that_hangs_fails_the_cycle_with_kind_timeout` — FakeOrchestrator whose `collect` awaits `asyncio.sleep(10)`, service built with `collection_timeout_seconds=0.05`: `run_cycle_with_stats` raises `CollectionError` with `kind == "Timeout"`; the stored Cycle is FAILED with `"Timeout"` in `error_message`.
  - `test_zero_timeout_means_no_timeout` — `collection_timeout_seconds=0` and a 0.05 s sleep completes.
  - `test_empty_result_after_busy_runs_is_flagged` — insert a completed Cycle named `finance-feeder:<cfg>` with `config_snapshot={"collect_spec": {"channels": ["NoamGil"]}, "stats": {"collected": 4}}`; run a telegram cycle whose orchestrator returns `[]` → `stats["empty_unexpected"] == 1` and a WARNING log naming the config.
  - `test_empty_result_without_history_is_not_flagged` — same, no earlier cycle → `0`.
  - `test_empty_after_three_empty_runs_is_not_flagged` — three newest earlier cycles collected 0 (a fourth older one collected 5) → `0`.
  - `test_empty_gnews_result_is_always_flagged` — source_type `gnews`, no history → `1`.
  - `test_empty_youtube_result_with_skip_ids_is_not_flagged` — youtube, history busy, `spec_overrides={"skip_video_ids": ["a"]}` → `0`.
  - `test_collector_run_is_partial_when_a_usually_busy_channel_comes_back_empty` — via `CollectorRunService(...).run_channel` with a fake trender (see `tests/test_daily_runner.py` for fakes): busy history for `collector-mac:<cfg>` with channels `["NoamGil"]`, empty collection → `run.status == "partial"`, `run.error == EMPTY_UNEXPECTED`, and `last_local_ok` does not advance to this run.
  - `test_failed_run_error_names_the_kind` — orchestrator raises `CollectionError("telegram: flood", source_type="telegram", kind="RateLimited")` → `run.status == "failed"` and `"RateLimited" in run.error`.
- [ ] **Step 2: Run** the new file — FAIL.
- [ ] **Step 3: Implement.**
  - In `_collect_new`, call the orchestrator through `asyncio.wait_for(..., timeout)` when timeout > 0; on `asyncio.TimeoutError` raise `CollectionError(f"{source_type}: collection took longer than {timeout:g} s", source_type=source_type, kind="Timeout")`. The collector is cancelled; note in a comment that a thread it started (Whisper) keeps running.
  - `_collect_new` gains `history_name: Optional[str] = None`; `run_cycle_with_stats` passes `f"{cycle_prefix}:{source_config.name}"` (`dry_run` passes None: never flagged). When `stats["collected"] == 0` and `history_name` and not `collect_spec.get("skip_video_ids")`: flagged if `source_type in ALWAYS_EXPECT_DATA` and the spec names something to fetch (channels/subreddits/query/keywords non-empty), else if any of the `EMPTY_HISTORY_RUNS` newest COMPLETED cycles named `history_name` whose `config_snapshot["collect_spec"]["channels"]` equals this spec's channels had `stats.collected > 0` (scan at most 200 newest rows in Python, as `last_local_ok` does). Flagged → `stats["empty_unexpected"] = 1` and `logger.warning("%s: collector returned no items; earlier runs had some (a failing channel is skipped silently by the collector)", history_name)`.
  - In `run_all`, a `CollectionError` with kind `SourceCoolingDown` logs at WARNING without `exc_info`.
  - In `CollectorRunService._apply`, `stats.get("empty_unexpected")` (and no budget/problem status already set) → `partial` with `EMPTY_UNEXPECTED`.
- [ ] **Step 4: Run the new tests, then the full suite** — pass.
- [ ] **Step 5: Commit** `feat(scheduler): outer collection timeout and report unexpectedly empty collections`.

### Task 4: `source_status` table as the library's StatusStore

**Files:**
- Create: `backend/src/models/source_status.py` (model `SourceStatusRow`, table `source_status`; export from `src/models/__init__.py`)
- Create: `backend/alembic/versions/20261225_1000-b2d4f6a8c0e1_source_status.py` (`revision = "b2d4f6a8c0e1"`, `down_revision = "a1c3e5f7b9d2"`; create table / drop table; follow the existing migrations' style, including any "table already exists" guard they use)
- Create: `backend/src/services/source_status_store.py`
- Modify: `backend/src/main.py` (startup, after `init_db()`), `backend/src/daily_runner.py` (`build_services()`)
- Test: `backend/tests/test_source_status_store.py` (new), `backend/tests/test_migrations.py` (head contains `source_status`)

**Interfaces:**
- Produces:
  - Columns: `source String(100) PK`, `state String(20) not null default "ok"`, `last_success_at DateTime(timezone=True)`, `last_failure_class String(50)`, `last_failure_at DateTime(timezone=True)`, `last_error String(300)`, `consecutive_failures Integer not null default 0`, `cooldown_until DateTime(timezone=True)`, `updated_at DateTime(timezone=True)` set on every save.
  - `class DbStatusStore` with `__init__(self, session_factory=None)` (None → `src.database.AsyncSessionLocal`, resolved lazily) and async `load(source) -> SourceStatus | None`, `save(status: SourceStatus) -> None` (upsert; on a concurrent-insert `IntegrityError` roll back and update once), `load_all() -> list[SourceStatus]` (sorted by source). Rows convert with `SourceStatus.from_dict` / `to_dict` minus `updated_at`.
  - `def install_status_store(session_factory=None) -> DbStatusStore`: `connectors.configure(store=DbStatusStore(session_factory))`, logs one INFO line, returns the store.

- [ ] **Step 1: Write failing tests** (the `session_factory` fixture; call `connectors.common.guard.reset_registry()` in a fixture teardown):
  - `test_save_then_load_roundtrip` — save a status with every field set, `load` equals it.
  - `test_roundtrip_keeps_times_utc` — loaded datetimes are tz-aware UTC and equal the saved instants.
  - `test_save_updates_an_existing_row` — two saves for one source → one row, latest values.
  - `test_load_missing_is_none_and_load_all_is_sorted`.
  - `test_breaker_state_survives_a_restart` — `install_status_store(session_factory)`, policy `BreakerPolicy(failure_threshold=...)` low enough (read its field names in the installed package), run `connectors.guarded("gnews", fail)` until open; `reset_registry()`; install again with the same factory → `await connectors.guarded("gnews", ok)` raises `SourceCoolingDown` without calling `ok`.
  - `test_store_errors_do_not_raise_out_of_a_collection` — a session_factory whose sessions raise on execute: `guarded("x", ok)` still returns ok's value.
  - `test_migrations.py`: fresh upgrade has table `source_status` with the columns above.
- [ ] **Step 2: Run** — FAIL.
- [ ] **Step 3: Implement** the model, migration, store and the two `install_status_store()` calls (startup: always, wrapped so a failure only logs).
- [ ] **Step 4: Run the new tests, `test_migrations.py`, then the full suite** — pass.
- [ ] **Step 5: Commit** `feat(sources): persist breaker state in a source_status table`.

### Task 5: `sources` section in /health/deep

**Files:**
- Modify: `backend/src/health.py`, `backend/src/config.py` (`FeederSettings.health_critical_sources: str = ""` from `os.getenv("HEALTH_CRITICAL_SOURCES", "")`), `.env.example` (document it, commented out, e.g. `# HEALTH_CRITICAL_SOURCES=telegram,youtube`)
- Test: `backend/tests/test_health.py`

**Interfaces:**
- Consumes: the configured store via `connectors.source_statuses()` (Task 4 wires it at startup).
- Produces: `deep_health(..., sources_loader=None)` (None → `connectors.source_statuses`). Result keeps `status` and `checks`; adds `checks["sources"] = {"ok": bool, "detail": str}` and top-level `"sources": [ {source, state, critical, last_success_at, last_failure_class, last_failure_at, consecutive_failures, cooldown_until} ]` (ISO strings or null; no `last_error`).

- [ ] **Step 1: Write failing tests** (pass `sources_loader` returning `SourceStatus` lists; settings via `_settings()` extended with `health_critical_sources`):
  - `test_sources_ok_when_all_ok` — detail `"2 source(s), all ok"`; check ok.
  - `test_non_critical_cooling_down_source_is_reported_but_ok` — gnews cooling down → check ok, overall status stays `"ok"`, detail contains `"gnews: cooling_down"`, `sources[0]["critical"] is False`.
  - `test_critical_source_down_degrades` — `health_critical_sources="telegram"`, telegram `down` → check not ok, status `"degraded"`, HTTP code 200.
  - `test_sources_never_include_error_text` — a status with `last_error="secret-ish"` → the string appears nowhere in `json.dumps(result)`.
  - `test_no_sources_yet` — empty list → ok, detail `"no sources used yet"`.
  - `test_sources_check_survives_a_failing_loader` — loader raises → check ok with detail `"source status unavailable"`, status unaffected.
  - `test_database_down_still_reports_sources_skipped` — existing DB-down path adds `checks["sources"]` as ok `"skipped, database down"`.
- [ ] **Step 2: Run** `pytest tests/test_health.py` — new tests FAIL.
- [ ] **Step 3: Implement** `_sources_check(settings, loader) -> tuple[dict, list]` called after the DB checks; detail lists non-ok sources as `"<name>: <state>"` (plus `" until HH:MMZ"` for a cool-down), joined by `"; "`. Update the module docstring's check list.
- [ ] **Step 4: Run `test_health.py`, `test_main.py`, then the full suite** — pass.
- [ ] **Step 5: Commit** `feat(health): sources section in /health/deep, non-critical by default`.

### After the tasks (lead)

Full suite; Docker build check (Task 1 command, tag `ai-digest:collectors-test`); `python -c "import connectors; print(connectors.__version__)"` inside the built image prints `0.2.0`; final whole-branch review; report commits, test counts, migration id `b2d4f6a8c0e1`, local-stack rebuild steps.
