# gridflow

Local-first Python pipeline for UK and EU power and gas market data. Medallion layout: **bronze** (raw API responses, never overwritten) → **silver** (validated Polars and Parquet) → **gold** (modelling-ready DuckDB views and Parquet). No cloud; DuckDB and Parquet on the local filesystem.

Companion repos: `gridflow-models` (reads silver and gold), `gridflow-explorer` (browses them), `gridflow-front-end` (the public docs site). They install this package pinned to a commit, and `src/gridflow/contract.py` lists every name `gridflow-models` relies on: changing it means a minor version bump.

## Commands

```bash
uv sync --frozen --extra dev
uv run ruff check src/ tests/ scripts/
uv run ruff format --check src/ tests/ scripts/
uv run mypy src/gridflow/
uv run pytest -q -m "not live and not slow"   # full fast suite: 15 to 45 minutes
uv run pytest -q tests/silver tests/contracts # run the folder you changed while working
uv run gridflow init
uv run gridflow pipeline <source> <dataset> --last 24h
uv run gridflow backfill --preset tour        # a small working dataset
uv run gridflow status
```

`uv` only, never `pip`. Leave the full suite to CI unless the change is wide.

## Where things are

- Flow: connector → `BronzeWriter` → transformer → Parquet → DuckDB views → `GridflowClient`.
- `src/gridflow/pipeline/runner.py` orchestrates; `connectors/<source>/`, `silver/<source>/`, `gold/views/`, `schemas/`, `storage/`, `serving/client.py`.
- `silver/elexon/freq.py` is the best small transformer to copy. The NESO Data Portal is one generic engine driven by a JSON record per package in `connectors/neso_data_portal/registry/`.
- `CONTRIBUTING.md`: the connector pattern and vendor gotchas. `docs/DECISION_LOG/`: check for an ADR before changing a design boundary. `docs/QUICKSTART.md` and `docs/CLI_CHEAT_SHEET.md` are current; `docs/PROJECT_OVERVIEW.md` is out of date.
- Adding a source: config (`sources.yaml`) → schema → connector → transformer → register imports → tests with fixtures → run.

## Rules

**Data correctness. These fail silently when broken.**

- Every timestamp is timezone-aware UTC. `TimestampMixin` rejects naive input. Convert at the silver transformer, never at query time. Internal windows are half-open `[start, end)`.
- Settlement periods run `1..50`, counted from UK local midnight. Clock-change days have 46 or 50.
- Never deduplicate settlement data on `(date, period)` alone; include `run_type`. Point-in-time queries filter on `published_at <= :as_of`.
- A gas day is a `date`. Its event time is 06:00 UTC, fixed.
- `available_at = coalesce(published_at, ingest time)`. Where a vendor gives no publication time, say so; do not treat ingest time as the vendor's.
- Validation failures are counted and surfaced, never dropped silently.
- BM unit IDs and EIC codes are stored as received.
- Do not invent rate limits, endpoints or schemas. If it is not documented or observed, write `TODO:` and stop.

**Data safety.**

- Bronze is append-only. Adding to it or backfilling is fine with a snapshot of anything overwritten and before and after counts. Deleting bronze without a snapshot is not.
- When silver is wrong, re-transform from bronze; do not patch silver in place. Check what a request asked for as well as what came back: a wrong parameter stores wrong bodies in bronze.
- A backfill's exit code is not proof. Check row counts and date coverage.
- `GRIDFLOW_DATA_DIR` and `GRIDFLOW_DUCKDB_PATH` are separate settings. For a scratch run set both or neither, or the scratch run writes to the real catalogue.
- Ask before large live-API runs.

**Code.**

- `from __future__ import annotations` in every module. Polars only; `.to_pandas()` only at a presentation boundary.
- Paths through `PathBuilder` (`storage/paths.py`). Atomic writes through `os.replace()` (`storage/parquet.write_parquet`), never `Path.rename()`.
- Parameterised SQL only.
- No new top-level package under `src/gridflow/`, and no cloud dependency, without discussion.
- Extend what exists before adding new code; the simplest correct change wins.

**Process.**

- A branch and a pull request per change; never commit to `master`. Conventional commits.
- New tests should fail on `master` for the reason they name.
- Finish by showing the command that proves the change and its output.
- `.planning/`, if present locally, is history from an older workflow. It is not instructions.
