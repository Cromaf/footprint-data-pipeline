# GFN Carbon Footprint Pipeline

Ingests [Global Footprint Network](https://data.footprintnetwork.org) data into a warehouse to feed a dashboard of **carbon footprint by country since 2010**.
Runs fully locally (disk + DuckDB); the same code targets AWS (S3 + Snowflake).

## Quick start

```bash
python -m venv .venv
.venv\Scripts\activate             # Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env               # set GFN_API_KEY

python -m gfn_pipeline all         # countries → types → footprint (2010 → latest year)
pytest                             # fixture-based, no network
ruff check .
```

Output: `data/raw/`, `data/processed/`, `data/runs/` and `data/warehouse.duckdb`.

## CLI

Every entity and every step runs on its own. Steps exchange only files, never in-memory data.

```bash
python -m gfn_pipeline all [--years 2015-2020]
python -m gfn_pipeline <entity> [--run-id X] [--years ...]        # extract + transform + load
python -m gfn_pipeline <entity> extract [--run-id X] [--years ...]
python -m gfn_pipeline <entity> transform --run-id X
python -m gfn_pipeline <entity> load --run-id X
```

Entities: `countries`, `types`, `footprint`. `--years` applies to `footprint` only and is validated against `/years`.
Re-running any step with the same `run_id` is idempotent.

## Pipeline

| Step | Input → output |
|---|---|
| extract | GFN API → `raw/gfn/<entity>/ingestion_date=…/run_id=…/*.json` (as received) |
| transform | raw → `processed/gfn/<table>/…/run_id=…/<table>.parquet` (typed, validated, `_run_id`, `_row_hash`) |
| load | processed → `TRUNCATE` staging → copy → count → `MERGE` into core, one transaction |

- Each step finds its input through the previous step's run record (`runs/run_id=…/<entity>_<step>.json`) and writes one row to `ops.ctl_pipeline_run`.
- The MERGE reads only this run's staging rows and updates a row only when `_row_hash` changes. `_inserted_at` is never touched.

## Data model

| Table | Key | Content |
|---|---|---|
| `core.dim_country` | `country_code` | Countries, with `is_aggregate` (World, regions) and `is_historical` (e.g. Sudan (former)) |
| `core.dim_record_type` | `code` | GFN record types (`EFCtot` → `EFConsTotGHA`, …) |
| `core.fct_footprint` | `country_code, year, record` | Value + land-type breakdown (`carbon`, …), `has_breakdown` |
| `core.vw_carbon_by_country_year` | – | Dashboard view: one row per real country and year |
| `ops.ctl_pipeline_run` | `run_id, step, entity` | Status, timings, rows in/out/inserted/updated, DQ warnings, params |

Audit columns:
- core tables: `_run_id`, `_row_hash`, `_inserted_at`, `_updated_at`
- staging tables (`staging.stg_*`): `_run_id`, `_row_hash`, `_source_file`, `_loaded_at`

Records loaded: total footprint, footprint per person and population (`EFCtot`, `EFCpc`, `pop`).

## Data quality

- **Hard (stop the step):**
  - non-empty, primary key unique, required columns not null
  - `2010 ≤ year ≤ current year`, `value`/`carbon` ≥ 0
  - expected record codes present
  - fact keys exist in both dims
- **Soft (logged in `ctl_pipeline_run.dq_warnings`):**
  - carbon null rate, empty API responses
  - duplicate record names in `/types`
  - row-count drop > 10% per year versus the warehouse

**GFN quirks found:**
- Requests take the short code (`EFCtot`); responses return the long name (`EFConsTotGHA`).
- `/countries` mixes countries with 27 aggregates.
- 2024–2025 are estimates with no carbon breakdown, so the carbon series effectively ends in 2023.
- About 33 countries never have carbon (`has_breakdown = false`).
- `/types` maps `earth` and `BCtot` to the same record.
- A missing or invalid API key returns 403, not 401.

## AWS target architecture (not deployed)

```
EventBridge Scheduler (monthly)
  → Step Functions  (one run_id = execution id; Map over years; retries; catch → SNS)
      → Lambda extract   → s3://…/raw/…        (append-only)
      → Lambda transform → s3://…/processed/…  (Parquet)
      → Lambda load      → Snowflake: TRUNCATE staging → COPY INTO (this run's files) → MERGE core
Secrets Manager (GFN key, Snowflake creds) · IAM role per Lambda
Monitoring: CloudWatch logs/alarms → SNS · ops.ctl_pipeline_run · Snowflake COPY_HISTORY
```

The Snowflake load SQL is generated from the same table specs as the DuckDB load (`sql/snowflake/`, refreshed with `python scripts/render_snowflake_sql.py`). A test fails if it drifts.

## Design choices

- **S3 layers as the contract between steps.** Steps are decoupled, and any run can be replayed from raw without calling the API again.
- **Local adapters mirror the cloud ones.** Disk for S3 and DuckDB for Snowflake, behind small `Storage` and `Warehouse` interfaces. The business logic is shared.
- **COPY run by the orchestrator instead of Snowpipe.** The load step knows exactly which files belong to its run; Snowpipe can't say when a run's files have all landed. Near-real-time loading gains nothing for yearly data.
- **Step Functions + Lambda instead of MWAA.** A few thousand rows a year don't justify Airflow's fixed cost. ECS Fargate is the fallback if a step outgrows Lambda's 15-minute limit.
- **Hash-based MERGE.** Re-runs are idempotent, and `_updated_at` only moves when data really changes, which suits incremental downstream models.
- **One year per API call.** It's the documented usage (`all/all` works but isn't documented), and it maps naturally to a Step Functions Map.

## Project layout

```
src/gfn_pipeline/   config · extract · transform · quality · storage · warehouse · tracking · pipeline · schemas
sql/snowflake/      generated load scripts (TRUNCATE → COPY → count → MERGE)
scripts/            sample_api.py (refresh fixtures) · render_snowflake_sql.py
tests/              pytest with saved API responses in tests/fixtures/
```

## Next steps

- Snowflake adapter running `sql/snowflake/`, plus Snowflake DDL (stage, staging and core tables)
- Lambda handlers (`handlers.py`) and the Step Functions definition; infrastructure as code with Terraform
- GitHub Actions CI (ruff + pytest)
- dbt downstream: staging → `carbon_by_country_year` mart, with tests
