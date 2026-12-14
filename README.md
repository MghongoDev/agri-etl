# Kenya Agri Atlas Data Pipeline

A Python ETL pipeline that extracts agricultural data from the [Kenya Agri Atlas](https://saficagriatlas.strathmore.edu), normalizes it into one record schema, checks it, and loads it into Postgres. Airflow can orchestrate the phases. Neon is the default warehouse when its connection string is present. The local Compose warehouse remains the fallback.

All documentation for this project lives in this README. The map below follows the Divio four-part model: tutorial, how-to, reference, and explanation.

## Documentation map

| Part | What you find here |
| --- | --- |
| Tutorial | Quickstart, local run, and the first full pipeline |
| How-to | Run, load, DQ only, Neon, Airflow, and troubleshooting |
| Reference | Configuration, data model, data quality, CLI, and the run manifest |
| Explanation | Architecture, design decisions, operational notes, and known caveats |

## Current verification

Verified on 2026-12-13 with the project virtualenv and the commands in this README.

| Check | Command | Result |
| --- | --- | --- |
| Full pipeline | `make run` | Exit 0. 1,489 rows across 9 partitions. DQ 9 passed, 0 failed. 1,489 rows loaded to Neon. Public swap completed. Failures 0. |
| Tests | `make test` | 28 passed |
| Lint | `make lint` | All checks passed |
| Compile | `python3 -m compileall -q agri_etl dags tests` | Ok |
| Neon query | `psql "$DATABASE_URL_UNPOOLED" -c "SELECT count(*) FROM public.agri_metrics;"` | The full table has 5,956 rows at last check, including earlier loads. The current run loaded 1,489 rows: agristatistics 768, priorities 343, crops 133, macro 61, trade 56, livestock 53, employment 37, counties 30, sources 8. Eighteen rows have NULL `value` and non-null `value_text`; all 1,489 rows have `value_text`. |
| Airflow stack | `make docker-up`, trigger `agri_atlas` | Stack healthy; init exit 0; manual run `manual__2026-12-13T21:07:51+00:00` succeeded with all six tasks success. Manifest: 1,489 rows across 9 partitions, no page failures, no run failures. |

The Neon project is `agri_etl` on branch `production` (Postgres 18). The default storage is Neon when `DATABASE_URL_UNPOOLED` or `DATABASE_URL` is set. The local `warehouse` service is the fallback.

## Quickstart

### Requirements

- Python 3.10 or newer.
- A Neon project and branch, or a local Postgres.
- A virtualenv. `make setup` creates `.venv` and installs the package plus dev dependencies:

```bash
make setup
```

### Local CLI with Neon

From the repository root, with `DATABASE_URL_UNPOOLED` or `DATABASE_URL` in `.env`:

```bash
make run
```

`make run` runs the six phases in order: extract pages, extract stories, extract APIs, normalize, run DQ gates, and load. With the Neon DSN present, the loader writes to Neon. The current `.env` contains the Neon variables that `neon deploy` pulled. `make run` prefers `.venv/bin/python` when it exists; if dependencies are missing it prints a hint to run `make setup` instead of failing with an import error.

If `.env` is missing, copy the template and fill in the DSN or the local warehouse settings:

```bash
cp -n .env.example .env
```

`neon deploy` pulls the Neon variables into `.env` when the project is linked. Do not commit `.env`.

### Full Compose stack

```bash
make docker-up
```

The target creates `.env` from `.env.example` only when `.env` is missing, then starts Airflow, the Airflow metadata database, the analytics warehouse, telegraf, Prometheus, and Grafana. Open:

- Airflow: http://localhost:8080, user `admin`, password `admin`
- Grafana: http://localhost:3000, user `admin`, password from `GRAFANA_ADMIN_PASSWORD` (default `admin` in `.env.example`)
- Prometheus: http://localhost:9090

A fresh metadata database creates the DAG paused. Run `docker compose exec airflow-scheduler airflow dags unpause agri_atlas`, or toggle it in the UI, before triggering. Then trigger the `agri_atlas` DAG in the Airflow UI, or wait for the daily 06:00 UTC schedule. The DAG runs the three extract branches in parallel, then `normalize`, `dq_gates`, and `warehouse_load`. Retries are 2 with a 5-minute delay. `max_active_runs` is 1.

To use Neon with the Compose stack, put `DATABASE_URL_UNPOOLED` and/or `DATABASE_URL` in `.env` before starting. The compose file passes both to the Airflow services. The local `WAREHOUSE_*` settings remain the fallback when no Neon DSN is present.

The stack was verified with a manual DAG run that completed successfully. See "Current verification" and the Airflow section for the run id and task states.

## The pipeline

```text
extract_pages --+
extract_stories +--> normalize --> dq_gates --> warehouse_load
extract_apis ----+
```

Each phase:

- Extract: fetch chapter pages, stories, and API or Modelling payloads. Requests are 1.5 seconds apart, with a 30-second timeout and 3 attempts. The raw cache in `raw/` prevents a second fetch while a snapshot exists. Failures are recorded per item; one bad item does not stop the phase. The CLI exits nonzero when any failure is recorded.
- Normalize: rebuild the nine partitions from the clean intermediates. Each partition is written as JSON and a CSV twin. The current data has 1,489 rows.
- DQ: run the gates in `dq.yml` over the normalized partitions. The current run passed 9 of 9.
- Load: insert each partition into `staging.agri_metrics`, write the partition JSON to `public.raw_payloads`, then truncate and copy staging into `public.agri_metrics` in one transaction. Public holds the previous complete snapshot or the new complete one, never a partial mix.
- Run context: one `RunContext` per run writes `logs/events_<run_id>.jsonl`, `logs/run_<run_id>.log`, and `logs/manifest_<run_id>.json`. The event log is the complete cross-task record. In Airflow, separate tasks share a run_id but not a context, so the last task's manifest wins. Use the event log for the full record.

The CLI run had 68 cache hits, 0 fetch failures, 35 charts, 340 chart points, and 1,489 rows. It finished with `failures=0`. The Airflow run recorded 1,489 rows across 9 partitions with no page or run failures.

## Architecture

| Module | Responsibility |
| --- | --- |
| `agri_etl/config.py` | Paths, source inventories, timing, warehouse settings |
| `agri_etl/http.py` | Cached, throttled, retrying HTTP fetch |
| `agri_etl/extract.py` | Parsers for RSC flight payloads, HTML tables, and KAMIS APIs |
| `agri_etl/normalize.py` | Single-record schema and partitioned outputs |
| `agri_etl/quality.py` | Config-driven DQ gates |
| `agri_etl/warehouse.py` | Staging insert, raw audit, and public swap |
| `agri_etl/runctx.py` | Events, log, stats, failures, and manifest |
| `agri_etl/metrics.py` | Statsd metrics, no-op when unset |
| `agri_etl/notify.py` | Slack failure alerts |
| `agri_etl/pipeline.py` | Phase composition for the CLI and Airflow |
| `agri_etl/cli.py` | CLI entry point and exit codes |
| `dags/agri_atlas.py` | Airflow DAG and task definitions |

The Airflow DAG has six tasks: `extract_pages`, `extract_stories`, `extract_apis`, `normalize`, `dq_gates`, and `warehouse_load`. The three extract branches run in parallel. `normalize` follows all three. `dq_gates` follows `normalize`. `warehouse_load` follows `dq_gates`. A failure in any task alerts Slack when `SLACK_WEBHOOK_URL` is set.

Storage decisions:

- Neon default. `config.database_dsn()` returns `DATABASE_URL_UNPOOLED`, then `DATABASE_URL`, then an empty value. The loader uses the DSN when it is present. `WAREHOUSE_*` is the fallback.
- Direct versus pooled. The loader prefers the unpooled or direct DSN for DDL and per-partition transactions. The pooled DSN is the fallback for normal application traffic. Direct connections avoid pool-side surprises for schema changes.
- Staging and public. Staging is the landing zone. Public is the served snapshot. The swap is atomic. `public.raw_payloads` keeps the JSON audit.
- Value and text. `value` is double precision when the string parses. Otherwise it is NULL. `value_text` always holds the exact source string when present. The current load has 18 rows with NULL `value` and text. All rows have `value_text`. This avoids the old double-precision failure on `18%`.

## Design decisions (ADRs)

### ADR-1: Neon as the default warehouse

Status: accepted.

Context: the project has a local Compose warehouse. The user asked for Neon as the default storage for the extracted data.

Decision: use Neon when `DATABASE_URL_UNPOOLED` or `DATABASE_URL` is present. Keep `WAREHOUSE_*` as the local fallback.

Consequences: the loader connects to Neon in the normal local and Airflow paths. The Compose file passes both DSN variables. Secrets stay in `.env`, which is gitignored.

### ADR-2: Keep numeric and source text separate

Status: accepted.

Context: Postgres `double precision` rejects strings such as `18%`. The legacy loader failed on counties and sources rows that contained percentages and titles.

Decision: split each normalized value into `value` (double precision when numeric) and `value_text` (the exact source string). Store NULL in `value` when the value is not numeric.

Consequences: no data is dropped. Numeric queries can use `value`. Exact text remains available in `value_text`. The current load has 18 rows with NULL `value` and text.

### ADR-3: Prefer the direct Neon DSN for the loader

Status: accepted.

Context: the loader runs DDL and per-partition transactions. PgBouncer can pool connections and change session behavior.

Decision: prefer `DATABASE_URL_UNPOOLED` for the loader. Use `DATABASE_URL` as the pooled fallback for normal application traffic.

Consequences: the loader uses a direct connection for schema changes and transactions. Applications can use the pooled DSN. The docs and compose file name both variables.

## Configuration

The project reads environment variables and loads `.env` with `python-dotenv`. Existing environment variables win over the file. The table names the variables and their defaults. Do not put a DSN or password in the repository.

| Variable | Use | Default or source |
| --- | --- | --- |
| `DATABASE_URL_UNPOOLED` | Neon direct DSN preferred by the loader | No default. Set from `neon deploy` or your Neon dashboard. |
| `DATABASE_URL` | Neon pooled DSN fallback | No default. Set from `neon deploy` or your Neon dashboard. |
| `WAREHOUSE_HOST` | Local or Compose warehouse host | `warehouse` in the project defaults. From the host, use `localhost` with port 5433. |
| `WAREHOUSE_PORT` | Local or Compose warehouse port | `5432` in the container. The Compose service maps host port 5433. |
| `WAREHOUSE_USER` | Warehouse user | `.env.example` dev default. Set for your environment. |
| `WAREHOUSE_PASSWORD` | Warehouse password | `.env.example` dev default. Set for your environment. |
| `WAREHOUSE_DB` | Warehouse database | `.env.example` dev default. Set for your environment. |
| `AGRI_ETL_ROOT` | Root for `raw/`, `clean/`, and `logs/` | Repository root. Airflow uses `/opt/airflow/data`. |
| `AGRI_ETL_DELAY` | Seconds between HTTP requests | `1.5` |
| `AGRI_ETL_TIMEOUT` | Per-request socket and read timeout | `30` |
| `AGRI_ETL_MAX_RETRIES` | Attempts per URL | `3` |
| `AGRI_ETL_UA` | User-Agent string | Default pipeline bot identifier |
| `SLACK_WEBHOOK_URL` | Failure alert webhook | Empty disables alerts |
| `METRICS_STATSD_HOST` | Statsd listener host | `telegraf` in Compose. Empty disables metrics. |
| `METRICS_STATSD_PORT` | Statsd port | `8125` |
| `AIRFLOW_UID` | UID the Airflow containers run as; the init runs as root and chowns `raw/`, `clean/`, and `logs/` to it. The host user should match this UID so the CLI and Airflow share the directories. | `1000` |
| `POSTGRES_USER` | Airflow metadata database user | `.env.example` dev default |
| `POSTGRES_PASSWORD` | Airflow metadata database password | `.env.example` dev default |
| `POSTGRES_DB` | Airflow metadata database name | `.env.example` dev default |
| `GRAFANA_ADMIN_PASSWORD` | Grafana admin password | `.env.example` dev default |

The Compose file passes `DATABASE_URL` and `DATABASE_URL_UNPOOLED` to the Airflow services. The loader uses the direct DSN when present and falls back to the pooled DSN, then to `WAREHOUSE_*`.

## Data model

`public.agri_metrics` holds the latest complete snapshot. Its columns are:

| Column | Type | Notes |
| --- | --- | --- |
| `run_id` | text, not null | Run identifier |
| `chapter` | text, not null | Partition or chapter name |
| `metric_name` | text, not null | Metric or chart title |
| `value` | double precision, nullable | Numeric cast when the source parses |
| `value_text` | text, nullable | Exact source string when present |
| `unit` | text | Unit from the source |
| `time_period` | text | Period from the source |
| `county` | text | County when the source has one |
| `commodity` | text | Commodity when the source has one |
| `source_citation` | text | Source citation |
| `source_url` | text | Source URL |
| `scraped_at` | timestamptz | Fetch or parse time |
| `extra` | jsonb | Parser-specific details |
| `loaded_at` | timestamptz, not null, default now() | Load time |

`staging.agri_metrics` has the same data columns plus `run_id` and `loaded_at`, and an index on `run_id`. `public.raw_payloads` stores `run_id`, `source`, `payload` as jsonb, and `loaded_at`. The public table has indexes on `chapter`, `county`, and `commodity`.

The value split works like this:

| Source value | `value` | `value_text` |
| --- | --- | --- |
| `4.6` | 4.6 | `4.6` |
| `18%` | NULL | `18%` |
| `Economic Survey 2024` | NULL | `Economic Survey 2024` |

The current load has 18 rows with NULL `value`: 10 county percentages and 8 source titles. All 1,489 rows have `value_text`. This is the fix for the legacy `InvalidTextRepresentation` failure on `18%`.

The load sequence is:

1. Create missing schemas and tables with `CREATE IF NOT EXISTS`.
2. Insert each partition into `staging.agri_metrics` and its JSON into `public.raw_payloads` in one transaction.
3. After every partition succeeds, run `TRUNCATE public.agri_metrics` and `INSERT INTO public.agri_metrics SELECT * FROM staging.agri_metrics` in one transaction.

If the final swap fails, public keeps the previous complete snapshot. The staging rows remain for inspection. The schema creation is idempotent. The loader does not deduplicate by `run_id`; use a fresh run_id for a repeat load.

## Data quality

`dq.yml` drives the gates. The defaults require the columns `chapter`, `metric_name`, `value`, `unit`, `time_period`, `county`, `commodity`, `source_citation`, `source_url`, `scraped_at`, and `extra`. The not-null defaults are `chapter`, `metric_name`, and `scraped_at`.

| Partition | Minimum rows |
| --- | --- |
| agristatistics | 500 |
| priorities | 250 |
| crops | 80 |
| macro | 40 |
| trade | 40 |
| livestock | 40 |
| counties | 25 |
| employment | 30 |
| sources | 5 |

Each partition is checked for required columns on the first record, null values in the configured fields across all records, and the row floor. Missing or invalid JSON is a hard failure. An empty set of partitions is a failure. A missing `dq.yml` disables the gates and lets the run pass, so keep the file in place.

The relative row-drop rule is opt-in. It needs `last_run_row_counts` in the spec. The shipped `dq.yml` does not supply that key, and the pipeline does not write it. The 10 percent rule is therefore inert in the default configuration. The absolute floors are active. To enable the relative rule, add the previous partition counts to the spec before the run.

The current run passed 9 of 9 partitions with 0 failures.

## CLI and Makefile

The CLI entry point is `python3 -m agri_etl`. The default phase is `run`.

| Command | What it does |
| --- | --- |
| `python3 -m agri_etl run` or `make run` | Full pipeline: extract, normalize, DQ, load |
| `python3 -m agri_etl extract` or `make extract` | Fetch and parse pages, stories, and APIs |
| `python3 -m agri_etl extract_pages` | Fetch and parse chapter pages only |
| `python3 -m agri_etl extract_stories` | Fetch and parse stories only |
| `python3 -m agri_etl extract_apis` | Archive the Modelling payload and sweep the APIs |
| `python3 -m agri_etl normalize` | Rebuild normalized partitions |
| `python3 -m agri_etl dq` or `make dq` | Run DQ gates over `clean/` |
| `python3 -m agri_etl load` or `make load` | Load `clean/` into the warehouse |
| `make test` | Run the pytest suite |
| `make lint` | Run ruff over `agri_etl`, `tests`, and `dags` |
| `make docker-up` | Create `.env` if missing and start the Compose stack |
| `make docker-down` | Stop and remove the Compose stack |
| `make psql` | Open a psql prompt in the Airflow metadata database |
| `make warehouse-psql` | Open a psql prompt in the analytics warehouse |
| `make clean-cache` | Remove `raw/` for a full re-fetch |

The CLI exits 0 only when there are no failures. It writes the manifest even on failure. A phase exception is recorded, alerted to Slack when configured, and returned as a nonzero exit.

`validate.py` is a shim over the full pipeline. `legacy_validate.py.bak` contains the older five-check live-site spot-check. The current pipeline uses the DQ gates, not the old spot-check.

## Manifest and event log

Each run writes:

- `logs/events_<run_id>.jsonl`: one JSON object per event. This is the complete cross-task record.
- `logs/run_<run_id>.log`: the human-readable log.
- `logs/manifest_<run_id>.json`: the run manifest with the original scraper schema plus run metadata.

The manifest includes the run id, base URL, start and finish times, user agent, request delay, robots note, license, pages scraped, failed pages, row counts per output file, stats, and failures. A trimmed example from the 2026-12-13 run:

```json
{
  "run_id": "20261213T201944Z",
  "pages_failed": [],
  "rows_per_output_file": {
    "normalized__agristatistics.json": 768,
    "normalized__counties.json": 30,
    "normalized__crops.json": 133,
    "normalized__employment.json": 37,
    "normalized__livestock.json": 53,
    "normalized__macro.json": 61,
    "normalized__priorities.json": 343,
    "normalized__sources.json": 8,
    "normalized__trade.json": 56
  },
  "stats": {
    "rows_total": 1489,
    "cache_hits": 68,
    "charts": 35,
    "chart_points": 340
  },
  "failures": []
}
```

The example is the CLI manifest. The verified Airflow run id is `manual__2026-12-13T21:07:51+00:00`; its `warehouse_load` manifest uses `stats.warehouse_rows__<partition>` and `duration__warehouse_load` instead of `rows_total`/`cache_hits`. Confirm the current value in `logs/` before quoting it in a report. In Airflow, separate tasks share a run_id but not a `RunContext`, so the last task's manifest can overwrite an earlier one. Use `events_<run_id>.jsonl` when you need the complete sequence.

## Neon and deployment

The Neon project is `agri_etl` on branch `production`. The project uses Postgres 18 in AWS US East 2. The repository links the project through `neon.ts` and the gitignored `.neon` file. `neon deploy` applies the policy and pulls `DATABASE_URL`, `DATABASE_URL_UNPOOLED`, and `NEON_BRANCH` into `.env`.

The last deploy reported: "No changes - branch production already matches the policy. Utilized services: Postgres." The loader uses `DATABASE_URL_UNPOOLED` first, then `DATABASE_URL`, then `WAREHOUSE_*`.

Do not commit a DSN or password. `.env` is gitignored. `.env.example` contains the variable names and local development defaults. The Airflow compose file passes the DSN variables to the Airflow services. The loader creates the schema and swaps public in the same database.

If Neon has scaled to zero, the first connection may wake the compute. The current run connected without a manual start. If a connection fails, check that the compute is running and that the host and port in the DSN are correct.

## Operations

### Run the full pipeline

With a Neon DSN in `.env`:

```bash
make run
```

The command runs all six phases and exits 0 only when there are no failures. Verify the load:

```bash
psql "$DATABASE_URL_UNPOOLED" -c "SELECT chapter, count(*) FROM public.agri_metrics GROUP BY 1 ORDER BY 2 DESC;"
```

The `make warehouse-psql` target opens the local Compose warehouse instead. The local warehouse maps host port 5433 to container port 5432.

### Run a single phase

```bash
make dq
make load
```

Use `make dq` to check the current `clean/` files without loading. Use `make load` to load them. A full `make run` is the safest path after a code or config change.

### Airflow

Start the stack with `make docker-up`. A fresh metadata database creates the DAG paused. Run `docker compose exec airflow-scheduler airflow dags unpause agri_atlas`, or toggle it in the UI, before triggering. Open the Airflow UI at http://localhost:8080. Trigger the `agri_atlas` DAG or wait for the 06:00 UTC schedule. The DAG uses `max_active_runs=1` so overlapping loads do not run.

The Airflow containers run as `${AIRFLOW_UID}:0` (default 1000 in `.env`), and the init runs as root and chowns the writable data directories (`raw`, `clean`, `logs`) to that UID; `dq.yml` stays read-only. The webserver, scheduler, and host CLI can therefore write the same mounts, so a fresh `make docker-up` needs no manual ownership change. If an older stack created the directories as UID 50000, run `make docker-down && make docker-up`, or run `make perms` to fix ownership without stopping the stack.

Verified on 2026-12-13: a manual run `manual__2026-12-13T21:07:51+00:00` completed with all six tasks success. The manifest records 1,489 rows across 9 partitions, no page failures, and no run failures. The warehouse load took 24.6 seconds. Re-verified on 2026-12-14 after the UID/ownership fix: `make run` exits 0 with 1,489 rows and 9 DQ passes, the DAG run `manual__2026-12-14T11:03:30+00:00` succeeds, and 28 tests pass.

### Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| `psycopg2.OperationalError` or connection refused | Neon compute stopped, wrong host, or local container not running | Check the Neon compute and DSN host. For the local warehouse, start the `warehouse` service and use port 5433 from the host. |
| `InvalidTextRepresentation` for `double precision` | An old loader without `value_text` | Upgrade the code. The current loader splits numeric and text values. |
| DQ fails on a partition | Row floor, missing column, null value, or a relative-drop failure | Read the DQ event details. Check `dq.yml`. The relative rule is inactive without `last_run_row_counts`. |
| DQ passes but data is stale | A previous `clean/` intermediate survived a failed extract | Check `pages_failed` and `failures` in the manifest. For a strict refresh, remove the contents of `clean/`, then run extract, normalize, DQ, and load. |
| Missing `dq.yml` | Gates disabled and the run can pass | Restore `dq.yml`. The loader and CLI do not treat a missing config as a hard error. |
| Manifest looks incomplete | Airflow tasks overwrite the manifest | Use `logs/events_<run_id>.jsonl` for the complete record. |
| Airflow DAG not visible | DAG not in the image or DAG folder, or the scheduler has not parsed it | Check the image and `$AIRFLOW_HOME/dags`. Run `airflow dags list` in the scheduler or Airflow UI. |
| `npm run build` fails | This repository has no Node or Next build | Use the Python checks: `make test`, `make lint`, and `compileall`. The `package.json` exists for Neon tooling only. |
| `make docker-up` fails | Docker daemon not running | Start Docker, then run the target again. |
| `ModuleNotFoundError` or missing dependencies | Virtualenv missing or not installed | Run `make setup`, then `make run`. `make run` uses `.venv/bin/python` when present. |
| Permission denied writing `raw/`, `clean/`, or `logs/` | An older Airflow stack created them as UID 50000 | Run `make perms`, or `make docker-down && make docker-up` to recreate the stack with the current UID. |

## Extending

- Add a chapter page by adding its slug to `CHAPTERS` in `agri_etl/config.py`.
- Add a story by adding its slug to `STORIES`.
- Add an API endpoint by extending `scrape_apis()` in `agri_etl/extract.py` and the flattener in `agri_etl/normalize.py`.
- Add a DQ rule by editing `dq.yml`.
- Change pacing or the user agent with `AGRI_ETL_DELAY`, `AGRI_ETL_UA`, and the related settings.
- Point the loader at another Postgres with `WAREHOUSE_*`, or with a Neon DSN.
- Keep the public names and signatures stable. The refactor preserved `build_normalized`, `run_quality_gates`, `fetch`, `parse_annex_tables`, `parse_rank_tables`, `scrape_apis`, `extract_pages`, `extract_stories`, `extract_apis`, `main`, and `_run_phase`.

## Politeness and compliance

The Atlas host returns 404 for `robots.txt`, so no rules are published. The pipeline imposes a 1.5-second delay anyway. It identifies itself as a data-pipeline client and does not spoof a browser. The raw cache prevents a second fetch while a snapshot exists. Failures are recorded per item and reported in the manifest, metrics, and Slack when configured. One bad item does not stop its phase, but the CLI exits nonzero when any failure is recorded.

The Atlas content is CC BY 4.0. Credit "Kenya Agri Atlas" and link back if outputs are republished. The underlying source data from KNBS, MoALD, FAOSTAT, the World Bank, and commodity boards keeps its publishers' licenses. The current run had 68 cache hits and 0 fetch failures.

## Cost

Neon billing depends on compute hours, storage, and data transfer. The dataset is about 1,489 rows and the pipeline runs as a batch job, so the data volume is small. Check the Neon console for current usage and compute state. The local Compose stack adds no cloud cost, but it uses local disk and CPU.

## Development

Install the dev extras, then run the checks:

```bash
python3 -m pip install -e ".[dev]"
make test
make lint
python3 -m compileall -q agri_etl dags tests
```

The GitHub Actions workflow runs ruff and pytest on push and pull requests. It does not run the live pipeline because that needs environment and secret values. Keep commits scoped and passing. Do not commit `.env`, `.venv/`, `raw/`, `clean/`, `logs/`, or `node_modules/`.

## Issue tracker

Use GitHub Issues at https://github.com/MghongoDev/agri-etl for bugs, questions, and documentation gaps. The repository is private.

## License

The code is MIT, as declared in `pyproject.toml`. The Atlas content is CC BY 4.0. The underlying source data keeps its publishers' licenses.

## Glossary

| Term | Meaning |
| --- | --- |
| Atlas | The Kenya Agri Atlas source site. |
| Raw cache | The `raw/` store of fetched page, story, and API snapshots. |
| Clean intermediate | A parser output in `clean/` that normalize reads. |
| Normalized partition | One `normalized__<chapter>.json` file plus its CSV twin. |
| Chapter | A source page or story group in the extraction inventory. |
| Metric name | The metric or chart title for a normalized record. |
| Value | The numeric cast when the source value parses. |
| Value text | The exact source string, including percentages and titles. |
| Staging | The per-run landing table before the public swap. |
| Public | The served latest complete snapshot. |
| Swap | The atomic truncate and copy from staging to public. |
| Run id | A UTC timestamp that identifies one pipeline run. |
| Event log | The JSONL stream of structured run events. |
| Manifest | The run summary with counts, stats, and failures. |
| DQ gate | A data-quality check from `dq.yml`. |
| Partition | One chapter or source group in the normalized output. |
| KAMIS | The Kenya Agricultural Market Information System API used for prices. |
| Agristatistics | The national agriculture statistics partition. |
| Direct DSN | A Neon connection without PgBouncer pooling. |
| Pooled DSN | A Neon connection through PgBouncer. |
| Last-run counts | The previous partition counts used by the optional relative DQ rule. |
| Shim | A small compatibility command that calls the current pipeline. |