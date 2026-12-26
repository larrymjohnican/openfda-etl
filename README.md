# openFDA → SQL Server Data Pipeline

[![CI](https://github.com/larrymjohnican/openfda-etl/actions/workflows/ci.yml/badge.svg)](https://github.com/larrymjohnican/openfda-etl/actions/workflows/ci.yml)

An incremental ETL pipeline that ingests FDA adverse drug event reports from the public [openFDA API](https://open.fda.gov/apis/), validates and flattens deeply nested JSON, and loads it into a normalized SQL Server schema, running end to end in Docker.

Built to be **idempotent**: the pipeline can be re-run any number of times without duplicating data, resuming automatically from the last date it successfully loaded.

The same data also runs through a second pipeline on Databricks, into bronze, silver and gold Delta tables, and the two are reconciled by date. See [Databricks lakehouse](#databricks-lakehouse).

---

## Architecture

```
openFDA API                  Python pipeline                    SQL Server 2022
(drug/event.json)   ──────>  ingest → validate → load   ──────>  (Docker container)
                             · pagination                         · Adverse_Events
                             · retry + backoff                    · Event_Drugs
                             · data quality checks                · Event_Reactions
                             · nested JSON flattening

                    all orchestrated by docker-compose
```

### Data flow

1. **Ingest** (`pipeline/ingest.py`): pulls reports from openFDA one day at a time, paginating within each day past the API's 1,000-record-per-call limit. Wrapped in retry logic with exponential backoff.
2. **Validate** (`pipeline/validate.py`): drops records with missing IDs, duplicate IDs, or malformed dates, logging each rejection with its specific reason. Also flattens the nested `patient.drug[]` and `patient.reaction[]` arrays into row-shaped records.
3. **Load** (`pipeline/load.py`): writes each report and its children to SQL Server in a single transaction, deleting any prior version of that report first.
4. **Orchestrate** (`pipeline/main.py`): the entry point. Reads the high-water mark from the database, computes the date range to fetch, and drives the three stages in order.

---

## Database schema

A parent–child model that preserves the one-to-many relationships in the source data. A single adverse event report can name multiple drugs and multiple reactions, so those become child tables rather than being flattened into a single wide row.

**`Adverse_Events`**: one row per FDA report
| Column | Type | Notes |
|---|---|---|
| `safetyreportid` | `VARCHAR(20)` | Primary key. Source-native identifier (string, not numeric) |
| `receivedate` | `DATE` | Incremental high-water-mark key |
| `serious` | `VARCHAR(10)` | FDA code |
| `seriousnessdeath` | `VARCHAR(10)` | FDA code |
| `seriousnesshospitalization` | `VARCHAR(10)` | FDA code |
| `primarysourcecountry` | `VARCHAR(10)` | |
| `patientonsetage` | `VARCHAR(10)` | Stored raw: source is not reliably numeric |
| `patientsex` | `VARCHAR(10)` | FDA code |

**`Event_Drugs`**: many rows per report
| Column | Type | Notes |
|---|---|---|
| `drug_id` | `INT IDENTITY` | Surrogate primary key |
| `safetyreportid` | `VARCHAR(20)` | Foreign key → `Adverse_Events` |
| `medicinalproduct` | `VARCHAR(255)` | Brand/product name |
| `activesubstancename` | `VARCHAR(255)` | Generic substance |
| `drugcharacterization` | `VARCHAR(10)` | 1 = suspect, 2 = concomitant, 3 = interacting |
| `drugindication` | `VARCHAR(255)` | What the drug was prescribed for |

**`Event_Reactions`**: many rows per report
| Column | Type | Notes |
|---|---|---|
| `reaction_id` | `INT IDENTITY` | Surrogate primary key |
| `safetyreportid` | `VARCHAR(20)` | Foreign key → `Adverse_Events` |
| `reactionmeddrapt` | `VARCHAR(255)` | MedDRA preferred term (the reaction itself) |
| `reactionoutcome` | `VARCHAR(10)` | FDA outcome code |

Both child tables are indexed on `safetyreportid` to keep the incremental delete step fast.

FDA numeric codes are stored **raw**, exactly as the API returns them, rather than being decoded during ingestion. Storing source data faithfully and decoding downstream keeps the load layer simple and avoids baking assumptions into the warehouse.

---

## Key design decisions

### Parent–child modeling over a flat table

The source JSON nests arrays of drugs and reactions inside each report. The simpler approach would have been to keep only the first drug and first reaction, producing one wide flat row per report, but that discards real information. One report describing an interaction between four medications is meaningfully different from one naming a single drug.

The parent–child model preserves all of it, at the cost of a more involved load step (insert ordering, foreign keys, and a harder incremental strategy). It also recovers analytically useful fields like `drugcharacterization`, which only becomes meaningful once every drug on a report is stored.

### Idempotent loads via delete-and-reinsert

Because `receivedate` has only day-level precision, any incremental run overlapping a previously loaded day will re-encounter reports already in the database. With three linked tables, "skip the duplicate" isn't sufficient: the child rows would need reconciling too.

Instead, each report is loaded by deleting its existing rows (children first, then parent, respecting the foreign key) and inserting the fresh version, **all inside one transaction**. This handles both cases with the same code path: a report never seen before deletes nothing and inserts cleanly, and a re-seen report is replaced atomically. A failure mid-load rolls the whole thing back rather than leaving a half-updated report.

### High-water-mark resumption

On startup the pipeline queries `MAX(receivedate)` from `Adverse_Events` and begins fetching from that same day, not the day after. If a previous run died partway through loading a day, that day is only half loaded; starting from the day after would skip the rest of it forever. Re-fetching the watermark day is safe because loads are idempotent (below), so it costs a few extra API calls and closes the gap. On an empty database it falls back to a configured start date. No manual bookkeeping, no state file: the warehouse itself is the source of truth for what's been loaded.

Each day is fetched, validated and loaded before the next one is fetched, so a crash loses at most the day in flight.

### Retry classification

Not every failure is worth retrying. The pipeline distinguishes:
- **Transient**: connection errors, timeouts, and 5xx server responses → retried with exponential backoff (up to 4 attempts, 2s → 30s)
- **Permanent**: 4xx client errors → fail immediately, since retrying a bad request or exhausted quota only wastes time and API budget

A separate case: openFDA returns **HTTP 404** for a date window with no matching records rather than an empty result set. The pipeline translates that into a legitimate zero-result response instead of treating it as an error.

---

## Running it

### Prerequisites
- Docker Desktop
- A free [openFDA API key](https://open.fda.gov/apis/authentication/) (optional but strongly recommended, raises the rate limit from 1,000 to 120,000 requests/day)

### Setup

Create a `.env` file in the project root:

```
DB_HOST=localhost
DB_PASSWORD=YourStrongPassword123!
OPENFDA_API_KEY=your_key_here
FETCH_START_DATE=2026-03-10
```

`FETCH_START_DATE` is optional: it's only used as the backfill starting point when `Adverse_Events` is empty (defaults to `2026-03-10` if unset). Once the table has data, the pipeline ignores this and resumes from its own high-water mark instead.

### Run the full stack

```bash
docker compose up --build
```

This brings up SQL Server, waits for it to actually accept connections (via healthcheck), creates the database and schema, then runs the pipeline. The whole stack builds from nothing and is safe to re-run.

### Run locally against a containerized database

```bash
# start just SQL Server
docker compose up sqlserver db-init -d

# run the pipeline on the host
python -m venv .venv
.venv\Scripts\activate        # Windows
pip install -r requirements.txt
python -m pipeline.main
```

Individual modules can be run standalone for testing:
```bash
python -m pipeline.ingest     # fetch only
python -m pipeline.validate   # fetch + validate + sample extraction
python -m pipeline.load       # database connection smoke test
```

### Tests and lint

```bash
pip install -r requirements-dev.txt
ruff check .
python -m pytest
```

The tests need no database or API key. CI runs both on every push and pull request.

---

## Orchestration with Airflow

The same pipeline, scheduled by Apache Airflow 3.3 running in Docker. Everything lives in `airflow/`, a separate stack from the top-level compose file. It has its own SQL Server warehouse.

```
openfda_daily, one run per day of data

  ingest ──────────────> validate ─────────────> load
  API -> raw/<date>      raw -> clean/<date>      clean -> SQL Server, one transaction
           .json.gz              .json.gz
```

### Run it

```bash
cd airflow
cp .env.example .env      # fill in: id -u, generated secrets, passwords (comments in the file)
docker compose up -d --build
```

The UI is at `http://<host>:8081`. Log in as `AIRFLOW_ADMIN_USER` with `AIRFLOW_ADMIN_PASSWORD` from `airflow/.env`. Run CLI commands through the scheduler container:

```bash
AF="docker compose exec airflow-scheduler airflow"
$AF dags unpause openfda_daily       # nothing runs while a DAG is paused, backfills included

# Backfill: one run per date, both ends inclusive, one at a time
$AF backfill create --dag-id openfda_daily --from-date 2026-09-24 --to-date 2026-09-28 --max-active-runs 1

# Rerun a failed date's load, reusing its staged file (no API call)
$AF tasks clear openfda_daily -t load --only-failed -s 2026-09-01 -e 2026-10-01 -y
```

### What each part demonstrates

**DAG.** A DAG (directed acyclic graph) is a set of tasks plus the order they run in: `ingest >> validate >> load`. "Acyclic" means the arrows never loop back. The file `airflow/dags/openfda_daily.py` only *describes* the work. The scheduler decides when to run it and runs each task, and the UI shows every run's state.

**Data interval.** Each run is responsible for exactly one slice of time. Here a slice is one UTC day, `[D 00:00, D+1 00:00)`, and the run loads the reports openFDA *received* on day D. A scheduled run starts only once its day is over: the run for 2026-11-22 fires at 2026-11-23 00:00. That is why its run ID reads `scheduled__2026-11-23...` even though it processed 11-22. Run IDs are named for when the run fires. The schedule is `CronDataIntervalTimetable("@daily")` on purpose: in Airflow 3 a bare `"@daily"` gives a zero-length interval at the moment the run fires, so the midnight run fetched the day that had only just started. That happened on the first try here.

**Backfill.** Loading past dates means creating one run per date, each with its own data interval. Because a run only ever touches its own date, a backfill is the same code as a normal daily run, just repeated over history. `catchup=False` stops Airflow from creating a run for every day since `start_date` the moment the DAG is unpaused, so history is loaded only when you ask for it. Pass `--max-active-runs 1`: backfills ignore the DAG's own `max_active_runs`.

**Retries, at two levels.** Inside `ingest`, each HTTP call retries timeouts and 5xx errors with exponential backoff (tenacity). Those are blips measured in seconds. Airflow retries the whole *task* (`retries=2`, waits of about 1 and then 2 minutes) for failures that outlast that, such as the database being down. If all attempts fail, the task and the run are marked failed and wait for a person.

**Reruns without duplicates.** `load` deletes and reinserts every report for the date inside **one transaction**, so a date lands whole or not at all. That makes any rerun safe. Rerunning a successful date replaces its rows, and a load that dies midway leaves nothing behind to clean up.

**Staging between tasks.** Tasks pass files, not data. A day is up to ~7,000 reports, far too big for XCom (Airflow's task-to-task messages, stored in its metadata database), so only the file path travels through XCom. This is also what makes rerunning just `load` cheap: the validated file is still on disk. Files are written to a temp name and renamed, so a crash never leaves a half-written file for the next task. The DAG holds one date in memory at a time, never a list of every day.

### What was shown (2026-11-23, on the Beelink)

| Demo | Result |
|---|---|
| Backfill 2026-09-24 → 09-28 | 5 runs, rows per date match the API exactly: 4,627 / 4,534 / 1,041 / 1,150 / 4,872 |
| Same backfill again over loaded dates | Counts unchanged, 0 duplicate IDs |
| 2026-09-29: SQL Server stopped mid-load (1,552 rows written, uncommitted) | `load` failed, retried twice (about 1¾ and 2¾ minutes later), then marked failed. After restart, 09-29 had **0 rows**: the transaction rolled back |
| Cleared only the failed `load`, SQL Server back up | Attempt 4 loaded 4,615 rows from the staged file (= API total), `ingest` not re-run, 0 duplicates, 0 orphan child rows |

---

## Databricks lakehouse

The same FDA data also runs through a second pipeline: Databricks, into bronze, silver and gold Delta tables in Unity Catalog on Databricks Free Edition. One scheduled Lakeflow job runs it daily, a bundle in git defines it, GitHub Actions deploys it, and a script on the Airflow machine reconciles its silver tables with SQL Server by date.

### How it fits together

```mermaid
flowchart LR
    api["openFDA API"]
    bulk["openFDA bulk files"]
    subgraph dbx ["Databricks: one Lakeflow job"]
        landing["landing volume (gzip JSON Lines)"] --> bronze --> silver --> gold --> dash["AI/BI dashboard"]
    end
    api --> landing
    bulk --> landing
    api --> airflow["Airflow DAG"] --> sqlserver["SQL Server"]
    silver -. "reconciliation per date" .- sqlserver
```

- **Landing.** Raw reports are written as gzip JSON Lines, one file per received date (API) or per bulk part, into a Unity Catalog volume (`lakehouse/landing.py`, `lakehouse/bulk.py`).
- **Bronze.** Auto Loader reads the landing files into `drug_events`, the full report as it came, plus `_source_file` and `_ingested_at` (`lakehouse/bronze.py`).
- **Silver.** The same three tables as SQL Server (`adverse_events`, `event_drugs`, `event_reactions`), plus `rejected_reports` for records that fail the checks ported from `pipeline/validate.py` (`lakehouse/silver.py`, `lakehouse/silver_write.py`).
- **Gold.** Three small tables for drug-safety questions: `drug_reaction_counts`, `serious_outcomes_by_drug`, `weekly_trends` (`lakehouse/gold.py`, `lakehouse/gold_write.py`).
- **Jobs.** `openfda_daily` runs `setup`, `land_api`, `bronze`, `silver`, `gold`, `quality` at 07:00 New York time, each task retried twice a minute apart. `openfda_backfill` swaps `land_api` for `land_bulk` and has no schedule (`resources/`).

### Run it

One-time setup, with the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) (v1.33.0 used here):

```bash
databricks auth login --host <your-workspace-url> --profile openfda
databricks secrets create-scope openfda --profile openfda
databricks secrets put-secret openfda api_key --profile openfda     # prompts for your openFDA key
pip install -r requirements-dev.txt                                 # the Spark tests also need Java 21
```

Deploy the bundle. Without `-t`, the bundle goes to the `dev` target, which prefixes the schema names with `dev_`. `-t prod` prefixes them with `openfda_`, so a prod table is, for example, `workspace.openfda_silver.adverse_events`. After the first deploy, CI deploys prod on every merge to master.

```bash
databricks bundle deploy -t prod --profile openfda
```

Backfill a bulk quarter. Land one small part first, so Auto Loader infers the schema from one file, then the rest (parts already landed are skipped). Never run it at the same time as the daily job: they share the bronze checkpoint and silver's progress, so pause the daily schedule while a backfill runs.

```bash
databricks bundle run openfda_backfill -t prod --profile openfda --params quarter=2026q3,parts=18
databricks bundle run openfda_backfill -t prod --profile openfda --params quarter=2026q3
```

The daily job. With no parameters it fetches from the day after the last landed day up to yesterday (at most `max_days_per_run` days with data per run). Pass dates to fetch, or refetch, a range. A rerun replaces what it refetches, so with unchanged source data the counts stay the same (the bronze rerun check re-lands an identical file). openFDA can revise a report, and a refetched revised report replaces the old one in silver, including its drug and reaction rows, so those counts can change.

```bash
databricks bundle run openfda_daily -t prod --profile openfda
databricks bundle run openfda_daily -t prod --profile openfda --params start_date=2026-09-24,end_date=2026-09-29
```

Reconcile with SQL Server. It only reads. Run it on the machine that runs the Airflow stack, with Microsoft ODBC Driver 18 for SQL Server installed on that machine (the Python packages alone are not enough: `pyodbc` loads the driver). The SQL Server port is not published, so the script finds the container's address with `docker inspect` and reads the password from `airflow/.env` without printing it. It exits 0 when every shared date matches, 1 when any differ, 2 on an error.

```bash
python -m lakehouse.reconcile --markdown --env-file airflow/.env
```

### Design decisions

**Per-file replace in bronze.** Each landed file has a fixed name (one per date, one per bulk part). Auto Loader runs with `cloudFiles.allowOverwrites`, so a re-landed file is read again, and each micro-batch replaces exactly its own file's rows in one atomic Delta write (`replaceWhere` on `_source_file`). It is the Delta version of the SQL Server load's one transaction per date. Append-only bronze would add rows on every rerun, and Auto Loader's default of never re-reading a seen file name would make a rerun silently do nothing. Tests: `tests/test_bronze.py`. `scripts/check_bronze_rerun.sh` re-lands a date and checks that its count is unchanged and its rows carry a newer `_ingested_at`, because equal counts alone could come from a file that was skipped.

**MERGE in silver, latest landed copy wins.** A report can arrive more than once: in a bulk file, again from the API, or from a re-landed date. Silver MERGEs on `safetyreportid` and the copy with the newest `_ingested_at` wins. That matches the SQL Server load, where the newest load replaces the old one. A report's drug and reaction rows are replaced as a whole, keyed by position in the list, and the progress marker moves last, so a failed run just repeats its batch. Tests: `tests/test_silver.py` (`test_same_id_in_two_files_is_an_update` and the tie-break tests).

**The gold coverage window.** Gold counts only reports with a `receivedate` from `coverage_start` to `coverage_end` (`2026-07-01` to `2026-09-30`, bundle variables). The bulk file for 2026 Q3 also holds updates to reports first received before July. Those stay in bronze and silver, but follow-up reports would skew the serious share, so gold leaves them out. The upper bound also keeps out bad future dates. The weekly table is built from the calendar of the window, so a week with no reports shows as 0, and weeks that are cut off by the window or by a quarter boundary are labeled partial. That is why `coverage_end` must never run past the last landed date. `serious_outcomes_by_drug` lists only drugs with at least `min_reports` reports (default 100), so a drug seen twice can't show a 100% rate. Test: `tests/test_gold.py`.

**Data quality checks that fail the job.** The last task, `quality` (`lakehouse/quality.py`), checks gold against silver: no null keys or negative counts, every rate between 0 and 1, every drug and reaction pair traceable to a suspect drug on a silver report in the window, one weekly row per calendar bucket, and weekly totals equal to silver's count for the window. If any check fails, the task raises, the job fails and the failure email goes out. Test: `tests/test_quality.py`.

**One bundle, deployed by CI.** `databricks.yml` and `resources/` define both jobs and the dashboard, with a `dev` and a `prod` target. The bundle names no profile and no host, so it works locally (`--profile openfda`) and in CI. Pull requests run `databricks bundle validate --strict -t prod`. A push to master runs the tests, then `databricks bundle deploy -t prod`, and deploys queue instead of cancelling each other (`.github/workflows/ci.yml`, `tests/test_ci_workflow.py`). Table names come from one module, `lakehouse/config.py`, so no other file hardcodes a catalog or schema.

### Free Edition notes

Details and the commands behind each answer are in [`docs/databricks-free-edition.md`](docs/databricks-free-edition.md). The short version:

- Everything runs on serverless compute: Spark 4.2 on Python 3.12, one Spark minor version behind the PySpark 4.3.0 the local tests use.
- `CREATE CATALOG` is refused, so prod uses the existing `workspace` catalog with the schema prefix `openfda_`.
- Bundle deploys, secret scopes, personal access tokens and job failure emails all work. The failure email was proven on a prod run that was given bad dates on purpose.
- The bulk download host can answer HTTP 429. `fetch_zip` retries it (waiting the `Retry-After` time, up to 4 attempts), and a backfill that is still limited fails and is rerun, which skips the parts already landed.
- Free Edition has a daily compute quota, so heavy runs go one at a time.

### Reconciliation result

Run on 2026-12-26 with `python -m lakehouse.reconcile --markdown --env-file airflow/.env`. It exited 0: on the six dates both pipelines loaded, SQL Server (Airflow) and the Databricks silver tables hold the same number of reports, drug rows and reaction rows.

| date | reports (SQL Server) | reports (Databricks) | drugs (SQL Server) | drugs (Databricks) | reactions (SQL Server) | reactions (Databricks) | match |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-09-24 | 4627 | 4627 | 15837 | 15837 | 11860 | 11860 | yes |
| 2026-09-25 | 4534 | 4534 | 15967 | 15967 | 12255 | 12255 | yes |
| 2026-09-26 | 1041 | 1041 | 3156 | 3156 | 2440 | 2440 | yes |
| 2026-09-27 | 1150 | 1150 | 2623 | 2623 | 2589 | 2589 | yes |
| 2026-09-28 | 4872 | 4872 | 15389 | 15389 | 12794 | 12794 | yes |
| 2026-09-29 | 4615 | 4615 | 17623 | 17623 | 12649 | 12649 | yes |

Only shared dates are compared. A date that one side has and the other doesn't is listed, not counted as a difference (`tests/test_reconcile.py`). Silver also holds the rest of the quarter, which SQL Server doesn't.

### Dashboard

The AI/BI dashboard (`src/dashboards/openfda.lvdash.json`) reads the gold tables and has four pages: top suspect drugs, reactions by drug, the weekly trend, and serious outcomes by drug. This is the weekly trend page. Blue bars are full weeks and orange bars are partial weeks, which are not comparable with full ones.

![The Weekly trend page of the AI/BI dashboard: reports per week and the share of reports that are serious, for each week of 2026 Q3](docs/images/dashboard.png)

### Limits

- **One quarter.** Gold covers 2026 Q3 only (2026-07-01 to 2026-09-30): 352,731 reports. Silver holds 421,396, because the bulk file includes updates to older reports. No trend across quarters can be read from this data.
- **Co-occurrence, not causation.** The tables count reports that name a drug as suspect and list a reaction. A report is something a person filed, not a confirmed effect, so a serious rate says nothing about how likely a drug is to cause harm.
- **Drug names are matched by text, not by meaning.** Gold uses the active substance name and falls back to the product name only when the substance is missing, then trims and upper-cases it. When a report lists the substance, its brand name is ignored, so different brands of one substance count together. Any difference in the names that is left after trimming and upper-casing (a misspelling, say) splits one drug across rows.
- **The reconciliation covers six days.** Those are the dates Airflow loaded into SQL Server.
- **openFDA is indexed through 2026-09-30,** so daily runs find nothing new until its next quarterly refresh.
- **Free Edition quotas.** A daily compute quota, one small SQL warehouse and serverless only. The daily job and a backfill never run together, and a full backfill is run by hand.

---

## Project structure

```
.
├── pipeline/
│   ├── ingest.py           # API calls, pagination, retry logic
│   ├── validate.py         # data quality checks, nested JSON flattening
│   ├── load.py             # database connection, transactional loads
│   ├── stages.py           # one-date ingest/validate/load stages, staged to files (used by Airflow)
│   └── main.py             # orchestration entry point (no Airflow)
├── airflow/
│   ├── dags/openfda_daily.py   # the DAG
│   ├── docker-compose.yml      # Airflow 3.3 + Postgres + SQL Server warehouse
│   ├── Dockerfile              # Airflow image + SQL Server ODBC driver
│   └── .env.example            # copy to .env (gitignored)
├── lakehouse/              # the Databricks path
│   ├── landing.py, bulk.py, openfda_api.py   # raw files into the landing volume
│   ├── bronze.py           # Auto Loader, per-file replace
│   ├── silver.py           # validation and flattening (pure DataFrame functions)
│   ├── silver_write.py     # MERGE and table writes
│   ├── gold.py             # gold transforms
│   ├── gold_write.py       # gold rebuild
│   ├── quality.py          # data quality checks that fail the job
│   ├── reconcile.py        # SQL Server vs Databricks silver, per date
│   ├── config.py           # the only place table names are built
│   ├── jobs/               # one thin entry script per job task
│   ├── sql/                # DDL for schemas, volumes and tables
│   └── seeds/fda_codes.csv # FDA code -> label
├── databricks.yml          # the bundle: variables, dev and prod targets
├── resources/              # the two jobs and the dashboard
├── src/dashboards/openfda.lvdash.json   # AI/BI dashboard
├── scripts/                # live checks against Databricks
├── docs/
│   ├── databricks-free-edition.md       # what Free Edition allows, with the evidence
│   └── images/dashboard.png
├── .github/workflows/ci.yml             # lint and test, bundle validate, deploy on merge
├── tests/                  # pytest, no database or API needed
├── sql/
│   └── schema.sql          # idempotent DDL, creates database, tables, indexes
├── Dockerfile              # pipeline image (Python 3.12 + msodbcsql18)
├── docker-compose.yml      # sqlserver → db-init → pipeline
├── requirements.txt
└── .env                    # credentials (gitignored)
```

---

## Tech stack

**Python 3.12** · requests · SQLAlchemy · pyodbc · tenacity · python-dotenv · pandas
**SQL Server 2022** (Docker) · **Docker Compose** · ODBC Driver 18
**Apache Airflow 3.3** · **Databricks** (Free Edition, serverless) · Delta Lake · Unity Catalog · Auto Loader · PySpark · Lakeflow Jobs · Declarative Automation Bundles · AI/BI dashboards · GitHub Actions

---

## Notes on the data

**The loaded dataset currently covers March 11–24, 2026** (14 contiguous days, ~44,000 reports, ~153,000 drug rows, ~116,000 reaction rows).

openFDA's FAERS adverse-event data does not appear to be indexed continuously. Testing across a wide date range found a hard cutoff: dense, real daily volume through the end of Q1 2026 (March 31), then a flat wall of zero-result days for every date tested afterward, not a gradually shrinking gap, which is what a rolling indexing lag would look like. That pattern is consistent with a **quarterly publish cycle** rather than a fixed lag, though this project hasn't confirmed that against FDA's own documentation. Practically: expect recently-elapsed quarters to return nothing until openFDA's next data refresh, and pick backfill/demo date ranges from a quarter you've confirmed has data rather than assuming "N weeks ago" is safe.

As of November 2026, openFDA is indexed through 2026-09-30 (end of Q3), which fits the quarterly cycle. It also means scheduled daily runs load 0 reports until the next refresh. Backfills are how real data gets loaded.

Daily volume within an indexed period runs roughly 500–6,000 reports, with visible dips on weekends.

The 404-vs-empty-result handling in `fetch_reports` (see Design Decisions above) is what lets the pipeline walk through a long stretch of unindexed days without erroring. See [TROUBLESHOOTING.md](TROUBLESHOOTING.md) for how that was diagnosed.

---

## Possible extensions

- **Batch inserts**: the current load is row-by-row transactional, which is correct but slow at volume (~70k reports takes tens of minutes). Batching would trade some transaction granularity for throughput.
- **Code decoding**: a dimension table mapping FDA numeric codes (`patientsex`, `serious`, `reactionoutcome`) to human-readable labels.
- **Orchestration**: done with Airflow (see above). The high-water-mark pattern in `main.py` also maps onto Azure Data Factory watermarks.
- **Parquet staging**: landing raw responses to Parquet before loading, for replayability without re-hitting the API. The Databricks path already lands raw files (gzip JSON Lines) before bronze.
- **More quarters on Databricks**: gold covers one quarter. Another quarter means a bulk backfill and moving `coverage_start` and `coverage_end`, and costs compute on a quota-limited workspace.
