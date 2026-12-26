# What Databricks Free Edition allows (probe findings)

Measured on 2026-12-25 by the Task 1 probe (`lakehouse/jobs/probe.py`, run with
`scripts/live_check.sh run crew_t1_ openfda_probe`) and by the commands listed
under each finding. The design spec's section 3 lists five things the Databricks docs
do not state. Each one is answered here.

## The five open questions

| Question | Answer | How it was found |
|---|---|---|
| Can `CREATE CATALOG` run? | **No.** `databricks catalogs create openfda_probe` returned: "Metastore storage root URL does not exist. Default Storage is enabled in your account. You can use the UI to create a new catalog using Default Storage, or please provide a storage location for the catalog." Nothing was created, so nothing needed deleting. | CLI, once |
| Do bundle deploys work? | **Yes.** `databricks bundle deploy -t dev` creates the three jobs and uploads the code. | `scripts/live_check.sh deploy` |
| Do personal access tokens work? | **Yes.** The `openfda` profile works, and `databricks tokens list` returns its token. Whether a second token for GitHub Actions can be made is left to Task 9. | CLI |
| Do secret scopes work? | **Yes.** Secret `openfda`/`api_key` is readable inside a serverless job (only "present" is printed). | probe, finding `secret` |
| Do job failure emails work? | **Yes.** Prod run 942907632755979 of `openfda_daily`, on 2026-12-26, was given `start_date` 2026-09-27 and `end_date` 2026-09-26. `land_api` rejected the dates ("start_date 2026-09-27 is after end_date 2026-09-26") before any API call or write, and failed on its first attempt and both retries. The downstream tasks were `UPSTREAM_FAILED`, and the `on_failure` email reached the deployer's inbox; Larry confirmed it. The prod target sets `email_notifications.on_failure`, and offline tests check that only the two prod pipeline jobs have it. | prod run 942907632755979, `tests/test_bundle_config.py` |

## Catalog decision

`CREATE CATALOG` is refused from the CLI, so by spec 6.1 prod uses the existing catalog:
`PROD = Names("workspace", "openfda_")` in `lakehouse/config.py`, and the prod target in
`databricks.yml` uses catalog `workspace` and prefix `openfda_`.

The refusal message says a catalog can still be made in the web UI with Default Storage.
That would allow `Names("openfda", "")` later. It is not needed, so it was not tried.

## Probe findings (all passed)

| Finding | Result |
|---|---|
| Serverless versions | Spark 4.2.0, Python 3.12.3, environment version 4. Local tests use PySpark 4.3.0 on Python 3.14, so serverless is one Spark minor version behind. Keep to features both have. |
| `pipeline.ingest.fetch_reports` | Returns a report for `20260926` from serverless (total 1,041, matching SQL Server). `api.fda.gov` is reachable. |
| `download.open.fda.gov` | Part 18 of 2026 Q3 downloaded in under a second: 4,292,667 bytes, one zip entry `drug-event-0018-of-0036.json`. The spec 5C fallback is not needed. |
| Secret `openfda`/`api_key` | Present and readable with `dbutils.secrets.get`. |
| Auto Loader | `availableNow`, `foreachBatch`, `cloudFiles.allowOverwrites=true` and `replaceWhere` on `_source_file` loaded a 2-line file into `probe_events`. After the same file was rewritten and the stream rerun, the table still had 2 rows and a newer `_ingested_at`. `replaceWhere` also worked on the first write, when the table did not exist yet. |

Read-only check afterwards: `python -m lakehouse.dbsql --scalar "SELECT count(*) FROM workspace.crew_t1_bronze.probe_events"` printed `2`.

## Job environment

All three jobs pin the same four packages: `requests==2.32.3`, `tenacity==9.0.0`,
`python-dotenv==1.2.4`, `ijson==3.6.0`. These are the versions serverless environment
version 4 resolved when the dependencies were unpinned, and a probe run with them pinned
passed, and printed the same versions in its `dependencies` finding. A test checks that the
three job files list identical exact pins.

## The openFDA key and logs

`requests` puts the full URL, including `?api_key=...`, into its error text, and
`pipeline.ingest` logs that text on every retry. `pipeline/` may not be edited, so
`lakehouse/jobs/common.py` hides the key instead: `use_api_key` sets the environment
variable and puts a `RedactingFilter` on every root log handler, and `run_entry` prints any
job error through `redact`. A test makes the request fail with a sentinel key (403 and a
retried 503) and checks that stdout, stderr and the logs never show it.

## Timings

| Step | Time |
|---|---|
| `scripts/live_check.sh deploy` (first deploy or a redeploy) | about 5 s |
| `scripts/live_check.sh run crew_t1_ openfda_probe` (2 tasks) | 82 s wall: `setup` 25 s, `probe` 47 s, the rest is queueing |
| `scripts/live_check.sh reset` | under 1 s |
| `dbsql` query on the warehouse (warehouse stopped) | about 8 s |

Even the cheapest task took 25 s wall (`setup` runs five DDL statements), so every task
carries a fixed cost of roughly 20 s. A 6-task job therefore needs about 2 to 3 minutes
before any real work. A daily run over the two sample dates should still fit crew's 600 s
limit, but Task 2 and Task 6 should measure it. A bulk backfill of many parts will not fit
and must not be a crew check.

## Git folder

Git folder: `/Users/<login>/openfda-etl`, created with
`databricks repos create https://github.com/larrymjohnican/openfda-etl gitHub` (branch
`master`). Free Edition accepted it.

## Workspace facts

- SQL warehouse: `Serverless Starter Warehouse` (2X-Small). The bundle looks it up by that name.
- Two prefixes deploy side by side. Each prefix has its own root path,
  `/Workspace/Users/<login>/.bundle/openfda/dev/<prefix>`, and its own jobs
  (`crew_t1_openfda_probe` and `crew_t1b_openfda_probe` both exist). Development mode
  puts `[dev <login>]` in front of each job name.
- Sync uploads only `lakehouse/` and `pipeline/` (21 files). The bundle's sync rule is
  `exclude: ["/*", "!/lakehouse/", "!/pipeline/"]`. Using `exclude: ["*"]` with an
  `include` list uploaded nothing.
- `bundle run` works from a fresh export of the repo after an earlier, separate `deploy`,
  because the deploy state lives in the workspace.

## Bronze findings (Task 3)

Measured with `scripts/live_check.sh` under prefix `crew_t3_`.

1. **Nested objects arrive as JSON strings.** With `cloudFiles.inferColumnTypes=false`,
   Auto Loader reads every nested object (`patient`, `sender`, `receiver`, `primarysource`,
   `reportduplicate`) as one string column, not a struct. A dotted schema hint such as
   `patient.patientsex STRING` then fails with `DELTA_ADD_COLUMN_PARENT_NOT_STRUCT`. Bronze
   pins `patient` as a full struct instead (`SCHEMA_HINTS` in `lakehouse/bronze.py`), so
   silver gets `patient.drug` and `patient.reaction` as arrays of structs. The other nested
   objects stay JSON strings; silver does not read them. A field that is not in the pinned
   struct goes into `_rescued_data`, which is how the unknown `crewtestfield` is kept.
2. **Hint syntax.** Top-level hints are table columns (`name STRING`); inside `STRUCT<...>`
   fields are `name: STRING`. A hint on a whole column replaces its inferred type.
3. **The schema sample limit cannot be set on serverless.** `cloudFiles.schemaInference.
   sampleSize.numFiles` is not a reader option (`CF_UNKNOWN_OPTION_KEYS_ERROR`), and the Spark
   setting `spark.databricks.cloudFiles.schemaInference.sampleSize.numFiles` is refused with
   `CONFIG_NOT_AVAILABLE`. Bronze does not try to limit the sample. The first inference stays
   small because operational step O1 lands bulk part 18 alone before anything else.
4. **A rerun proof run** (`scripts/check_bronze_rerun.sh`) took about 3.5 minutes, most of it
   the six-task `openfda_daily` job.

## Things that behaved differently from the spec

1. **No `__file__` on serverless.** A `spark_python_task` script is run with `exec()`, so
   `__file__` is not defined. `sys.argv[0]` holds the script's full path, and the working
   directory is the script's folder. Every entry script puts the bundle root on
   `sys.path` with `Path(sys.argv[0]).resolve().parents[2]`. `tests/test_job_imports.py`
   checks this by starting scripts the same way.
2. **`sys.exit(0)` fails a task.** Under that `exec()` wrapper, `SystemExit: 0` is
   reported as a failed task. Scripts call `exit_if_failed(code)` from
   `lakehouse/jobs/common.py`, which exits only when the code is not 0. Entry scripts
   run through `run_entry` in the same file.
3. **`CREATE CATALOG` is refused** (above), so prod is `workspace` plus `openfda_`.
4. **The sync rule** needed the gitignore-style form shown under "Workspace facts".
5. **The bulk download host answers HTTP 429.** The first full prod backfill of 2026 Q3,
   on 2026-12-26, stopped on a 429 from `download.open.fda.gov` with 27 of the 36 parts
   landed. A rerun about an hour later (run 560286439935670) skipped those 27 as already
   landed and landed the other 9 with no 429. Among HTTP status errors,
   `pipeline.ingest.is_retryable` accepts only 5xx responses (it also accepts connection
   errors and timeouts), so the 429 was never retried. `fetch_zip` in
   `lakehouse/bulk.py` now has its own retry. It makes 4 attempts in all and retries a
   429 as well as whatever `is_retryable` accepts. After a 429 it waits for the
   `Retry-After` header when that is a whole number of seconds, capped at 300, and for 60
   seconds when the header is missing or is a date. After any other retryable error it
   backs off exponentially, as before. A 404 is still not retried. Four attempts with
   these waits cover a few minutes of limiting, not an hour, so a backfill that is still
   limited fails and is rerun, and the rerun skips the parts already landed.
