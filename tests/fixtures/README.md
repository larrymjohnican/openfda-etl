# Test fixtures

## api_sample_2026-09-26.jsonl

The first 50 adverse event reports the openFDA API returned for receivedate
2026-09-26, one report per line (JSON Lines), fetched on 2026-12-25 from
`https://api.fda.gov/drug/event.json?search=receivedate:20260926&limit=50`.

Every `patient.drug[].openfda` object was removed. That block is product catalog
data, not part of the report, and the pipeline drops it too. Nothing else was
changed, so the reports keep their real shape, including missing fields.

Tests read this file with `spark.read.json`. No test touches the network.
