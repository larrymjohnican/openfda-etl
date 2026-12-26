-- Silver tables, the same shape as SQL Server plus lineage columns. Safe to run on every job start.
-- Codes stay raw strings ('1', '2', ...) as in SQL Server; fda_codes decodes them.
-- {catalog} and {prefix} are filled in by lakehouse/setup.py.

CREATE TABLE IF NOT EXISTS {catalog}.{prefix}silver.adverse_events (
    safetyreportid STRING NOT NULL,
    receivedate DATE,
    serious STRING,
    seriousnessdeath STRING,
    seriousnesshospitalization STRING,
    primarysourcecountry STRING,
    patientonsetage STRING,
    patientsex STRING,
    _source_file STRING,
    _ingested_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS {catalog}.{prefix}silver.event_drugs (
    safetyreportid STRING NOT NULL,
    drug_seq INT NOT NULL,
    medicinalproduct STRING,
    activesubstancename STRING,
    drugcharacterization STRING,
    drugindication STRING
);

CREATE TABLE IF NOT EXISTS {catalog}.{prefix}silver.event_reactions (
    safetyreportid STRING NOT NULL,
    reaction_seq INT NOT NULL,
    reactionmeddrapt STRING,
    reactionoutcome STRING
);

-- Reports that failed a validation rule. safetyreportid can be NULL (rule 1).
CREATE TABLE IF NOT EXISTS {catalog}.{prefix}silver.rejected_reports (
    safetyreportid STRING,
    receivedate_raw STRING,
    rule STRING NOT NULL,
    _source_file STRING,
    _ingested_at TIMESTAMP,
    report_json STRING
);

CREATE TABLE IF NOT EXISTS {catalog}.{prefix}silver.fda_codes (
    field STRING NOT NULL,
    code STRING NOT NULL,
    label STRING
);

-- One row: the newest bronze _ingested_at that silver has fully processed.
-- No row yet means silver has processed nothing.
CREATE TABLE IF NOT EXISTS {catalog}.{prefix}silver.load_progress (
    last_ingested_at TIMESTAMP NOT NULL
);
