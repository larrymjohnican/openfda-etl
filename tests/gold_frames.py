"""Small silver-shaped DataFrames for the gold and quality tests.

Only the silver columns that gold reads are built, not every silver column.
Codes are raw strings ('1', '2') as in silver (spec 6.5).
"""
from datetime import date

EVENT_SCHEMA = (
    "safetyreportid string, receivedate date, serious string, "
    "seriousnessdeath string, seriousnesshospitalization string"
)
DRUG_SCHEMA = (
    "safetyreportid string, drug_seq int, medicinalproduct string, "
    "activesubstancename string, drugcharacterization string"
)
REACTION_SCHEMA = "safetyreportid string, reaction_seq int, reactionmeddrapt string"

Q3_START = date(2026, 7, 1)
Q3_END = date(2026, 9, 30)


def make_events(spark, rows):
    """Rows are (safetyreportid, receivedate, serious, death, hospitalization)."""
    return spark.createDataFrame(rows, EVENT_SCHEMA)


def make_drugs(spark, rows):
    """Rows are (safetyreportid, drug_seq, medicinalproduct, activesubstancename, characterization)."""
    return spark.createDataFrame(rows, DRUG_SCHEMA)


def make_reactions(spark, rows):
    """Rows are (safetyreportid, reaction_seq, reactionmeddrapt)."""
    return spark.createDataFrame(rows, REACTION_SCHEMA)
