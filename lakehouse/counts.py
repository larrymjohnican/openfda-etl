"""Per-date counts of the silver tables, for comparing silver with SQL Server.

    python -m lakehouse.counts --catalog workspace --schema-prefix crew_t6_ --dates 2026-09-26,2026-09-27

prints one line per date: `2026-09-26 1041 3156 2440` (date, reports, drugs, reactions).
It only reads, through lakehouse.dbsql.
"""
import argparse
import sys
from datetime import date

from lakehouse import dbsql
from lakehouse.config import Names


def parse_dates(text: str) -> list[date]:
    """Read '2026-09-26,2026-09-27' into dates; raise ValueError on anything else.

    The dates are written into SQL text, so only real ISO dates may pass.
    """
    return [date.fromisoformat(part) for part in text.split(",")]


def silver_counts_sql(names: Names, dates: list[date]) -> str:
    """SQL that counts reports, drugs and reactions per receivedate for these dates.

    Drugs and reactions are counted per report first, then added up per date, so the
    two child tables never multiply each other in a join.
    """
    events = names.table("silver", "adverse_events")
    drugs = names.table("silver", "event_drugs")
    reactions = names.table("silver", "event_reactions")
    day_list = ", ".join(f"DATE '{day.isoformat()}'" for day in dates)
    return f"""SELECT e.receivedate AS receivedate,
       count(*) AS reports,
       sum(coalesce(d.n, 0)) AS drugs,
       sum(coalesce(r.n, 0)) AS reactions
FROM {events} AS e
LEFT JOIN (SELECT safetyreportid, count(*) AS n FROM {drugs} GROUP BY safetyreportid) AS d
  ON d.safetyreportid = e.safetyreportid
LEFT JOIN (SELECT safetyreportid, count(*) AS n FROM {reactions} GROUP BY safetyreportid) AS r
  ON r.safetyreportid = e.safetyreportid
WHERE e.receivedate IN ({day_list})
GROUP BY e.receivedate"""


def format_counts(rows) -> str:
    """Rows of (date, reports, drugs, reactions) as lines, sorted by date."""
    lines = [f"{day} {reports} {drugs} {reactions}" for day, reports, drugs, reactions in sorted(rows)]
    return "\n".join(lines)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Per-date silver counts.")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema-prefix", required=True)
    parser.add_argument("--dates", required=True, help="comma-separated, YYYY-MM-DD")
    args = parser.parse_args(argv)
    try:
        names = Names(args.catalog, args.schema_prefix)
        dates = parse_dates(args.dates)
    except ValueError as error:
        print(f"refused: {error}", file=sys.stderr)
        return 2
    print(format_counts(dbsql.query(silver_counts_sql(names, dates))))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
