"""The openFDA calls that pipeline.ingest does not make: counts per day.

Fetching the reports themselves stays in pipeline.ingest. The retry rule here is
the same one it uses (tenacity, and only for errors pipeline.ingest.is_retryable accepts).
"""
import logging
import os
from datetime import date, datetime

import requests
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from pipeline.ingest import is_retryable, page_limit

log = logging.getLogger(__name__)

EVENT_URL = "https://api.fda.gov/drug/event.json"


# One retry rule for every call in lakehouse/: the one pipeline.ingest uses.
retry_like_ingest = retry(
    stop=stop_after_attempt(4),
    wait=wait_exponential(multiplier=1, min=2, max=30),
    retry=retry_if_exception(is_retryable),
    before_sleep=before_sleep_log(log, logging.WARNING),
)


@retry_like_ingest
def fetch_daily_counts(start: date, end: date) -> dict[date, int]:
    """How many reports were received on each day of a window, in one call.

    Days with no reports are missing from the answer. openFDA answers 404 when the
    whole window has none, which is not an error here: it means an empty dict.
    """
    params = {
        "search": f"receivedate:[{start:%Y%m%d} TO {end:%Y%m%d}]",
        "count": "receivedate",
        # A count call returns at most `limit` days; ask for as many as one page allows.
        "limit": page_limit(),
    }
    api_key = os.environ.get("OPENFDA_API_KEY")
    if api_key:
        params["api_key"] = api_key
    response = requests.get(EVENT_URL, params=params, timeout=30)
    if response.status_code == 404:
        return {}
    response.raise_for_status()
    return {
        datetime.strptime(row["time"], "%Y%m%d").date(): row["count"]
        for row in response.json()["results"]
    }
