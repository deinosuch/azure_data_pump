import json
import logging
import os
import re
from contextlib import closing

import azure.functions as func
import pyodbc
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

app = func.FunctionApp()

ATTIO_URL = "https://api.attio.com/v2/objects/people/records/query"
PAGE_SIZE = 500
_EXTRA_FRACTION = re.compile(r"(\.\d{7})\d+")

SQL_LOGIN_TIMEOUT = 30    # seconds to open the connection
SQL_QUERY_TIMEOUT = 300   # seconds per statement

# Upserts all records in one round trip: the rows are sent as one JSON array
# and unpacked with OPENJSON (avoids pyodbc memory issues with nvarchar(max) batches).
UPSERT_STAGING_SQL = """
MERGE [stg].[attio_records] AS tgt
USING (
    SELECT raw_id, payload, source_updated
    FROM OPENJSON(?)
    WITH (
        raw_id         nvarchar(100) '$.raw_id',
        payload        nvarchar(max) '$.payload',
        source_updated datetime2(7)  '$.source_updated'
    )
) AS src
ON tgt.raw_id = src.raw_id
WHEN MATCHED THEN
    UPDATE SET payload        = src.payload,
               source_updated = src.source_updated,
               ingested_at    = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET THEN
    INSERT (raw_id, payload, source_updated, ingested_at)
    VALUES (src.raw_id, src.payload, src.source_updated, SYSUTCDATETIME());
"""

LOAD_CORE_SQL = "EXEC core.usp_load_client_membership;"


def get_session(api_key: str) -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"POST"}),
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"Authorization": f"Bearer {api_key}"})
    return session


def to_sql_datetime(value):
    """Attio returns 9 decimal places; SQL DATETIME2 holds max 7. Value is UTC."""
    if not isinstance(value, str):
        return value
    return _EXTRA_FRACTION.sub(r"\1", value).removesuffix("Z")


def get_last_change(rec: dict):
    changes = rec.get("values", {}).get("last_change") or []
    return to_sql_datetime(changes[0].get("value")) if changes else None


def fetch_all_records(session: requests.Session) -> list[dict]:
    all_items, offset = [], 0
    while True:
        payload = {
            "filter": {"hx_app_id": {"$gt": 0}},
            "sorts": [{"attribute": "created_at", "direction": "asc"}],
            "limit": PAGE_SIZE,
            "offset": offset,
        }
        r = session.post(ATTIO_URL, json=payload, timeout=30)
        r.raise_for_status()
        items = r.json()["data"]
        logging.info("Fetched %d records (offset %d)", len(items), offset)

        all_items.extend(items)
        if len(items) < PAGE_SIZE:
            return all_items
        offset += PAGE_SIZE


def write_staging_and_load_core(rows: list[dict]) -> None:
    """1) Upsert rows into staging, 2) run the procedure that parses staging into core."""
    conn_str = os.environ.get("SqlOdbcConnectionString")
    if not conn_str:
        raise RuntimeError("App setting 'SqlOdbcConnectionString' is not configured")

    # autocommit: the staging MERGE is atomic on its own and is saved before the
    # core load starts; the procedure manages its own transaction.
    with closing(pyodbc.connect(conn_str, timeout=SQL_LOGIN_TIMEOUT, autocommit=True)) as conn:
        conn.timeout = SQL_QUERY_TIMEOUT
        cur = conn.cursor()

        # Step 1: staging
        cur.execute(UPSERT_STAGING_SQL, json.dumps(rows, ensure_ascii=False))
        logging.info("Upserted %d rows into [stg].[attio_records]", cur.rowcount)

        # Step 2: staging -> core
        try:
            cur.execute(LOAD_CORE_SQL)
            while cur.nextset():  # surface errors raised by later statements
                pass
        except pyodbc.Error:
            logging.exception("Core load failed: staging is saved, core.clients was not updated")
            raise
        logging.info("Core load finished OK")


@app.timer_trigger(schedule="%AttioSchedule%", arg_name="my_timer",
                   run_on_startup=False)
def attio_loader(my_timer: func.TimerRequest) -> None:
    if my_timer.past_due:
        logging.warning("Timer is past due")

    api_key = os.environ.get("AttioAPIKey")
    if not api_key:
        raise RuntimeError("App setting 'AttioAPIKey' is not configured")

    items = fetch_all_records(get_session(api_key))

    # Offset paging can return a record twice; MERGE fails on duplicate keys
    unique = {item["id"]["record_id"]: item for item in items}

    rows = [
        {
            "raw_id": record_id,
            "source_updated": get_last_change(item),
            "payload": json.dumps(item, ensure_ascii=False),
        }
        for record_id, item in unique.items()
    ]
    logging.info("Prepared %d records for staging (%d duplicates dropped)",
                 len(unique), len(items) - len(unique))

    write_staging_and_load_core(rows)