import json
import logging
import os
import re
import time
from contextlib import closing
from datetime import date, datetime, timedelta, timezone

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


# ---------------------------------------------------------------------------
# Medevio reservations -> stg.medevio_reservations
# ---------------------------------------------------------------------------

MEDEVIO_BASE_URL = "https://api.medevio.cz/external/v1"
MEDEVIO_PAGE_SIZE = 100      # API maximum
MEDEVIO_FUTURE_MONTHS = 12   # also load reservations booked up to this far ahead
MEDEVIO_WINDOW_OVERLAP = timedelta(days=1)  # windows overlap; duplicates are merged by id

# The API leaves some reservations out unless asked: those whose request is archived
# (documented default) and possibly those whose request is hidden (unverified). Each
# scope below is searched separately and the results are merged by reservation id.
# "default" also returns reservations that have no request (e.g. blocked time).
MEDEVIO_REQUEST_SCOPES = {
    "default": {},
    "archived": {"patientRequestFilter": {"archivationStatus": ["Archived"]}},
    "hidden": {"patientRequestFilter": {"archivationStatus": ["NotArchived", "Archived"],
                                        "isVisibleToPatient": False}},
}

UPSERT_MEDEVIO_STAGING_SQL = """
MERGE [stg].[medevio_reservations] AS tgt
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


def add_months(d: date, months: int) -> date:
    """First day of the month `months` after d's month."""
    years, month_index = divmod(d.month - 1 + months, 12)
    return date(d.year + years, month_index + 1, 1)


def month_windows(first: date, months_ahead: int):
    """(since, until) pairs, one per calendar month, from first's month to today + months_ahead."""
    start = first.replace(day=1)
    end = add_months(date.today(), months_ahead + 1)
    while start < end:
        nxt = add_months(start, 1)
        yield (f"{(start - MEDEVIO_WINDOW_OVERLAP).isoformat()}T00:00:00Z",
               f"{nxt.isoformat()}T00:00:00Z")
        start = nxt


def iso_to_utc_sql(value):
    """ISO 8601 with Z or an offset -> naive UTC string that SQL DATETIME2 accepts."""
    if not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt.isoformat()


def trim_reservation(res: dict) -> dict:
    """Keeps only the fields the reporting needs.

    The API response also holds patient names, rodné číslo, contacts, address,
    internal notes, payment and the medical record. None of that is kept or logged.
    """
    request = res.get("patientRequest") or {}
    ecrf = request.get("userECRF") or {}
    names = {c.get("id"): c.get("name") for c in res.get("additionalCalendars") or []}
    return {
        "id": res["id"],
        "calendarId": res.get("calendarId"),
        "calendarName": (res.get("calendar") or {}).get("name"),
        "additionalCalendars": [{"id": cid, "name": names.get(cid)}
                                for cid in res.get("additionalCalendarIds") or []],
        "start": res.get("start"),
        "end": res.get("end"),
        "canceledAt": res.get("canceledAt"),
        "updatedAt": res.get("updatedAt"),
        "patientId": request.get("patientId") or (request.get("patient") or {}).get("id"),
        "userECRFId": ecrf.get("id"),
        "userECRFName": ecrf.get("name"),
    }


def medevio_post(session: requests.Session, url: str, body: dict) -> list[dict]:
    r = session.post(url, json=body, timeout=60)
    if r.status_code >= 400:
        # Medevio error bodies hold an error code and message, no patient data
        logging.error("Medevio API returned %d: %s", r.status_code, r.text[:500])
    r.raise_for_status()
    return r.json()["data"]


def fetch_deleted_calendar_ids(session: requests.Session, clinic_slug: str) -> list[str]:
    """Reservation search skips deleted calendars unless their ids are passed explicitly."""
    url = f"{MEDEVIO_BASE_URL}/clinics/{clinic_slug}/calendar/search"
    ids, offset = [], 0
    while True:
        page = medevio_post(session, url, {
            "pagination": {"limit": MEDEVIO_PAGE_SIZE, "offset": offset}})
        ids.extend(c["id"] for c in page if c.get("deletedAt"))
        if len(page) < MEDEVIO_PAGE_SIZE:
            return ids
        offset += MEDEVIO_PAGE_SIZE


def build_search_variants(deleted_calendar_ids: list[str]) -> dict[str, dict]:
    variants = dict(MEDEVIO_REQUEST_SCOPES)
    for i in range(0, len(deleted_calendar_ids), 100):  # calendarIds takes max 100
        chunk = deleted_calendar_ids[i:i + 100]
        for scope, extra in MEDEVIO_REQUEST_SCOPES.items():
            variants[f"deleted calendars {i // 100 + 1} / {scope}"] = {**extra, "calendarIds": chunk}
    return variants


def fetch_reservations_window(session: requests.Session, url: str,
                              since: str, until: str, extra: dict) -> list[dict]:
    items, offset = [], 0
    while True:
        page = medevio_post(session, url, {
            "pagination": {"limit": MEDEVIO_PAGE_SIZE, "offset": offset},
            "filter": {"since": since, "until": until, **extra},
        })
        items.extend(trim_reservation(res) for res in page)  # trim as soon as a page arrives
        if len(page) < MEDEVIO_PAGE_SIZE:
            return items
        offset += MEDEVIO_PAGE_SIZE


def write_medevio_staging(rows: list[dict]) -> None:
    conn_str = os.environ.get("SqlOdbcConnectionString")
    if not conn_str:
        raise RuntimeError("App setting 'SqlOdbcConnectionString' is not configured")

    with closing(pyodbc.connect(conn_str, timeout=SQL_LOGIN_TIMEOUT, autocommit=True)) as conn:
        conn.timeout = SQL_QUERY_TIMEOUT
        cur = conn.cursor()
        cur.execute(UPSERT_MEDEVIO_STAGING_SQL, json.dumps(rows, ensure_ascii=False))
        logging.info("Upserted %d rows into [stg].[medevio_reservations]", cur.rowcount)
        # Step 2 (staging -> core) is added once core.usp_load_medevio_reservations exists.


@app.timer_trigger(schedule="%MedevioSchedule%", arg_name="my_timer",
                   run_on_startup=False)
def medevio_loader(my_timer: func.TimerRequest) -> None:
    if my_timer.past_due:
        logging.warning("Timer is past due")

    api_key = os.environ.get("MedevioAPIKey")
    clinic_slug = os.environ.get("MedevioClinicSlug")
    history_start = os.environ.get("MedevioHistoryStart")  # YYYY-MM-DD
    if not (api_key and clinic_slug and history_start):
        raise RuntimeError("App settings 'MedevioAPIKey', 'MedevioClinicSlug' and "
                           "'MedevioHistoryStart' must all be configured")

    started = time.monotonic()
    session = get_session(api_key)
    url = f"{MEDEVIO_BASE_URL}/clinics/{clinic_slug}/calendar/reservations/search"
    windows = list(month_windows(date.fromisoformat(history_start), MEDEVIO_FUTURE_MONTHS))

    deleted_ids = fetch_deleted_calendar_ids(session, clinic_slug)
    logging.info("%d deleted calendars found", len(deleted_ids))

    # Offset paging has no documented sort order and windows overlap: merge by id
    unique: dict[str, dict] = {}
    for name, extra in build_search_variants(deleted_ids).items():
        returned = added = 0
        for since, until in windows:
            for res in fetch_reservations_window(session, url, since, until, extra):
                returned += 1
                added += res["id"] not in unique
                unique[res["id"]] = res
        logging.info("Search '%s': %d returned, %d not seen before", name, returned, added)

    rows = [
        {
            "raw_id": rid,
            "source_updated": iso_to_utc_sql(res.get("updatedAt")),
            "payload": json.dumps(res, ensure_ascii=False),
        }
        for rid, res in unique.items()
    ]
    logging.info("Prepared %d reservations for staging (%d month windows, %.0f s)",
                 len(rows), len(windows), time.monotonic() - started)

    write_medevio_staging(rows)