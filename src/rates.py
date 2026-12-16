import json
import logging
import os
import re
import subprocess
from collections import Counter
from contextlib import closing
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg2
import requests
from psycopg2.extras import Json


ROOT = Path(__file__).resolve().parents[1]
API_URL = (
    "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/"
    "v1/accounting/od/rates_of_exchange"
)
REQUIRED_FIELDS = (
    "record_date", "effective_date", "country", "currency", "exchange_rate", "src_line_nbr"
)
logger = logging.getLogger(__name__)


def fetch_report(report_date):
    params = {
        "fields": ",".join((*REQUIRED_FIELDS, "country_currency_desc")),
        "filter": f"record_date:eq:{report_date}",
        "sort": "src_line_nbr,effective_date,country_currency_desc",
        "page[size]": 100,
    }
    records = []
    page_number = 1
    with requests.Session() as session:
        while True:
            response = session.get(
                API_URL, params={**params, "page[number]": page_number}, timeout=(10, 30)
            )
            response.raise_for_status()
            page = response.json()
            count = int(page["meta"]["total-count"])
            pages = int(page["meta"]["total-pages"])
            if page_number == 1:
                expected_count, expected_pages = count, pages
            if (count, pages) != (expected_count, expected_pages):
                raise ValueError(f"API pagination changed during download of {report_date}")
            if not isinstance(page["data"], list):
                raise ValueError("API response data must be an array")
            records.extend(page["data"])
            logger.info("API %s page %d: %d rows", report_date, page_number, len(page["data"]))
            if page_number >= expected_pages:
                return expected_count, records
            page_number += 1


def stage_batch(batch_id, origin, requested_date):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", batch_id):
        raise ValueError("Invalid batch_id")
    if origin == "api":
        if not requested_date:
            raise ValueError("report_date is required for origin=api")
        requested_date = date.fromisoformat(requested_date)

    with closing(psycopg2.connect(connect_timeout=5)) as connection, connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT origin, report_date FROM raw.exchange_rate_batches WHERE batch_id = %s",
                (batch_id,),
            )
            previous = cursor.fetchone()
            if previous is not None:
                if previous[0] != origin or (origin == "api" and previous[1] != requested_date):
                    raise ValueError(f"batch_id {batch_id} already identifies a different input")
                logger.info("RAW %s: saved input reused", batch_id)
                return batch_id

            if origin == "file":
                path = ROOT / "sample_data" / f"{batch_id}.json"
                document = json.loads(path.read_text(encoding="utf-8"))
                report_date = date.fromisoformat(document["report_date"])
                captured_at = datetime.fromisoformat(document["captured_at"])
                expected_count, records = document["total_count"], document["data"]
            else:
                report_date = requested_date
                expected_count, records = fetch_report(report_date)
                captured_at = datetime.now(timezone.utc)

            cursor.execute(
                """
                INSERT INTO raw.exchange_rate_batches
                    (batch_id, report_date, captured_at, origin, expected_count, payload)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (batch_id) DO NOTHING
                RETURNING batch_id
                """,
                (batch_id, report_date, captured_at, origin, expected_count, Json(records)),
            )
            if cursor.fetchone() is None:
                cursor.execute(
                    "SELECT origin, report_date FROM raw.exchange_rate_batches WHERE batch_id = %s",
                    (batch_id,),
                )
                if cursor.fetchone() != (origin, report_date):
                    raise ValueError(f"batch_id {batch_id} already identifies a different input")
                logger.info("RAW %s: saved input reused", batch_id)
            else:
                logger.info("RAW %s: %d rows saved for %s", batch_id, len(records), report_date)
    return batch_id


def validate_batch(batch_id):
    with closing(psycopg2.connect(connect_timeout=5)) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT report_date, expected_count, payload
                FROM raw.exchange_rate_batches WHERE batch_id = %s
                """,
                (batch_id,),
            )
            report_date, expected_count, records = cursor.fetchone()

    violations = Counter()
    seen = set()
    if not records or len(records) != expected_count:
        violations["row_count"] += 1

    for record in records:
        if not isinstance(record, dict) or any(
            not isinstance(record.get(field), str) or not record[field].strip()
            for field in REQUIRED_FIELDS
        ):
            violations["required_fields"] += 1
            continue
        try:
            record_date = date.fromisoformat(record["record_date"])
            date.fromisoformat(record["effective_date"])
            line_number = int(record["src_line_nbr"])
            rate = Decimal(record["exchange_rate"])
        except (ValueError, InvalidOperation):
            violations["types"] += 1
            continue

        if record_date != report_date:
            violations["wrong_report_date"] += 1
        key = (record_date, line_number)
        if key in seen:
            violations["unique_key"] += 1
        seen.add(key)
        if not rate.is_finite() or rate <= 0:
            violations["positive_rate"] += 1
        if not 0 < line_number <= 2147483647:
            violations["line_number_range"] += 1

    if violations:
        details = ", ".join(f"{rule}={count}" for rule, count in sorted(violations.items()))
        raise ValueError(f"DQ failed for {batch_id}: {details}")

    logger.info(
        "DQ passed for %s: unique_key, required_fields, types, positive_rate, row_count (%d)",
        batch_id, len(records),
    )
    return batch_id


def apply_batch(batch_id):
    with closing(psycopg2.connect(connect_timeout=5)) as connection, connection:
        with connection.cursor() as cursor:
            cursor.execute("LOCK TABLE ods.report_progress IN SHARE ROW EXCLUSIVE MODE")
            cursor.execute(
                """
                SELECT report_date, captured_at FROM raw.exchange_rate_batches WHERE batch_id = %s
                """,
                (batch_id,),
            )
            report_date, captured_at = cursor.fetchone()
            cursor.execute(
                """
                SELECT batch.captured_at, batch.batch_id
                FROM ods.report_progress AS progress
                JOIN raw.exchange_rate_batches AS batch USING (batch_id)
                WHERE progress.report_date = %s
                """,
                (report_date,),
            )
            checkpoint = cursor.fetchone()
            if checkpoint is not None and (captured_at, batch_id) <= checkpoint:
                logger.info("ODS %s: skipped, upserted=0 deleted=0", batch_id)
                return

            cursor.execute(
                (ROOT / "sql" / "apply_batch.sql").read_text(encoding="utf-8"),
                {"batch_id": batch_id, "report_date": report_date},
            )
            upserted, deleted = cursor.fetchone()
            cursor.execute(
                """
                INSERT INTO ods.report_progress (report_date, batch_id)
                VALUES (%s, %s)
                ON CONFLICT (report_date) DO UPDATE SET batch_id = EXCLUDED.batch_id
                """,
                (report_date, batch_id),
            )
    logger.info("ODS %s: upserted=%d deleted=%d", batch_id, upserted, deleted)


def build_history():
    project = ROOT / "dbt"
    with TemporaryDirectory(prefix="treasury-dbt-") as directory:
        temporary = Path(directory)
        command = [
            os.getenv("DBT_BIN", "dbt"),
            "--no-use-colors",
            "--log-path", str(temporary / "logs"),
            "build",
            "--project-dir", str(project),
            "--profiles-dir", str(project),
            "--target-path", str(temporary / "target"),
        ]
        result = subprocess.run(command, capture_output=True, text=True, timeout=300)
        logger.info("%s", result.stdout.strip())
        if result.stderr:
            logger.error("%s", result.stderr.strip())
        result.check_returncode()
