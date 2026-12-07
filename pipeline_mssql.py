"""Student Data Management Pipeline: CSV -> validate -> classify -> MS SQL Server.

Usage:
    py pipeline_mssql.py                      # reads data/*.csv
    py pipeline_mssql.py data/a.csv data/b.csv

Connection settings can be overridden with environment variables:
    MSSQL_SERVER, MSSQL_DATABASE, MSSQL_DRIVER
"""
from __future__ import annotations

import json
import logging
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyodbc

# ---------------------------------------------------------------- config
SERVER_NAME = os.getenv("MSSQL_SERVER", r"localhost\SQLEXPRESS")
DATABASE_NAME = os.getenv("MSSQL_DATABASE", "StudentWarehouse")
DRIVER_NAME = os.getenv("MSSQL_DRIVER", "ODBC Driver 17 for SQL Server")

CONN_STR = (
    f"DRIVER={{{DRIVER_NAME}}};"
    f"SERVER={SERVER_NAME};"
    f"DATABASE={DATABASE_NAME};"
    "Trusted_Connection=yes;"
    "TrustServerCertificate=yes;"  # fine for local dev; remove for production
)

UNI_ID_PATTERN = re.compile(r"^UID-\d{4}$")
REG_NO_PATTERN = re.compile(r"^REG-\d{7}$")
VALID_STATUSES = {"Active", "Probation", "Suspended", "Dropped"}

COLUMN_ALIASES = {
    "Uni ID": "uni_id",
    "Registration No": "registration_no",
    "Name": "student_name",
    "Student Name": "student_name",
    "Attendance": "attendance_raw",
    "Status": "raw_status",
}
EXPECTED_COLS = ["uni_id", "registration_no", "student_name", "attendance_raw", "raw_status"]

log = logging.getLogger("pipeline")


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


# --------------------------------------------------------------- extract
def extract_sources(paths: list[Path]) -> tuple[pd.DataFrame, int]:
    """Read all CSVs into one canonical DataFrame.

    Returns (deduplicated frame, raw row count). Rows that are exact
    duplicates across sources are collapsed; conflicting duplicates are kept
    so validation can quarantine them.
    """
    frames = []
    for path in paths:
        df = pd.read_csv(path, dtype=str)
        df.columns = [c.strip() for c in df.columns]
        df = df.rename(columns=COLUMN_ALIASES)
        missing = [c for c in EXPECTED_COLS if c not in df.columns]
        if missing:
            raise ValueError(f"{path}: missing required columns {missing}")
        frames.append(df[EXPECTED_COLS])

    combined = pd.concat(frames, ignore_index=True)
    for col in combined.columns:
        combined[col] = combined[col].fillna("").str.strip()

    raw_count = len(combined)
    combined = combined.drop_duplicates(ignore_index=True)
    log.info("Extracted %d rows (%d after removing exact duplicates)", raw_count, len(combined))
    return combined, raw_count


# -------------------------------------------------------------- validate
def validate_records(
    df: pd.DataFrame, existing_regs: dict[str, str]
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split rows into valid and quarantined.

    existing_regs maps registration_no -> uni_id already stored in the DB, so a
    registration number that belongs to another student is caught here instead
    of failing the whole load on the UNIQUE constraint.
    """
    valid_rows, quarantine_rows = [], []
    seen_uni: set[str] = set()
    seen_reg: dict[str, str] = {}
    now = utc_now()

    for _, row in df.iterrows():
        reasons = []
        uni_id = row["uni_id"]
        reg_no = row["registration_no"]
        name = row["student_name"]
        att_raw = row["attendance_raw"]
        status = row["raw_status"].title()

        if not UNI_ID_PATTERN.match(uni_id):
            reasons.append(f"Invalid Uni ID format: '{uni_id}'")
        if not REG_NO_PATTERN.match(reg_no):
            reasons.append(f"Invalid Registration No format: '{reg_no}'")
        if not name:
            reasons.append("Missing student name")
        if status not in VALID_STATUSES:
            reasons.append(f"Unknown status value: '{row['raw_status']}'")

        att_pct = None
        try:
            att_pct = float(att_raw.replace("%", "").strip())
            if not 0.0 <= att_pct <= 100.0:
                reasons.append(f"Attendance out of range (0-100): {att_pct}")
        except ValueError:
            reasons.append(f"Non-numeric attendance value: '{att_raw}'")

        # Duplicate checks track every row, valid or not.
        if uni_id in seen_uni:
            reasons.append(f"Conflicting duplicate Uni ID in batch: '{uni_id}'")
        if reg_no in seen_reg and seen_reg[reg_no] != uni_id:
            reasons.append(f"Registration No '{reg_no}' already used by {seen_reg[reg_no]} in batch")
        if reg_no in existing_regs and existing_regs[reg_no] != uni_id:
            reasons.append(f"Registration No '{reg_no}' already belongs to {existing_regs[reg_no]} in database")
        seen_uni.add(uni_id)
        seen_reg.setdefault(reg_no, uni_id)

        if reasons:
            quarantine_rows.append({
                "raw_uni_id": uni_id[:50],
                "raw_registration_no": reg_no[:50],
                "raw_payload": json.dumps(row.to_dict()),
                "failure_reason": "; ".join(reasons)[:500],
                "quarantined_at": now,
            })
        else:
            valid_rows.append({
                "uni_id": uni_id,
                "registration_no": reg_no,
                "student_name": name,
                "attendance_pct": round(att_pct, 2),
                "raw_status": status,
                "updated_at": now,
            })

    return pd.DataFrame(valid_rows), pd.DataFrame(quarantine_rows)


# -------------------------------------------------------------- classify
def attendance_tier(pct: float) -> str:
    if pct < 50.0:
        return "Critical"
    if pct < 75.0:
        return "Warning"
    return "Good"


def computed_status(raw_status: str, pct: float) -> str:
    if raw_status == "Dropped":
        return "Dropped"
    if pct < 50.0 or raw_status == "Suspended":
        return "Suspended"
    if pct < 75.0 or raw_status == "Probation":
        return "Probation"
    return "Active"


def classify_status(clean_df: pd.DataFrame) -> pd.DataFrame:
    if clean_df.empty:
        return clean_df
    clean_df = clean_df.copy()
    clean_df["attendance_tier"] = clean_df["attendance_pct"].apply(attendance_tier)
    clean_df["computed_status"] = [
        computed_status(s, p) for s, p in zip(clean_df["raw_status"], clean_df["attendance_pct"])
    ]
    return clean_df


# ------------------------------------------------------------------ load
MERGE_SQL = """
MERGE INTO dbo.students WITH (HOLDLOCK) AS target
USING (VALUES (?, ?, ?, ?, ?, ?, ?, ?)) AS source (
    uni_id, registration_no, student_name, attendance_pct,
    raw_status, attendance_tier, computed_status, updated_at
)
ON target.uni_id = source.uni_id
WHEN MATCHED THEN UPDATE SET
    registration_no = source.registration_no,
    student_name    = source.student_name,
    attendance_pct  = source.attendance_pct,
    raw_status      = source.raw_status,
    attendance_tier = source.attendance_tier,
    computed_status = source.computed_status,
    updated_at      = source.updated_at
WHEN NOT MATCHED THEN INSERT (
    uni_id, registration_no, student_name, attendance_pct,
    raw_status, attendance_tier, computed_status, updated_at
) VALUES (
    source.uni_id, source.registration_no, source.student_name, source.attendance_pct,
    source.raw_status, source.attendance_tier, source.computed_status, source.updated_at
);
"""

QUARANTINE_SQL = """
INSERT INTO dbo.quarantine_records
    (run_id, raw_uni_id, raw_registration_no, raw_payload, failure_reason, quarantined_at)
VALUES (?, ?, ?, ?, ?, ?);
"""

RUN_LOG_SQL = """
INSERT INTO dbo.pipeline_runs (run_timestamp, rows_extracted, rows_loaded, rows_quarantined)
OUTPUT INSERTED.run_id
VALUES (?, ?, ?, ?);
"""


def fetch_existing_regs(conn: pyodbc.Connection) -> dict[str, str]:
    cur = conn.cursor()
    cur.execute("SELECT registration_no, uni_id FROM dbo.students;")
    return {reg: uid for reg, uid in cur.fetchall()}


def load_to_mssql(
    conn: pyodbc.Connection,
    clean_df: pd.DataFrame,
    quarantine_df: pd.DataFrame,
    total_extracted: int,
) -> int:
    """Load everything in one transaction. Returns the new run_id."""
    cur = conn.cursor()
    try:
        cur.execute(RUN_LOG_SQL, (utc_now(), total_extracted, len(clean_df), len(quarantine_df)))
        run_id = int(cur.fetchone()[0])

        if not clean_df.empty:
            cur.executemany(MERGE_SQL, [
                (r.uni_id, r.registration_no, r.student_name, float(r.attendance_pct),
                 r.raw_status, r.attendance_tier, r.computed_status, r.updated_at)
                for r in clean_df.itertuples(index=False)
            ])

        if not quarantine_df.empty:
            cur.executemany(QUARANTINE_SQL, [
                (run_id, r.raw_uni_id, r.raw_registration_no, r.raw_payload,
                 r.failure_reason, r.quarantined_at)
                for r in quarantine_df.itertuples(index=False)
            ])

        conn.commit()
        return run_id
    except Exception:
        conn.rollback()
        raise


# ---------------------------------------------------------------- report
def print_report(conn: pyodbc.Connection, run_id: int) -> None:
    cur = conn.cursor()

    cur.execute(
        "SELECT uni_id, student_name, attendance_pct, attendance_tier, computed_status "
        "FROM dbo.vw_advisor_alerts ORDER BY attendance_pct ASC;"
    )
    print("\n=== ADVISOR ALERTS ===")
    print(pd.DataFrame.from_records(
        [tuple(r) for r in cur.fetchall()],
        columns=["uni_id", "student_name", "attendance_pct", "tier", "status"],
    ).to_string(index=False))

    cur.execute(
        "SELECT raw_uni_id, failure_reason FROM dbo.quarantine_records WHERE run_id = ?;", run_id
    )
    print(f"\n=== QUARANTINED IN RUN {run_id} ===")
    rows = [tuple(r) for r in cur.fetchall()]
    if rows:
        print(pd.DataFrame.from_records(rows, columns=["raw_uni_id", "failure_reason"]).to_string(index=False))
    else:
        print("(none)")


# ------------------------------------------------------------------ main
def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    paths = [Path(p) for p in argv] or sorted(Path("data").glob("*.csv"))
    if not paths:
        log.error("No CSV files found. Pass paths or put files in ./data")
        return 1

    raw_df, raw_count = extract_sources(paths)

    with pyodbc.connect(CONN_STR) as conn:
        existing = fetch_existing_regs(conn)
        valid_df, rejected_df = validate_records(raw_df, existing)
        classified_df = classify_status(valid_df)
        run_id = load_to_mssql(conn, classified_df, rejected_df, raw_count)
        log.info("Run %d: %d loaded, %d quarantined", run_id, len(classified_df), len(rejected_df))
        print_report(conn, run_id)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
