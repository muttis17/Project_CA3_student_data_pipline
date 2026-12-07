import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import pipeline_mssql as p  # noqa: E402


def frame(*rows):
    return pd.DataFrame(rows, columns=p.EXPECTED_COLS)


def test_valid_row_passes():
    valid, bad = p.validate_records(frame(("UID-1001", "REG-2023001", "A", "85%", "active")), {})
    assert len(valid) == 1 and bad.empty
    assert valid.iloc[0]["raw_status"] == "Active"


def test_out_of_range_and_bad_id_quarantined():
    _, bad = p.validate_records(frame(("BAD-99", "REG-2023099", "K", "112%", "Active")), {})
    assert len(bad) == 1
    assert "Invalid Uni ID" in bad.iloc[0]["failure_reason"]
    assert "out of range" in bad.iloc[0]["failure_reason"]


def test_duplicate_after_invalid_first_is_flagged():
    df = frame(
        ("UID-1001", "REG-2023001", "", "85%", "Active"),   # invalid: no name
        ("UID-1001", "REG-2023001", "A", "85%", "Active"),  # must still be flagged
    )
    valid, bad = p.validate_records(df, {})
    assert valid.empty and len(bad) == 2


def test_registration_clash_with_database():
    valid, bad = p.validate_records(
        frame(("UID-1002", "REG-2023001", "B", "90%", "Active")), {"REG-2023001": "UID-1001"}
    )
    assert valid.empty and "already belongs" in bad.iloc[0]["failure_reason"]


def test_status_rules():
    assert p.computed_status("Active", 45) == "Suspended"
    assert p.computed_status("Active", 60) == "Probation"
    assert p.computed_status("Active", 90) == "Active"
    assert p.computed_status("Dropped", 10) == "Dropped"
    assert p.attendance_tier(74.99) == "Warning"
