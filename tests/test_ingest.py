from datetime import date

from scripts import cfpb_ingest

import json


def test_watermark_roundtrip(tmp_path, monkeypatch):
    # 1. point the state file at a temporary folder
    # 2. with no file, load_watermark return none
    # 3. save the date, load it back, check it is the same date
    monkeypatch.setattr(cfpb_ingest, "STATE_FILE", tmp_path / "state.json")

    assert cfpb_ingest.load_watermark() is None

    cfpb_ingest.save_watermark(date(2026, 11, 1))

    assert cfpb_ingest.load_watermark() == date(2026, 11, 1)


def test_newest_received_dates_picks_the_max_skips_bad_values():
    # three kind of records: valid, invalid date text, missing key
    # the bad one must be skip not crash the function
    # the answer is newest valid dates
    records = [
        {"date_received": "2026-11-06T00:05:31Z"},
        {"date_received": "2026-11-09T12:00:00Z"},
        {"date_received": "bad"},
        {},
    ]

    assert cfpb_ingest.newest_received_dates(records) == date(2026, 11, 9)


def test_newest_received_dates_return_none_when_nothing_valid():
    assert cfpb_ingest.newest_received_dates([]) is None
    assert cfpb_ingest.newest_received_dates([{"date_received": "bad"}, {}]) is None


def test_save_bronze_writes_file_and_leaves_no_tmp_file(tmp_path, monkeypatch):
    # 1. point BRONZE_DIR at a temporary folder, not the real one
    # 2. save two fake records
    # 3. the file must exist in an ingest_date=... folder and be named run_*.json
    # 4. reading it back must give the same records
    # 5. no .tmp file may be left over (the atomic write finished)
    monkeypatch.setattr(cfpb_ingest, "BRONZE_DIR", tmp_path / "bronze")
    records = [{"complaint_id": "1"}, {"complaint_id": "2"}]

    path = cfpb_ingest.save_bronze(records)

    assert path.exists()
    assert path.parent.name.startswith("ingest_date=")
    assert path.name.startswith("run_")
    assert path.suffix == ".json"
    assert json.loads(path.read_text(encoding="utf-8")) == records
    assert list(tmp_path.rglob("*.tmp")) == []


def test_fetch_all_follow_the_cursor_and_stop_on_empty_page(monkeypatch):
    # 1. fake API page 1 has 2 hits, page 2 has 1 hit, page 3 is empty
    # 2. fetch all must pass the last hit's sort value as the cursor each time
    # 3. it must stop on the empty page and return every record in order
    pages = [
        [
            {"_source": {"complaint_id": "1"}, "sort": [100, "a"]},
            {"_source": {"complaint_id": "2"}, "sort": [200, "b"]},
        ],
        [{"_source": {"complaint_id": "3"}, "sort": [300, "c"]}],
        [],
    ]
    cursor_seen = []

    def fake_fetch_page(session, size, date_min, date_max, cursor=None):
        cursors
