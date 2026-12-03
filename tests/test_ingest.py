from datetime import date

from scripts import cfpb_ingest

import json

import duckdb

from scripts import silver

from scripts import gold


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


def test_fetch_all_follows_the_cursor_and_stops_on_empty_page(monkeypatch):
    # 1. fake API: page 1 has 2 hits, page 2 has 1 hit, page 3 is empty
    # 2. fetch_all must pass the LAST hit's sort value as the cursor each time
    # 3. it must stop on the empty page and return every record in order
    pages = [
        [
            {"_source": {"complaint_id": "1"}, "sort": [100, "a"]},
            {"_source": {"complaint_id": "2"}, "sort": [200, "b"]},
        ],
        [{"_source": {"complaint_id": "3"}, "sort": [300, "c"]}],
        [],
    ]
    cursors_seen = []

    def fake_fetch_page(session, size, date_min, date_max, cursor=None):
        cursors_seen.append(cursor)
        return pages[len(cursors_seen) - 1]

    monkeypatch.setattr(cfpb_ingest, "build_session", lambda: None)
    monkeypatch.setattr(cfpb_ingest, "fetch_page", fake_fetch_page)

    records = cfpb_ingest.fetch_all(
        date(2026, 11, 1), date(2026, 11, 2), max_records=100
    )

    assert [r["complaint_id"] for r in records] == ["1", "2", "3"]
    assert cursors_seen == [None, "200_b", "300_c"]


def test_fetch_all_respects_max_records(monkeypatch):
    # a fake API that never runs out of data: only the cap can stop the loop
    def endless_page(session, size, date_min, date_max, cursor=None):
        return [
            {"_source": {"complaint_id": str(i)}, "sort": [i, str(i)]} for i in range(5)
        ]

    monkeypatch.setattr(cfpb_ingest, "build_session", lambda: None)
    monkeypatch.setattr(cfpb_ingest, "fetch_page", endless_page)

    records = cfpb_ingest.fetch_all(date(2026, 11, 1), date(2026, 11, 2), max_records=7)

    assert len(records) == 7


def make_record(complaint_id, response, company="  ACME "):
    return {
        "complaint_id": str(complaint_id),
        "date_received": "2026-11-17T00:00:04.000Z",
        "company": company,
        "company_response": response,
        "timely": "Yes",
    }


def test_silver_dedupes_keeps_newest_and_is_idempotent(tmp_path, monkeypatch):
    # 1. two bronze files; complaint 1 is in both, the newer file has a changed response
    # 2. file names sort in time order, because silver relies on that
    # 3. run silver twice
    # 4. expect one row per complaint, the newest version, cleaned text, same count after run 2
    bronze = tmp_path / "bronze"
    older = bronze / "ingest_date=2026-11-18"
    newer = bronze / "ingest_date=2026-11-19"
    older.mkdir(parents=True)
    newer.mkdir(parents=True)
    (older / "run_20261118T100000.json").write_text(
        json.dumps([make_record(1, "In progress"), make_record(2, "In progress")])
    )
    (newer / "run_20261119T100000.json").write_text(
        json.dumps(
            [make_record(1, "Closed with relief"), make_record(3, "In progress")]
        )
    )
    db_path = tmp_path / "warehouse.duckdb"
    monkeypatch.setattr(silver, "BRONZE_DIR", bronze)
    monkeypatch.setattr(silver, "DB_PATH", db_path)

    silver.build_silver()
    silver.build_silver()  # second run must change nothing

    con = duckdb.connect(str(db_path), read_only=True)
    total, unique = con.execute(
        "SELECT count(*), count(DISTINCT complaint_id) FROM silver.complaints"
    ).fetchone()
    response, company = con.execute(
        "SELECT company_response, company FROM silver.complaints WHERE complaint_id = 1"
    ).fetchone()
    con.close()

    assert (total, unique) == (3, 3)
    assert response == "Closed with relief"
    assert company == "ACME"


def test_gold_builds_the_summary_tables(tmp_path, monkeypatch):
    # 1. build a tiny silver table: 100 complaints, one company, 80 answered on time
    #    (100 rows because timely_response_rate only keeps companies with >= 100 complaints)
    # 2. run gold
    # 3. check the numbers in three gold tables
    db_path = tmp_path / "warehouse.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE SCHEMA silver")
    con.execute("""
        CREATE TABLE silver.complaints (
            complaint_id BIGINT, date_received DATE, product VARCHAR,
            issue VARCHAR, company VARCHAR, timely VARCHAR
        )
        """)
    rows = [
        (
            i,
            "2026-11-17",
            "Credit reporting",
            "Incorrect information",
            "ACME",
            "Yes" if i <= 80 else "No",
        )
        for i in range(1, 101)
    ]
    con.executemany("INSERT INTO silver.complaints VALUES (?, ?, ?, ?, ?, ?)", rows)
    con.close()
    monkeypatch.setattr(gold, "DB_PATH", db_path)

    gold.build_gold()

    con = duckdb.connect(str(db_path), read_only=True)
    per_day = con.execute("SELECT complaints FROM gold.complaints_per_day").fetchall()
    top = con.execute("SELECT company, complaints FROM gold.top_companies").fetchall()
    pct = con.execute("SELECT timely_pct FROM gold.timely_response_rate").fetchall()
    con.close()

    assert per_day == [(100,)]
    assert top == [("ACME", 100)]
    assert pct == [(80.0,)]
