"""Selector-bound change feeds on the public Python API."""
import json
from pathlib import Path

import pytest

from foldlitedb import CursorExpired, Database, DatabaseError, FilteredChangePage, OrderedFold, View


def test_exact_feed_seeks_past_unrelated_versions_and_survives_reopen(tmp_path):
    path = tmp_path / "events.log"
    with Database(path) as db:
        db.add({"metric": "alice", "value": 1})
        snapshot = db.query(key="alice")
        db.add({"metric": "bob", "value": 10})
        db.add({"metric": "alice", "value": 2})
        db.add({"metric": "bob", "value": 20})
        db.add({"metric": "alice", "value": 4})
        db.add({"metric": "bob", "value": 30})

        first = db.filtered_changes(since=snapshot.cursor, key="alice", scan_limit=1)
        assert isinstance(first, FilteredChangePage)
        assert first.scanned == 1 and not first.complete
        assert [(row.key, row.result["sum"]) for row in first.rows] == [("alice", 3)]

    with Database(path) as db:
        last = db.filtered_changes(since=first.cursor, key="alice", limit=1)
        assert last.scanned == 1 and last.complete
        assert [(row.key, row.result["sum"]) for row in last.rows] == [("alice", 7)]
        missing = db.filtered_changes(since=0, key="new", scan_limit=1)
        assert missing.complete and not missing.rows and missing.scanned == 0
        db.add({"metric": "new", "value": 9})
        resumed = db.filtered_changes(since=missing.cursor, key="new")
        assert resumed.rows == db.query(key="new").rows

        db.rebuild()
        with pytest.raises(CursorExpired):
            db.filtered_changes(since=last.cursor, key="alice")


def test_prefix_advances_over_empty_pages_and_resumes_inside_batch():
    with Database(":memory:") as db:
        db.add_many([{"metric": name, "value": 1} for name in ("a", "b", "c", "u/1", "u/2", "z")])
        cursor = db.changes(since=0, limit=1).cursor
        empty = db.filtered_changes(since=cursor, prefix="u/", scan_limit=2)
        assert empty.scanned == 2 and not empty.rows and not empty.complete

        first = db.filtered_changes(since=empty.cursor, prefix="u/", limit=1)
        assert first.scanned == 1 and not first.complete
        assert [row.key for row in first.rows] == ["u/1"]
        last = db.filtered_changes(since=first.cursor, prefix="u/", limit=1024, scan_limit=1024)
        assert last.scanned == 2 and last.complete
        assert [row.key for row in last.rows] == ["u/2"]

        db.add({"metric": "u/1", "value": 3})
        resumed = db.filtered_changes(since=last.cursor, prefix="u/")
        assert resumed.scanned == 1 and resumed.complete
        assert [(row.key, row.result["sum"]) for row in resumed.rows] == [("u/1", 4)]


def test_json_keys_and_ranges_keep_query_semantics_in_change_order():
    fixture = json.loads((Path(__file__).parent / "fixtures" / "query_keys.json").read_text(encoding="utf-8"))
    with Database(":memory:", View(bytes.fromhex(fixture["hex"]))) as db:
        # The fixture module emits all its keys on each document.
        db.add({"keys": fixture["keys"]})
        for key in (None, False, 0):
            page = db.filtered_changes(since=0, key=key)
            assert len(page.rows) == 1
            assert type(page.rows[0].key) is type(key) and page.rows[0].key == key
        page = db.filtered_changes(since=0, start_key=-10, inclusive_start=False, end_key=10, inclusive_end=False)
        assert [row.key for row in page.rows] == [-0.5, -2, 0, 1e-7, 2]
        page = db.filtered_changes(since=0, prefix=["sales", "alice"])
        assert [row.key for row in page.rows] == [["sales", "alice", 10], ["sales", "alice", 2], ["sales", "alice"]]


def test_filtered_cursor_requires_same_selector_and_operation():
    with Database(":memory:") as db:
        cursor = db.filtered_changes(since=0, start_key="a").cursor
        for selector in ({"start_key": "b"}, {"start_key": "a", "inclusive_start": False}, {"key": "a"}):
            with pytest.raises(DatabaseError, match="different selector"):
                db.filtered_changes(since=cursor, **selector)
        with pytest.raises(DatabaseError, match="Invalid filtered changes cursor"):
            db.filtered_changes(since=cursor[:-1], start_key="a")
        with pytest.raises(CursorExpired):
            db.changes(since=cursor)
        with pytest.raises(CursorExpired):
            db.query(cursor=cursor)


def test_changes_rejects_selectors_and_filtered_changes_requires_one():
    with Database(":memory:") as db:
        with pytest.raises(TypeError):
            db.changes(since=0, key="alice")
        with pytest.raises(DatabaseError, match="requires a key"):
            db.filtered_changes(since=0)
        with pytest.raises(DatabaseError, match="mutually exclusive"):
            db.filtered_changes(since=0, key=None, end_key=None)
        with pytest.raises(DatabaseError, match="prefix"):
            db.filtered_changes(since=0, prefix=None)


@pytest.mark.parametrize("option", ["limit", "scan_limit"])
@pytest.mark.parametrize("value", [0, 1025, -1, True, 1.5, "1", None])
def test_filtered_changes_rejects_invalid_limits(option, value):
    with Database(":memory:") as db, pytest.raises(DatabaseError, match=option):
        db.filtered_changes(since=0, key="a", **{option: value})


def test_filtered_changes_unavailable_on_callback_views():
    view = View(
        "counts", version="1", map=lambda document: [(document.id, 1)],
        reducer=OrderedFold(0, lambda state, value: state + value, version="1"),
    )
    with Database(":memory:", view) as db, pytest.raises(DatabaseError, match="fresh query snapshot"):
        db.filtered_changes(since=0, key="a")
