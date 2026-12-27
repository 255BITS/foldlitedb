"""Public API compatibility with logs and saved state produced by released wheels."""
import asyncio
import base64
import json
from pathlib import Path
import zlib

import pytest

from foldlitedb import CursorExpired, Database, DatabaseError, OrderedFold, RustReducer, View
from foldlitedb.projection import materialize_jsonl_view
from foldlitedb.reducers import Reducer, ReducerError, append_frame, bootstrap, validate_bootstrap


FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "legacy_log_v1.json").read_text())
RELEASED = json.loads((Path(__file__).parent / "fixtures" / "rust_reducer_070.json").read_text())


def restore_reducer_log(tmp_path, name):
    for filename in (name, name + ".cache"):
        (tmp_path / filename).write_bytes(zlib.decompress(base64.b64decode(RELEASED[filename])))
    return tmp_path / name


def test_070_numeric_bootstrap_requires_replay_before_resuming():
    reducer = Reducer()
    old = RELEASED["bootstrap"]
    with pytest.raises(ReducerError, match="digest mismatch"):
        validate_bootstrap(reducer, old)
    identity = old["identity"]
    fresh = bootstrap(reducer, old["reducer"], identity, start=old["start"])
    for offset, value in enumerate([14, None, 22], start=10):
        values = [] if value is None else [{"value": value, "position": [offset, f"doc-{offset}"]}]
        fresh = append_frame(reducer, fresh, identity=identity, start=offset, end=offset + 1, values=values)
    validate_bootstrap(reducer, fresh)
    assert fresh["end"] == old["end"] == 13
    assert reducer.finalize(fresh["state"]) == {"count": 2, "value": 18}
    live = append_frame(reducer, fresh, identity=identity, start=13, end=14,
                        values=[{"value": 24, "position": [13, "doc-13"]}])
    assert reducer.finalize(live["state"]) == {"count": 3, "value": 20}


def test_070_rust_callback_replays_once_and_expires_the_old_cursor(tmp_path):
    path = restore_reducer_log(tmp_path, "totals.fold")
    original = path.read_bytes()
    mapped = []

    def mapper(doc):
        mapped.append(doc.payload["value"])
        return [("total", doc.payload["value"])]

    for expected in ([2, 3], []):
        mapped.clear()
        with Database(path, View("totals", version="1", map=mapper, reducer=RustReducer("sum/v1"))) as db:
            with pytest.raises(CursorExpired):
                db.query(cursor=RELEASED["cursor"])
            assert db.query().rows[0].result == {"count": 2, "value": 5}
            assert mapped == expected
        assert path.read_bytes() == original


def test_070_external_rust_projection_rereads_the_original_prefix_once(tmp_path):
    path = restore_reducer_log(tmp_path, "external.fold")
    docs = [{"n": 1, "key": "a", "value": 2}, {"n": 2, "key": "a", "value": 3}]
    reads = []

    def read_page(cursor, limit=256):
        reads.append(cursor)
        page = docs[int(cursor or 0):][:limit]
        return page, [str(doc["n"]) for doc in page], {}

    def mapper(doc):
        item = doc.payload["document"]
        return [(item["key"], item["value"])]

    for replay in (True, False):
        reads.clear()
        rows = asyncio.run(materialize_jsonl_view(
            path, generation="one", view=View("totals", version="1", map=mapper, reducer=RustReducer("sum/v1")),
            read_page=read_page, target_cursor="2", target_position=2,
            document_position=lambda doc: doc["n"], cursor_position=lambda cursor: int(cursor or 0),
        ))
        assert (None in reads) is replay
        assert [(row.key, row.result) for row in rows] == [("a", {"count": 2, "value": 5})]


def test_released_v1_log_is_readable_and_migrates_without_changing_source(tmp_path):
    source = tmp_path / "old.fold"
    destination = tmp_path / "new.fold"
    original = bytes.fromhex(FIXTURE["hex"])
    source.write_bytes(original)
    with Database(source) as legacy:
        assert legacy.stats()["log"]["format"] == 1
        assert legacy.stats()["log"]["read_only"] is True
        assert next(legacy.rows()).result["sum"] == FIXTURE["expected_sum"]
        with pytest.raises(DatabaseError, match="read-only"):
            legacy.add({"metric": "x", "value": 1})
        with pytest.raises(DatabaseError, match="locked|open"):
            Database.migrate(source, destination)
    Database.migrate(source, destination)
    assert source.read_bytes() == original
    with Database(destination) as migrated:
        assert migrated.stats()["log"]["format"] == 2
        assert migrated.stats()["log"]["read_only"] is False
        assert migrated.stats()["log"]["batches"] == 2
        assert [doc.position for doc in migrated.documents()] == FIXTURE["expected_positions"]
        assert next(migrated.rows()).result["sum"] == FIXTURE["expected_sum"]
        migrated.add({"metric": "x", "value": 7}, id="d", source="fixture")
        assert next(migrated.rows()).result["sum"] == 17
        migrated.rebuild()
        assert next(migrated.rows()).result["sum"] == 17
    destination_bytes = destination.read_bytes()
    with pytest.raises(DatabaseError, match="exists"):
        Database.migrate(source, destination)
    assert destination.read_bytes() == destination_bytes
    assert source.read_bytes() == original


def test_batch_admitted_at_the_request_limit_by_060_replays_without_its_cache(tmp_path):
    """A longer number spelling must not push an acknowledged batch over a limit."""
    fixture = json.loads((Path(__file__).with_name("fixtures") / "near_limit_log_060.json").read_text())
    log = zlib.decompress(base64.b64decode(fixture["zlib_base64"]))
    path = tmp_path / "released.fold"
    path.write_bytes(log)
    for _ in range(2):  # Cold open, then a rebuild with the checkpoint present.
        with Database(path) as database:
            assert [(row.key, row.result["sum"]) for row in database.rows()] == [("m", 1e22)]
            assert len(database.get("large", source="s").payload["pad"]) == fixture["pad"]
            database.rebuild()
    assert path.read_bytes() == log
    Database.migrate(path, tmp_path / "copy.fold")
    assert (tmp_path / "copy.fold").stat().st_size == len(log)


@pytest.mark.parametrize("limit", ["fuel", "memory"])
@pytest.mark.parametrize("view", [
    lambda: View.bundled("metrics"),
    lambda: View.bundled("catalogue"),
    lambda: View("items", map=lambda document: [("n", len(document.payload["pad"]))],
                 reducer=OrderedFold(0, lambda state, value: state + value, version="1")),
], ids=["metrics", "catalogue", "callback"])
def test_document_admitted_at_a_guest_limit_by_070_replays_with_the_bundled_views(tmp_path, view, limit):
    """Rebuilt view modules may not need more fuel or memory for an acknowledged document."""
    fixture = json.loads((Path(__file__).with_name("fixtures") / "guest_limit_logs_070.json").read_text())[limit]
    log = zlib.decompress(base64.b64decode(fixture["zlib_base64"]))
    path = tmp_path / "released.fold"
    path.write_bytes(log)
    with Database(path, view()) as database:
        assert len(list(database.rows())) == 1
        assert len(database.get("x", source="s").payload["pad"]) == fixture["items"]
    assert path.read_bytes() == log
