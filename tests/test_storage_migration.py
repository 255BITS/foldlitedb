"""Public API compatibility with an actual log produced by the 0.1.4 wheel."""
import base64
import json
from pathlib import Path
import zlib

import pytest

from foldlitedb import Database, DatabaseError, OrderedFold, View


FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "legacy_log_v1.json").read_text())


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
