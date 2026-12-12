"""Persisted projection jobs resume exact cursor coverage and can be discarded."""
import asyncio
from pathlib import Path
import pytest

from foldlitedb.database import Database, DatabaseError, OrderedFold, RustReducer, View
from foldlitedb.projection import materialize_jsonl_view
from foldlitedb.reducers import Reducer


def ordered_fold_view(version="1", factor=1, references=None):
    return View(
        "totals",
        version=version,
        map=lambda document: [
            (
                document.payload["document"]["key"],
                factor * document.payload["document"]["value"],
            )
        ],
        reducer=OrderedFold(0, lambda state, value: state + value, version=version),
        references=references,
    )


def materialize(
    path,
    documents,
    reads,
    *,
    generation="one",
    max_groups=10,
    invalid=False,
    timeout=180,
    target_pos=None,
    view=None,
):
    target = len(documents) if target_pos is None else target_pos

    def read_page(cursor, limit=256):
        reads.append(cursor)
        if invalid:
            raise ValueError("Consumed document boundary changed")
        rows = [row for row in documents if row["n"] > int(cursor or 0)][:limit]
        return rows, [str(row["n"]) for row in rows], {}

    return materialize_jsonl_view(
        path,
        generation=generation,
        view=view or ordered_fold_view(),
        read_page=read_page,
        target_cursor=str(target),
        target_position=target,
        document_position=lambda document: document["n"],
        cursor_position=lambda cursor: int(cursor or 0),
        max_groups=max_groups,
        timeout=timeout,
    )


def test_reopen_ingests_only_suffix_and_discard_regenerates(tmp_path):
    path = tmp_path / "views.fold"
    documents = [{"n": n, "key": "total", "value": n} for n in range(1, 4)]
    first = asyncio.run(materialize(path, documents, []))
    assert first[0].state == 6
    reads = []
    reopened = asyncio.run(materialize(path, documents, reads))
    assert reopened[0].state == 6 and None not in reads
    documents.append({"n": 4, "key": "total", "value": 4})
    reads = []
    suffix = asyncio.run(materialize(path, documents, reads))
    assert suffix[0].state == 10 and None not in reads
    path.unlink()
    regenerated = asyncio.run(materialize(path, documents, []))
    assert regenerated[0].state == suffix[0].state


def test_saved_source_boundary_must_validate_before_cached_result(tmp_path):
    path = tmp_path / "views.fold"
    documents = [{"n": 1, "key": "total", "value": 3}]
    asyncio.run(materialize(path, documents, []))
    with pytest.raises(ValueError, match="boundary changed"):
        asyncio.run(materialize(path, documents, [], invalid=True))


def test_generation_change_regenerates_and_group_limit_is_explicit(tmp_path):
    path = tmp_path / "views.fold"
    documents = [{"n": 1, "key": "total", "value": 3}]
    asyncio.run(materialize(path, documents, []))
    documents[0]["value"] = 7
    changed = asyncio.run(materialize(path, documents, [], generation="two"))
    assert changed[0].state == 7
    documents.append({"n": 2, "key": "other", "value": 9})
    with pytest.raises(ValueError, match="exceeds 1 groups"):
        asyncio.run(materialize(path, documents, [], generation="two", max_groups=1))


def test_materialize_view_creates_native_trio(tmp_path):
    path = tmp_path / "trio.fold"
    documents = [{"n": n, "key": "total", "value": n} for n in range(1, 4)]
    first = asyncio.run(materialize(path, documents, []))
    assert first[0].state == 6
    assert path.is_file()
    assert Path(str(path) + ".cache").is_file()


def test_o1_source_checkpoint_watermark_lookup(tmp_path):
    path = tmp_path / "watermark.fold"
    documents = [{"n": n, "key": "total", "value": n} for n in range(1, 4)]
    asyncio.run(materialize(path, documents, []))
    with Database(path) as db:
        stats = db.stats()
        assert "checkpoints" in stats
        assert stats["checkpoints"].get("projection") == 3
        assert db.checkpoint("projection") == 3


def test_corrupted_cache_recovery_without_data_loss(tmp_path):
    path = tmp_path / "recover.fold"
    documents = [{"n": n, "key": "total", "value": n} for n in range(1, 4)]
    asyncio.run(materialize(path, documents, []))
    cache_path = Path(str(path) + ".cache")
    assert cache_path.is_file()
    cache_path.write_bytes(b"CORRUPT_BYTES_FOR_TEST")
    reads = []
    reopened = asyncio.run(materialize(path, documents, reads))
    assert reopened[0].state == 6


def test_checkpoint_ahead_of_snapshot_safety(tmp_path):
    path = tmp_path / "ahead.fold"
    documents = [{"n": n, "key": "total", "value": n} for n in range(1, 6)]
    asyncio.run(materialize(path, documents, []))
    with pytest.raises(ValueError, match="ahead of the requested snapshot"):
        asyncio.run(materialize(path, documents[:3], [], target_pos=3))


def test_timeout_budget_enforcement(tmp_path):
    path = tmp_path / "timeout.fold"
    documents = [{"n": n, "key": "total", "value": n} for n in range(1, 4)]
    with pytest.raises(ValueError, match="Historical reduction exceeded its time budget"):
        asyncio.run(materialize(path, documents, [], timeout=-1))


@pytest.mark.parametrize("change", ["version", "reducer", "references"])
def test_descriptor_change_reconstructs_progress_and_prefix_together(tmp_path, change):
    path = tmp_path / "descriptor.fold"
    documents = [{"n": 1, "key": "total", "value": 3}]
    assert asyncio.run(materialize(path, documents, []))[0].state == 3
    view = ordered_fold_view(version="2" if change == "version" else "1", factor=2,
                             references={"factor": 2} if change == "references" else None)
    if change == "reducer":
        view.reducer = OrderedFold(0, lambda state, value: state + value, version="2")
    reads = []
    assert asyncio.run(materialize(path, documents, reads, view=view))[0].state == 6
    assert None in reads  # the changed descriptor rereads the consumed prefix
    documents.append({"n": 2, "key": "total", "value": 4})
    assert asyncio.run(materialize(path, documents, [], view=view))[0].state == 14


@pytest.mark.parametrize("reference", [True, 1.0], ids=["boolean", "float"])
def test_projection_uses_typed_signature_for_restore_and_deltas(tmp_path, reference):
    path = tmp_path / "typed.fold"
    docs = [{"n": 1, "key": "a", "value": 2}, {"n": 2, "key": "b", "value": 3}]
    first = ordered_fold_view(references={"option": [1]})
    changed = ordered_fold_view(references={"option": [reference]}, factor=2)
    asyncio.run(materialize(path, docs, [], view=first))
    rows = asyncio.run(materialize(path, docs, [], view=changed))
    assert [r.result for r in rows] == [4, 6]
    docs.append({"n": 3, "key": "a", "value": 4})
    reads = []
    rows = asyncio.run(materialize(path, docs, reads, view=changed))
    assert None not in reads
    assert [r.result for r in rows] == [12, 6]
    assert asyncio.run(materialize(path, docs, reads, view=changed)) == rows
    assert None not in reads


def test_empty_projection_records_descriptor_even_without_groups(tmp_path):
    path = tmp_path / "empty.fold"
    documents = [{"n": 1, "key": "total", "value": 3}]
    empty = ordered_fold_view()
    empty.map = lambda doc: []
    assert asyncio.run(materialize(path, documents, [], view=empty)) == ()
    assert asyncio.run(materialize(path, documents, [], view=ordered_fold_view(version="2")))[0].state == 3


def test_projection_default_group_budget_uses_bounded_snapshot_pages(tmp_path):
    path = tmp_path / "paged.fold"
    documents = [{"n": n, "key": str(n), "value": 1} for n in range(1, 1101)]
    rows = asyncio.run(materialize(path, documents, [], max_groups=2048))
    assert len(rows) == 1100
    assert len(asyncio.run(materialize(path, documents, [], max_groups=2048))) == 1100
    with pytest.raises(ValueError, match="exceeds 1050 groups"):
        asyncio.run(materialize(path, documents, [], max_groups=1050))


def test_projection_uses_native_key_equality_without_reordering_contributions(tmp_path):
    path = tmp_path / "canonical.fold"
    documents = [{"n": n, "key": 1 if n % 2 else 1.0, "value": n} for n in range(1, 4)]
    view = ordered_fold_view()
    view.reducer = OrderedFold([], lambda state, value: state + [value], version="1")
    rows = asyncio.run(materialize(path, documents, [], view=view, max_groups=1))
    assert len(rows) == 1
    assert rows[0].state == [1, 2, 3]
    assert asyncio.run(materialize(path, documents, [], view=view, max_groups=1)) == rows


def test_rust_projection_state_uses_persisted_number_types(tmp_path):
    path = tmp_path / "normalized.fold"
    docs = [{"n": 1}]
    view = View("metrics", map=lambda doc: [("key", 1.0)], reducer=RustReducer("envelope/v1"))
    created = asyncio.run(materialize(path, docs, [], view=view))[0]
    restored = asyncio.run(materialize(path, docs, [], view=view))[0]
    for row in (created, restored):
        assert type(row.state["first"]["value"]) is int
        assert type(row.result["first"]["value"]) is int
    assert created == restored


def test_rust_reducer_adapter_batching_and_byte_caps():
    reducer = Reducer()
    rust_reducer = RustReducer("envelope/v1", runtime=reducer, positioned=True)
    identity = rust_reducer.identity()
    points = [{"value": i, "position": [i, f"doc-{i}"]} for i in range(2500)]
    state = rust_reducer.add(identity, points)
    final = rust_reducer.finalize(state)
    assert final["count"] == 2500
    assert final["first"]["value"] == 0
    assert final["last"]["value"] == 2499
    oversized = [{"value": 1, "position": [1, "x" * 300_000]}]
    with pytest.raises(DatabaseError, match="exceeds the reducer request byte budget"):
        rust_reducer.add(identity, oversized)


def test_materialize_view_batches_group_reductions_and_keeps_log_compact(tmp_path):
    path = tmp_path / "compact.fold"
    documents = [{"n": n, "key": "total", "value": n, "pad": "x" * 512} for n in range(1, 501)]
    add_batches = []
    finalize_calls = []

    class TrackedFold(OrderedFold):
        def add(self, state, values):
            add_batches.append(len(values))
            return super().add(state, values)

        def finalize(self, state):
            finalize_calls.append(state)
            return super().finalize(state)

    def read_page(cursor, limit=128):
        rows = [row for row in documents if row["n"] > int(cursor or 0)][:limit]
        return rows, [str(row["n"]) for row in rows], {}

    def run_view():
        view = View(
            "totals",
            version="1",
            map=lambda doc: [(doc.payload["document"]["key"], doc.payload["document"]["value"])],
            reducer=TrackedFold(0, lambda s, v: s + v, version="1"),
        )
        return asyncio.run(
            materialize_jsonl_view(
                path,
                generation="one",
                view=view,
                read_page=read_page,
                target_cursor=str(len(documents)),
                target_position=len(documents),
                document_position=lambda d: d["n"],
                cursor_position=lambda c: int(c or 0),
                max_groups=10,
            )
        )

    first = run_view()
    assert first[0].state == 500 * 501 // 2
    assert add_batches == [500]
    add_batches.clear()
    finalize_calls.clear()

    reopened = run_view()
    assert reopened == first
    assert add_batches == []
    assert finalize_calls == []

    documents.append({"n": 501, "key": "total", "value": 501, "pad": "x" * 512})
    suffix = run_view()
    assert suffix[0].state == 501 * 502 // 2
    assert add_batches == [1]

    with Database(path) as db:
        assert db.stats()["documents"] <= 6
    assert path.stat().st_size < 16384


def test_materialize_view_honors_batch_size_max_batch_bytes_and_delta_compaction(tmp_path):
    add_batches = []

    class TrackedFold(OrderedFold):
        def add(self, state, values):
            add_batches.append(len(values))
            return super().add(state, values)

    # 1. Explicit batch_size=10 flushes every 10 contributions.
    docs_count = [{"n": n, "key": "g", "value": 1} for n in range(1, 26)]
    asyncio.run(
        materialize_jsonl_view(
            tmp_path / "by_count.fold",
            generation="one",
            view=View("totals", version="1",
                      map=lambda d: [(d.payload["document"]["key"], d.payload["document"]["value"])],
                      reducer=TrackedFold(0, lambda s, v: s + v, version="1")),
            read_page=lambda cursor, limit=128: (
                [r for r in docs_count if r["n"] > int(cursor or 0)][:limit],
                [str(r["n"]) for r in docs_count if r["n"] > int(cursor or 0)][:limit],
                {},
            ),
            target_cursor="25",
            target_position=25,
            document_position=lambda d: d["n"],
            cursor_position=lambda c: int(c or 0),
            batch_size=10,
        )
    )
    assert add_batches == [10, 10, 5]

    # 2. Explicit max_batch_bytes=2048 flushes large contributions before exceeding byte budget.
    add_batches.clear()
    payload_600 = "y" * 600
    docs_bytes = [{"n": n, "key": "g", "value": payload_600} for n in range(1, 8)]
    asyncio.run(
        materialize_jsonl_view(
            tmp_path / "by_bytes.fold",
            generation="one",
            view=View("totals", version="1",
                      map=lambda d: [(d.payload["document"]["key"], d.payload["document"]["value"])],
                      reducer=TrackedFold(0, lambda s, _v: s + 1, version="1")),
            read_page=lambda cursor, limit=128: (
                [r for r in docs_bytes if r["n"] > int(cursor or 0)][:limit],
                [str(r["n"]) for r in docs_bytes if r["n"] > int(cursor or 0)][:limit],
                {},
            ),
            target_cursor="7",
            target_position=7,
            document_position=lambda d: d["n"],
            cursor_position=lambda c: int(c or 0),
            max_batch_bytes=2048,
        )
    )
    assert add_batches == [3, 3, 1]

    # 3. Incremental delta suffix records & bounded chain compaction after 64 deltas.
    delta_path = tmp_path / "deltas.fold"
    stream = [{"n": 1, "key": "base-a", "value": 10}, {"n": 2, "key": "base-b", "value": 20}]
    asyncio.run(materialize(delta_path, stream, []))
    for step in range(3, 70):
        stream.append({"n": step, "key": "base-a", "value": 1})
        rows = asyncio.run(materialize(delta_path, stream, []))
    assert {r.key: r.result for r in rows} == {"base-a": 10 + 67, "base-b": 20}
    with Database(delta_path) as db:
        view_docs = [d for d in db.documents() if d.source == "_view:totals"]
        assert any(d.payload.get("delta") is True for d in view_docs)
        assert any(not d.payload.get("delta", False) and d.position > 2 for d in view_docs)


def _store_bytes(path):
    return tuple(Path(str(path) + suffix).read_bytes() for suffix in ("", ".cache", ".lock"))


@pytest.mark.parametrize("generation", [None, "one", "different"])
@pytest.mark.parametrize("source", ["orders", "projection"])
def test_materializer_refuses_unowned_log_and_preserves_its_cache(tmp_path, generation, source):
    path = tmp_path / "orders.fold"
    with Database(path, generation=generation) as db:
        db.add({"metric": "orders", "value": 2}, source=source, id="important")
        cursor = db.query().cursor
    before = _store_bytes(path)
    with pytest.raises(DatabaseError, match="dedicated JSONL projection"):
        asyncio.run(materialize(path, [], []))
    assert _store_bytes(path) == before
    with Database(path) as db:
        assert db.get("important", source=source).payload["value"] == 2
        assert db.query(cursor=cursor).rows[0].result["sum"] == 2


def test_unmarked_projection_requires_a_fresh_path(tmp_path):
    path = tmp_path / "legacy.fold"
    # Pre-0.6 projection stores only have a generation, like ordinary databases.
    with Database(path, generation="one") as db:
        db.add({"cursor": "1"}, source="projection", id="1", position=1)
        db.add({"checkpoint": 1, "groups": [], "descriptor": {}}, source="_view:totals", id="1", position=1)
    before = _store_bytes(path)
    with pytest.raises(DatabaseError, match="fresh path"):
        asyncio.run(materialize(path, [], []))
    assert _store_bytes(path) == before


@pytest.mark.parametrize("change", ["none", "generation", "descriptor"])
def test_unrelated_appends_prevent_reuse_or_refresh_of_projection(tmp_path, change):
    path = tmp_path / "mixed.fold"
    docs = [{"n": 1, "key": "a", "value": 2}]
    asyncio.run(materialize(path, docs, []))
    with Database(path) as db:
        db.add_many([{"metric": "original", "value": 7}, {"metric": "original", "value": 8}])
    before = _store_bytes(path)
    with pytest.raises(DatabaseError, match="dedicated JSONL projection"):
        asyncio.run(materialize(path, docs, [], generation="two" if change == "generation" else "one",
                                view=ordered_fold_view(version="2" if change == "descriptor" else "1")))
    assert _store_bytes(path) == before


def test_owned_projection_is_validated_before_refresh_and_keeps_the_same_owner(tmp_path, monkeypatch):
    path = tmp_path / "projection.fold"
    docs = [{"n": 1, "key": "a", "value": 2}]
    asyncio.run(materialize(path, docs, []))
    before = _store_bytes(path)
    invalid = View("invalid", reducer=OrderedFold(0, lambda s, v: s + v, version="1"))
    with pytest.raises(DatabaseError, match="map must be callable"):
        asyncio.run(materialize(path, docs, [], generation="two", view=invalid))
    assert _store_bytes(path) == before

    opened = []
    original = Database.__init__

    def track_open(self, *args, **kwargs):
        opened.append(kwargs.get("reset", False))
        original(self, *args, **kwargs)

    monkeypatch.setattr(Database, "__init__", track_open)
    docs[0]["value"] = 9
    rows = asyncio.run(materialize(path, docs, [], generation="two"))
    assert rows[0].state == 9
    assert opened == [False]
    assert asyncio.run(materialize(path, docs, [], generation="two")) == rows
