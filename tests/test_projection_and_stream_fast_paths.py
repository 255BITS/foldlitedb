"""Regression tests for projection materialization, stream paging, and JSON fast paths."""
from __future__ import annotations

import asyncio
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import time

import pytest

from foldlitedb.database import DatabaseError, OrderedFold, RustReducer, View
from foldlitedb.projection import (
    _canonical_json_byte_len,
    _copy_and_measure_contribution,
    json_bytes,
    load_json,
    materialize_jsonl_view,
)
from foldlitedb.reducers import Reducer, ReducerError
from foldlitedb.streaming import cursor_offset
from foldlitedb.streams import read_jsonl_page


def _encode_cursor(state):
    return base64.urlsafe_b64encode(json_bytes(state)).decode("ascii")


def _initial_state():
    return {"offset": 0, "anchor": hashlib.sha256(b"").hexdigest(), "file": None, "last": 0}


def test_read_jsonl_page_no_cursors_matches_with_cursors_across_line_lengths(tmp_path):
    """Callbacks and encoded cursors agree across page and anchor boundaries."""
    path = tmp_path / "events.jsonl"
    rows = [
        {"n": 1, "pad": "a"},
        {"n": 2, "pad": "b" * 240},  # crosses 256-byte window boundary
        {"n": 3, "pad": "c" * 300},  # single line > 256 bytes
        {"n": 4, "pad": "d" * 10},   # short line after long line
        {"n": 5, "pad": "e" * 500},
        {"n": 6, "pad": "☃" * 40},   # multi-byte UTF-8
    ]
    raw_lines = [json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n" for row in rows]
    data = b"".join(raw_lines) + b'{"partial":'
    path.write_bytes(data)

    def consume(raw, saved):
        doc = load_json(raw)
        assert doc["n"] == saved["last"] + 1
        offset = saved["offset"]
        assert saved["anchor"] == hashlib.sha256(data[max(0, offset - 256):offset]).hexdigest()
        return doc, {"last": doc["n"], "previous_anchor": saved["anchor"]}

    for limit in (1, 2, 3, 10):
        for bind_file in (False, True):
            st_yes = _initial_state()
            st_no = _initial_state()
            while True:
                p_yes = read_jsonl_page(
                    path,
                    st_yes,
                    consume=consume,
                    encode=_encode_cursor,
                    limit=limit,
                    include_cursors=True,
                    bind_file=bind_file,
                )
                p_no = read_jsonl_page(
                    path,
                    st_no,
                    consume=consume,
                    encode=_encode_cursor,
                    limit=limit,
                    include_cursors=False,
                    bind_file=bind_file,
                )
                assert p_no["documents"] == p_yes["documents"]
                assert p_no["document_cursors"] == []
                assert p_no["cursor"] == p_yes["cursor"]
                assert p_no["has_more"] == p_yes["has_more"]
                assert p_no["partial_tail"] == p_yes["partial_tail"]
                st_yes = load_json(base64.urlsafe_b64decode(p_yes["cursor"]))
                st_no = load_json(base64.urlsafe_b64decode(p_no["cursor"]))
                if not p_yes["has_more"]:
                    break
            assert st_no["last"] == len(rows)


def test_load_json_fast_paths_edge_cases_and_strict_finiteness():
    # Standard objects, arrays, primitives, whitespace, and non-ASCII UTF-8.
    assert load_json(b'{"a":1,"b":[true,false,null,"caf\xc3\xa9"]}') == {
        "a": 1,
        "b": [True, False, None, "café"],
    }
    assert load_json(bytearray(b'  [1, 2.5, -0.0]  ')) == [1, 2.5, -0.0]
    assert load_json(' \n {"k": "v"} \t ') == {"k": "v"}
    assert load_json("42") == 42
    assert load_json(b"true") is True
    assert load_json(b'"hello"') == "hello"

    # UTF-16LE / UTF-16BE fallback still works.
    utf16_payload = '{"ok":1}'.encode("utf-16")
    assert load_json(utf16_payload) == {"ok": 1}

    # UTF-8 BOM matches stdlib json.loads: accepted on bytes, rejected on str.
    assert load_json(b"\xef\xbb\xbf{}") == {}
    with pytest.raises(ValueError):
        load_json("\ufeff{}")

    # Non-finite constants, overflow floats, trailing garbage, and invalid UTF-8 rejected.
    for bad in (
        b"NaN",
        b"Infinity",
        b"-Infinity",
        b'{"x":1e500}',
        b'{"x":-1e500}',
        b'{"x":1} trailing',
        '{"x":1} trailing',
        b"",
        "",
        b"\xff\xfe\xff",
    ):
        with pytest.raises(ValueError):
            load_json(bad)


def test_fast_encoders_circular_ref_and_thread_safety():
    cyclic: dict[str, object] = {}
    cyclic["self"] = cyclic
    with pytest.raises(ValueError):
        json_bytes(cyclic)

    samples = [
        {"b": 1, "a": "☃", "nested": [True, False, None, 1.5, -0.0]},
        {"value": 0.25, "position": [42, "a" * 64]},
        {"z": "line\n\"quoted\"\\slash"},
    ]
    expected = [
        json.dumps(s, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("utf-8")
        for s in samples
    ]

    def worker(_idx):
        for _ in range(200):
            for sample, exp in zip(samples, expected, strict=True):
                assert json_bytes(sample) == exp
                assert _canonical_json_byte_len(sample) == len(exp)

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(worker, range(6)))


def test_copy_and_measure_contribution_exact_parity_and_validation():
    valid_samples = [
        {"value": 1.25, "position": [0, "doc-0"]},
        {"value": -0.0, "position": [9_007_199_254_740_991, "a" * 64]},
        {"value": 42, "position": [10, 'esc"\\/\n\t\x00']},
        {"value": None, "position": [7, "missing"]},
        {"value": 1.0, "position": [1, "café ☃"]},
        {"value": True, "position": [1, "bool-falls-back"]},
        {"extra": 1, "value": 2.0, "position": [1, "x"]},
        [1, 2, 3],
    ]
    for sample in valid_samples:
        copied, size = _copy_and_measure_contribution(sample)
        assert size == len(json_bytes(copied))
        if isinstance(sample, dict) and isinstance(sample.get("position"), list):
            # Deep mutation isolation verified.
            copied["position"][0] = -999
            assert sample["position"][0] != -999

    for bad in (
        {"value": float("nan"), "position": [1, "x"]},
        {"value": float("inf"), "position": [1, "x"]},
        {"value": 2**53 + 1, "position": [1, "x"]},
        {"value": 1.0, "position": [2**53 + 1, "x"]},
        {"value": 1.0, "position": [1, "\ud800"]},
    ):
        with pytest.raises(DatabaseError):
            _copy_and_measure_contribution(bad)


def test_materialize_key_memoization_distinguishes_bool_int_str_and_float(tmp_path):
    """Type-tagged key memoization never collides True/1, False/0, '1'/1, or [str,str,str,bool]/[str,str,str,int]."""
    path = tmp_path / "typed_keys.fold"
    documents = [
        {"n": 1, "key": 1, "value": 10},
        {"n": 2, "key": True, "value": 20},
        {"n": 3, "key": 1.0, "value": 30},
        {"n": 4, "key": 0, "value": 40},
        {"n": 5, "key": False, "value": 50},
        {"n": 6, "key": -0.0, "value": 60},
        {"n": 7, "key": ["m", "h", "a", 1], "value": 70},
        {"n": 8, "key": ["m", "h", "a", True], "value": 80},
        {"n": 9, "key": ["m", "h", "a", 1.0], "value": 90},
        {"n": 10, "key": ["m", "h", "a", 1], "value": 100},
        {"n": 11, "key": {"nested": 1}, "value": 110},
    ]

    def read_page(cursor, limit=128):
        rows = [r for r in documents if r["n"] > int(cursor or 0)][:limit]
        return rows, [str(r["n"]) for r in rows], {}

    view = View(
        "typed",
        version="1",
        map=lambda doc: [(doc.payload["document"]["key"], doc.payload["document"]["value"])],
        reducer=OrderedFold([], lambda s, v: s + [v], version="1"),
    )
    rows = asyncio.run(
        materialize_jsonl_view(
            path,
            generation="g1",
            view=view,
            read_page=read_page,
            target_cursor=str(len(documents)),
            target_position=len(documents),
            document_position=lambda d: d["n"],
            cursor_position=lambda c: int(c or 0),
            max_groups=32,
        )
    )
    by_key = {json.dumps(r.key, sort_keys=True): r.result for r in rows}
    assert by_key["false"] == [50]
    assert by_key["true"] == [20]
    assert by_key["0"] == [40, 60]
    assert by_key["1"] == [10, 30]
    assert by_key['["m", "h", "a", true]'] == [80]
    assert by_key['["m", "h", "a", 1]'] == [70, 90, 100]
    assert by_key['{"nested": 1}'] == [110]


def test_materialize_mid_page_target_cutoff_and_clean_warm_reopen_skips_checkpoint(tmp_path):
    """Mid-page target cutoff stops cleanly; unchanged warm reopen preserves .cache without rewriting it."""
    path = tmp_path / "cutoff.fold"
    documents = [{"n": n, "key": "k", "value": n} for n in range(1, 21)]

    def read_page(cursor, limit=10):
        rows = [r for r in documents if r["n"] > int(cursor or 0)][:limit]
        return rows, [str(r["n"]) for r in rows], {}

    def make_view():
        return View(
            "totals",
            version="1",
            map=lambda d: [(d.payload["document"]["key"], d.payload["document"]["value"])],
            reducer=OrderedFold(0, lambda s, v: s + v, version="1"),
        )

    # Cut off mid-way through page 2 (n=15 out of 20).
    rows = asyncio.run(
        materialize_jsonl_view(
            path,
            generation="g1",
            view=make_view(),
            read_page=read_page,
            target_cursor="15",
            target_position=15,
            document_position=lambda d: d["n"],
            cursor_position=lambda c: int(c or 0),
        )
    )
    assert len(rows) == 1 and rows[0].result == 15 * 16 // 2

    cache_path = Path(str(path) + ".cache")
    stat_before = cache_path.stat()

    # Unchanged warm reopen must NOT rewrite the already-clean .cache file.
    reopened = asyncio.run(
        materialize_jsonl_view(
            path,
            generation="g1",
            view=make_view(),
            read_page=read_page,
            target_cursor="15",
            target_position=15,
            document_position=lambda d: d["n"],
            cursor_position=lambda c: int(c or 0),
        )
    )
    assert reopened == rows
    stat_after = cache_path.stat()
    assert stat_after.st_ino == stat_before.st_ino
    assert stat_after.st_mtime_ns == stat_before.st_mtime_ns

    # Mutating returned row state/result must not affect subsequent reopens.
    reopened_mut = asyncio.run(
        materialize_jsonl_view(
            path,
            generation="g1",
            view=View(
                "totals",
                version="1",
                map=lambda d: [(d.payload["document"]["key"], {"v": d.payload["document"]["value"]})],
                reducer=OrderedFold({"sum": 0}, lambda s, v: {"sum": s["sum"] + v["v"]}, version="1"),
            ),
            read_page=read_page,
            target_cursor="15",
            target_position=15,
            document_position=lambda d: d["n"],
            cursor_position=lambda c: int(c or 0),
        )
    )
    reopened_mut[0].state["sum"] = -1
    reopened_mut[0].result["sum"] = -1
    reopened_check = asyncio.run(
        materialize_jsonl_view(
            path,
            generation="g1",
            view=View(
                "totals",
                version="1",
                map=lambda d: [(d.payload["document"]["key"], {"v": d.payload["document"]["value"]})],
                reducer=OrderedFold({"sum": 0}, lambda s, v: {"sum": s["sum"] + v["v"]}, version="1"),
            ),
            read_page=read_page,
            target_cursor="15",
            target_position=15,
            document_position=lambda d: d["n"],
            cursor_position=lambda c: int(c or 0),
        )
    )
    assert reopened_check[0].result == {"sum": 15 * 16 // 2}

    # Deleting .cache forces rewrite on warm reopen even with 0 new docs.
    cache_path.unlink()
    assert not cache_path.exists()
    repaired = asyncio.run(
        materialize_jsonl_view(
            path,
            generation="g1",
            view=View(
                "totals",
                version="1",
                map=lambda d: [(d.payload["document"]["key"], {"v": d.payload["document"]["value"]})],
                reducer=OrderedFold({"sum": 0}, lambda s, v: {"sum": s["sum"] + v["v"]}, version="1"),
            ),
            read_page=read_page,
            target_cursor="15",
            target_position=15,
            document_position=lambda d: d["n"],
            cursor_position=lambda c: int(c or 0),
        )
    )
    assert repaired[0].result == {"sum": 15 * 16 // 2}
    assert cache_path.is_file()


def test_rust_reducer_identity_cache_isolation_and_add_fast_path(monkeypatch):
    rt = Reducer()
    id_calls = 0
    add_calls = []
    orig_id = rt.identity
    orig_add = rt.add

    def counted_id(name):
        nonlocal id_calls
        id_calls += 1
        return orig_id(name)

    def counted_add(state, values):
        add_calls.append(len(values))
        return orig_add(state, values)

    monkeypatch.setattr(rt, "identity", counted_id)
    monkeypatch.setattr(rt, "add", counted_add)

    rr = RustReducer("envelope/v1", runtime=rt, positioned=True)
    id1 = rr.identity()
    id1["count"] = 999  # must not mutate cached identity
    id2 = rr.identity()
    assert id2["count"] == 0
    assert id_calls == 1

    # Single-batch fast path still calls rt.add once.
    pts_small = [{"value": float(i), "position": [i, f"id-{i}"]} for i in range(100)]
    st = rr.add(id2, pts_small)
    assert add_calls == [100]
    assert rr.finalize(st)["count"] == 100

    # Multi-batch fallback when > MAX_BATCH_VALUES.
    add_calls.clear()
    pts_big = [{"value": float(i), "position": [i, f"id-{i}"]} for i in range(1500)]
    st_big = rr.add(rr.identity(), pts_big)
    assert add_calls == [1024, 476]
    assert rr.finalize(st_big)["count"] == 1500

    # Invalid contribution inside Reducer.add fast validation still raises ReducerError.
    with pytest.raises(ReducerError):
        rt.add(id2, [{"value": float("nan"), "position": [1, "x"]}])
    with pytest.raises(ReducerError):
        rt.add(id2, [{"value": 1.0, "position": [1, "\ud800"]}])
    with pytest.raises(ReducerError):
        rt.add(id2, [{"value": 2**53 + 1, "position": [1, "x"]}])


def test_materialize_offloads_page_mapping_from_event_loop(tmp_path):
    """Concurrent asyncio tasks keep running while materialize_jsonl_view processes pages."""
    path = tmp_path / "async_nonblocking.fold"
    documents = [
        {"n": n, "key": ["m", "h", "a", n // 20], "value": {"value": float(n), "position": [n, f"{n:064d}"]}}
        for n in range(1, 2001)
    ]

    def read_page(cursor, limit=250):
        time.sleep(0.002)
        rows = [r for r in documents if r["n"] > int(cursor or 0)][:limit]
        return rows, [str(r["n"]) for r in rows], {}

    async def run():
        ticks = 0
        stop = False

        async def ticker():
            nonlocal ticks
            while not stop:
                ticks += 1
                await asyncio.sleep(0.002)

        task = asyncio.create_task(ticker())
        try:
            view = View(
                "metrics",
                version="1",
                map=lambda d: [(d.payload["document"]["key"], d.payload["document"]["value"])],
                reducer=RustReducer("envelope/v1", positioned=True),
            )
            rows = await materialize_jsonl_view(
                path,
                generation="g1",
                view=view,
                read_page=read_page,
                target_cursor="2000",
                target_position=2000,
                document_position=lambda d: d["n"],
                cursor_position=lambda c: int(c or 0),
                max_groups=512,
            )
            return rows, ticks
        finally:
            stop = True
            await task

    rows, ticks = asyncio.run(run())
    assert len(rows) == 101
    assert ticks >= 5


def test_cursor_offset_validates_utf8_and_offsets():
    c = _encode_cursor({"offset": 1234, "anchor": hashlib.sha256(b"").hexdigest()})
    assert cursor_offset(c) == 1234
    assert cursor_offset(None) == 0
    bad_utf8 = base64.urlsafe_b64encode(b"\xff\xfe").decode("ascii")
    with pytest.raises(ValueError, match="Invalid stream cursor"):
        cursor_offset(bad_utf8)
