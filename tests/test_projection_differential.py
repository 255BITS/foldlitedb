"""Resumed external projections must equal an oracle and a fresh projection.

Row.sequence is excluded: for an external projection it is the position of the
run that last changed the group, so it legitimately depends on run boundaries.
"""
import asyncio
import json
import os
from pathlib import Path

from hypothesis import HealthCheck, given, settings, strategies as st
import pytest

from foldlitedb import Database, OrderedFold, RustReducer, View
from foldlitedb.projection import materialize_jsonl_view

LONG = os.environ.get("FOLD_FUZZ") == "long"


class Interrupted(RuntimeError):
    pass


def view(version="1", references=None, kind="trace", fail_at=None):
    references = {"factor": 1} if references is None else references

    def emit(document):
        body = document.payload["document"]
        if body["n"] == fail_at:
            raise Interrupted(body["n"])
        # The type of the reference is part of the output on purpose.
        tag = [type(references["factor"]).__name__, version]
        for key in body["keys"]:
            yield key, body["value"] if kind != "trace" else [body["n"], body["value"], *tag]
    reducer = RustReducer(kind) if kind != "trace" else OrderedFold(
        [], lambda state, value: state + [value], version="1", finalize=len)
    return View("projected", version=version, map=emit, reducer=reducer, references=references)


def run(path, source, count, definition, generation="g", page=7, wrap=None, **options):
    target = source[count - 1]["n"] if count else 0

    def read_page(cursor, limit=None):
        found = [row for row in source if row["n"] > int(cursor or 0)][:limit or page]
        return found, [str(row["n"]) for row in found], {}

    return asyncio.run(materialize_jsonl_view(
        path, generation=generation, view=definition, read_page=wrap(read_page) if wrap else read_page,
        target_cursor=str(target) if count else None, target_position=target,
        document_position=lambda row: row["n"], cursor_position=lambda cursor: int(cursor or 0), **options))


def simple(rows):
    # JSON text distinguishes true, 1 and 1.5 but not 1 and 1.0 after persistence.
    return [json.dumps([row.key, row.state, row.result], sort_keys=True) for row in rows]


def oracle(source, count, version="1", references=None):
    factor = {"factor": 1} if references is None else references
    groups = {}
    for body in source[:count]:
        for key in body["keys"]:
            groups.setdefault(json.dumps(key), []).append(
                [body["n"], body["value"], type(factor["factor"]).__name__, version])
    return sorted(json.dumps([json.loads(key), state, len(state)]) for key, state in groups.items())


def make(entries):
    source, position = [], 0
    for gap, keys, value in entries:
        position += gap
        source.append({"n": position, "keys": keys, "value": value})
    return source


ENTRY = st.tuples(st.integers(1, 3), st.lists(st.sampled_from(["a", "b", "c", 1, True, None, ["a", 1], ["a", True]]),
                                              max_size=4),
                  st.one_of(st.integers(-9, 9), st.floats(allow_nan=False, allow_infinity=False).filter(
                      lambda value: not value.is_integer()), st.booleans(), st.text(max_size=2)))
STEP = st.one_of(
    st.tuples(st.just("advance"), st.integers(0, 6)),
    st.tuples(st.just("advance"), st.integers(0, 6)),
    st.tuples(st.just("interrupt"), st.sampled_from(["map", "read", "timeout", "groups"])),
    st.tuples(st.just("version"), st.sampled_from(["1", "2"])),
    st.tuples(st.just("reference"), st.sampled_from([1, 1.0, True, 2])),
    st.tuples(st.just("generation"), st.sampled_from(["g", "h"])),
    st.tuples(st.just("cache"), st.sampled_from(["drop", "corrupt"])),
)


@settings(max_examples=600 if LONG else 25, deadline=None, derandomize=not LONG,
          suppress_health_check=list(HealthCheck))
@given(entries=st.lists(ENTRY, min_size=1, max_size=25), steps=st.lists(STEP, min_size=2, max_size=12),
       page=st.integers(1, 9), batch_size=st.sampled_from([1, 2, 1024]))
def test_resumed_projection_matches_oracle_and_fresh_projection(tmp_path_factory, entries, steps, page, batch_size):
    directory = tmp_path_factory.mktemp("projection")
    path, source = directory / "resumed.fold", make(entries)
    count, version, factor, generation = 0, "1", 1, "g"
    for action, value in steps:
        references = {"factor": factor}
        if action == "advance":
            count = min(len(source), count + value)
        elif action == "version":
            version = value
        elif action == "reference":
            factor = value
        elif action == "generation":
            generation = value
        elif action == "cache" and Path(str(path) + ".cache").exists():
            cache = Path(str(path) + ".cache")
            cache.unlink() if value == "drop" else cache.write_bytes(cache.read_bytes()[:-1] + b"?")
        elif action == "interrupt" and count < len(source):
            ahead = min(len(source), count + 3)
            options, definition = {}, view(version, references)
            if value == "map":
                definition = view(version, references, fail_at=source[ahead - 1]["n"])
            elif value == "timeout":
                options["timeout"] = -1
            elif value == "groups":
                options["max_groups"] = 1
            elif value == "read":
                def options_wrap(read_page):
                    calls = []

                    def failing(cursor, limit=None):
                        calls.append(cursor)
                        if limit is None and len(calls) > 3:
                            raise Interrupted("read")
                        return read_page(cursor, limit)
                    return failing
                options["wrap"] = options_wrap
            try:
                run(path, source, ahead, definition, generation, page, batch_size=batch_size, **options)
                count = ahead
            except (Interrupted, ValueError):
                pass
        references = {"factor": factor}
        resumed = simple(run(path, source, count, view(version, references), generation, page, batch_size=batch_size))
        assert sorted(resumed) == oracle(source, count, version, references), (action, value)
    fresh = simple(run(directory / "fresh.fold", source, count, view(version, references), generation))
    assert resumed == fresh


@pytest.mark.parametrize("kind", ["trace", "sum/v1", "mean/v1", "envelope/v1"])
def test_delta_chain_across_the_compaction_limit(tmp_path, kind):
    """One run per document crosses 64 deltas twice; cold group 'cold' is written once."""
    values = [0.1, 0.2, 0.3, 1e16, -1e16, 7, 1e-9]
    source = [{"n": 1, "keys": ["cold", "a", "b"], "value": 0.5}]
    source += [{"n": n, "keys": [] if n % 11 == 0 else ["ab"[n % 2]] + (["late"] if n > 100 else []),
                "value": values[n % len(values)]} for n in range(2, 140)]
    path = tmp_path / "chain.fold"
    kinds = []
    for count in range(1, len(source) + 1):
        rows = simple(run(path, source, count, view(kind=kind)))
        if kind == "trace":
            assert sorted(rows) == oracle(source, count), count
        if count in (63, 64, 65, 66, 67, 129, 130, 131, 132, len(source)):
            Path(str(path) + ".cache").unlink(missing_ok=True)
            assert simple(run(path, source, count, view(kind=kind))) == rows
            assert simple(run(tmp_path / f"fresh-{count}.fold", source, count, view(kind=kind))) == rows, count
    with Database(path) as database:
        kinds = [document.payload.get("delta", False) for document in database.documents()
                 if document.source == "_view:projected"]
    full = [index for index, delta in enumerate(kinds) if not delta]
    assert full == [0, 65, 130], "expected a full checkpoint after every 64 deltas"
    changed = view(references={"factor": 1.0}, kind=kind)
    assert simple(run(path, source, len(source), changed)) == simple(
        run(tmp_path / "changed.fold", source, len(source), changed))


def test_projection_larger_than_one_frame_keeps_advancing_past_the_compaction_limit(tmp_path):
    """Compaction is an optimization: it must not wedge a projection whose deltas fit."""
    path = tmp_path / "large.fold"
    source = [{"n": n, "keys": [f"k{n:03}"], "value": "v" * 150_000} for n in range(1, 71)]
    for count in range(1, len(source) + 1):
        rows = run(path, source, count, view(), page=1)
        assert len(rows) == count
    with Database(path) as database:
        flags = [document.payload.get("delta", False) for document in database.documents()
                 if document.source == "_view:projected"]
    assert flags == [False] + [True] * 69
    assert sorted(simple(run(path, source, len(source), view()))) == oracle(source, len(source))
