"""Grouped reduction must equal one-group-at-a-time reduction at every limit.

The same compiled module runs twice: once as built, and once with its
``reduce_groups`` descriptor flag renamed, which leaves the guest code intact
but makes the host use separate identity/add/finalize calls. Any difference in
rows, sequences or acceptance is therefore caused by chunking or splitting.
"""
from pathlib import Path

from hypothesis import HealthCheck, given, settings, strategies as st
import os
import pytest

from foldlitedb import Database, DatabaseError, Document, View

MODULE = (Path(__file__).with_name("fixtures") / "trace_view.wasm").read_bytes()
FLAG = "reduce_groups".encode("utf-16-le")
SEPARATE = MODULE.replace(FLAG, "reduce_groupz".encode("utf-16-le"))
LONG = os.environ.get("FOLD_FUZZ") == "long"
long_only = pytest.mark.skipif(not LONG, reason="large guest states; run with FOLD_FUZZ=long")


def pair():
    grouped, separate = Database(":memory:", View(MODULE)), Database(":memory:", View(SEPARATE))
    assert grouped.stats()["descriptor"]["reduce_groups"] is True
    assert "reduce_groups" not in separate.stats()["descriptor"]
    return grouped, separate


def content(database):
    return [(row.key, row.state, row.result, row.sequence) for row in database.rows(limit=1024)]


def spread(groups, value):
    """One document per call, whose groups all differ, so misplaced rows are visible."""
    return {"emit": [[f"g{n}", [n, value]] for n in range(groups)]}


def attempt(database, payloads, tag):
    try:
        database.ingest([Document(f"{tag}-{n}", payload) for n, payload in enumerate(payloads)])
        return None
    except DatabaseError as error:
        return error


def check(batches, expect_accepted=True):
    """Run both modes in lockstep and compare with an in-order Python fold."""
    grouped, separate = pair()
    model = {}
    outcomes = []
    with grouped, separate:
        for tag, payloads in enumerate(batches):
            before = content(grouped), grouped.stats()
            errors = attempt(grouped, payloads, tag), attempt(separate, payloads, tag)
            assert (errors[0] is None) == (errors[1] is None), (tag, errors)
            outcomes.append(errors[0] is None)
            if errors[0] is not None:
                assert (content(grouped), grouped.stats()) == before
                continue
            for payload in payloads:
                for key, value in payload.get("emit", []):
                    model.setdefault(key, []).append(value)
                for n in range(payload.get("repeat", 0)):
                    model.setdefault(f"{payload['prefix']}{n}", []).append(payload["value"])
        rows = content(grouped)
        assert rows == content(separate)
        assert {row[0]: row[1] for row in rows} == model
        assert all(row[2] == {"count": len(row[1]), "last": row[1][-1]} for row in rows)
        grouped.rebuild()
        assert content(grouped) == rows
    if expect_accepted:
        assert all(outcomes), outcomes
    return outcomes


@pytest.mark.parametrize("groups", [1, 2, 31, 32, 33, 63, 64, 65, 1024])
def test_group_counts_around_the_chunk_size(groups):
    check([[spread(groups, 0.1)] * 3, [spread(groups + 1, 2)]])


def test_document_and_emission_limits_are_exact():
    one = {"repeat": 4, "prefix": "g", "value": 1}
    assert check([[one] * 1024]) == [True]
    assert check([[{}] * 1025, [one] * 1023 + [{**one, "repeat": 5}], [one] * 1024], False) == [False, False, True]


@pytest.mark.parametrize("groups,documents,rounds", [(1, 8, 14), (5, 8, 4), (32, 2, 4), (33, 2, 4)])
def test_state_growth_through_request_and_response_limits(groups, documents, rounds):
    """States grow until chunks must split by size; a lone group finally fails cleanly."""
    batch = [spread(groups, "v" * (3000 if groups < 32 else 1500))] * documents * (1 if groups < 32 else 2)
    outcomes = check([batch] * rounds, groups > 1)
    assert outcomes[0] and (groups > 1 or not outcomes[-1])


@pytest.mark.parametrize("value,documents,rounds", [
    # Decimal powers this large need big-integer parsing: few bytes, much fuel.
    pytest.param(1.2345678901234567e-300, 8, 4, id="fuel"),
    # Empty containers need the most guest memory per transported byte.
    pytest.param([[] for _ in range(64)], 8, 7, id="memory-arrays", marks=long_only),
    pytest.param([{} for _ in range(64)], 8, 7, id="memory-objects", marks=long_only),
    pytest.param(0, 128, 34, id="memory-numbers", marks=long_only),
])
def test_chunks_split_when_guest_resources_run_out(value, documents, rounds):
    check([[spread(32, value)] * documents] * rounds)


VALUES = st.one_of(st.integers(-3, 3), st.floats(allow_nan=False, allow_infinity=False),
                   st.integers(0, 9000).map(lambda size: "s" * size), st.just("reject"),
                   st.integers(1, 60).map(lambda size: [[]] * size))
PAYLOADS = st.one_of(
    st.fixed_dictionaries({"repeat": st.sampled_from([1, 2, 16, 31, 32, 33, 40, 64]),
                           "prefix": st.sampled_from(["g", "h", "é"]), "value": VALUES}),
    st.fixed_dictionaries({"emit": st.lists(st.tuples(st.sampled_from(["g0", "g1", "h3", "z"]), VALUES).map(list),
                                            max_size=5)}))


@settings(max_examples=400 if LONG else 25, deadline=None, derandomize=not LONG,
          suppress_health_check=list(HealthCheck))
@given(st.lists(st.lists(PAYLOADS, min_size=1, max_size=5), min_size=1, max_size=6))
def test_random_batches_agree_across_reduction_modes(batches):
    check(batches, False)
