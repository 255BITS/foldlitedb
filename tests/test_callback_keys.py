"""Key values survive selector copying and callback generator resumption."""
from enum import Enum

import pytest

from foldlitedb import Database, OrderedFold, View


class Metric(str, Enum):
    A = "a"


@pytest.mark.parametrize("selector", [
    {"key": Metric.A},
    {"prefix": Metric.A},
    {"start_key": Metric.A, "end_key": Metric.A},
], ids=["exact", "prefix", "range"])
def test_string_enum_selectors_use_string_contents(selector):
    with Database(":memory:") as db:
        db.add_many([{"metric": Metric.A, "value": 1}, {"metric": "Metric.A", "value": 99}])
        expected = db.query(key="a").rows
        assert expected[0].result["sum"] == 1
        assert db.query(**selector).rows == tuple(db.rows(**selector)) == expected


def totals(mapper):
    return View("totals", map=mapper, reducer=OrderedFold(0, lambda s, v: s + v, version="1"))


def test_callback_preserves_string_enum_in_object_names_and_values():
    key = [{"a": "a"}]
    selector = [{Metric.A: Metric.A}]
    with Database(":memory:", totals(lambda doc: [(doc.payload, 1)])) as db:
        db.add(key)
        expected = db.query().rows
        assert expected[0].key == key
        assert db.query(key=selector).rows == tuple(db.rows(key=selector)) == expected


@pytest.mark.parametrize("wrap", [
    lambda value: value,
    lambda value: {"nested": {"key": value}},
], ids=["list", "nested-dict"])
def test_callback_snapshots_mutable_key_at_each_yield(wrap):
    def mapper(document):
        value = ["a"]
        key = wrap(value)
        yield key, 1
        value[0] = "b"
        yield key, 2
        value.clear()

    with Database(":memory:", totals(mapper)) as db:
        db.add(None)
        expected = [(wrap(["a"]), 1), (wrap(["b"]), 2)]
        assert [(row.key, row.result) for row in db.rows()] == expected
        db.rebuild()
        assert [(row.key, row.result) for row in db.rows()] == expected


def test_callback_snapshots_key_before_reducer_preparation():
    class PreparingFold(OrderedFold):
        positioned = False

        def prepare(self, contribution, document, ordinal):
            document.payload["key"].clear()
            return contribution

    view = View("totals", map=lambda doc: [(doc.payload["key"], 1)],
                reducer=PreparingFold(0, lambda s, v: s + v, version="1"))
    with Database(":memory:", view) as db:
        db.add({"key": ["a"]})
        assert db.query().rows[0].key == ["a"]
