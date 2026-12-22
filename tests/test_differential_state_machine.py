"""Model-based differential tests: every rule compares the database with a naive oracle.

The oracle below re-derives documents, errors, rows, key equality and collation
from the documented contract. It deliberately imports nothing from foldlitedb
except the public API under test and its exception types.

Profiles: the default is a short CI run. ``FOLD_FUZZ=long`` runs a long one;
``FOLD_FUZZ_EXAMPLES`` overrides its example count and ``FOLD_FUZZ_STATS=path``
appends the number of executed rules, so a report can state what actually ran.
"""
import atexit
from collections import Counter
import json
import math
import os
from pathlib import Path
import shutil
import tempfile
import unittest

from hypothesis import HealthCheck, Phase, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule
import pytest

from foldlitedb import (CursorExpired, Database, DatabaseError, Document, DocumentConflict,
                        OrderedFold, SourceOrderError, View)

LONG = os.environ.get("FOLD_FUZZ") == "long"
PROFILE = settings(
    max_examples=int(os.environ.get("FOLD_FUZZ_EXAMPLES", "400")) if LONG else 35,
    stateful_step_count=50 if LONG else 30,
    deadline=None,
    derandomize=not LONG,
    suppress_health_check=list(HealthCheck),
    phases=(Phase.explicit, Phase.reuse, Phase.generate, Phase.shrink),
)
EXECUTED = Counter()


@atexit.register
def _report():
    target = os.environ.get("FOLD_FUZZ_STATS")
    if target and EXECUTED:
        with open(target, "a", encoding="utf-8") as output:
            output.write(json.dumps(EXECUTED) + "\n")


# --- Oracle: plain Python over the list of accepted documents. ---------------

def plain(value):
    """JSON value -> comparable tree. 1 == 1.0, -0.0 == 0, but True != 1."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        return ("number", 0.0 if value == 0 else float(value))
    if isinstance(value, (list, tuple)):
        return ("array", tuple(plain(item) for item in value))
    return ("object", tuple(sorted((name, plain(child)) for name, child in value.items())))


def collate(key):
    if key is None:
        return (0,)
    if isinstance(key, bool):
        return (1 + key,)
    if isinstance(key, (int, float)):
        return (3, float(key))
    if isinstance(key, str):
        return (4, [ord(char) for char in key])
    if isinstance(key, (list, tuple)):
        return (5, [collate(item) for item in key])
    return (6, [([ord(char) for char in name], collate(key[name])) for name in sorted(key)])


def bad_payload(value, depth=0):
    if depth > 64:
        return True
    if isinstance(value, float):
        return not math.isfinite(value)
    if isinstance(value, int) and not isinstance(value, bool):
        return int(float(value)) != value
    if isinstance(value, list):
        return any(bad_payload(item, depth + 1) for item in value)
    if isinstance(value, dict):
        return any(bad_payload(item, depth + 1) for item in value.values())
    return False


class Rejected(Exception):
    def __init__(self, kind):
        self.kind = kind


def resolve(accepted, batch):
    """Apply identity rules in order. Return (new documents, replay count)."""
    if any(bad_payload(item["payload"]) for item in batch):
        raise Rejected(DatabaseError)
    retained, new, replayed = list(accepted), [], 0
    for item in batch:
        mine = [doc for doc in retained if doc["source"] == item["source"]]
        named = next((doc for doc in mine if doc["id"] == item["id"]), None)
        head = max((doc["position"] for doc in mine), default=-1)
        position = item["position"]
        if position is None:
            position = named["position"] if named else head + 1
        match = named or next((doc for doc in mine if doc["position"] == position), None)
        if match is not None:
            if (match["id"], match["position"]) != (item["id"], position) \
                    or plain(match["payload"]) != plain(item["payload"]):
                raise Rejected(DocumentConflict)
            replayed += 1
            continue
        if position <= head:
            raise Rejected(SourceOrderError)
        document = {**item, "position": position}
        retained.append(document)
        new.append(document)
    return new, replayed


def number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def fold(documents, emit, step, initial, finish):
    groups = {}
    for document in documents:
        if document["source"].startswith("_"):
            continue
        for key, value in emit(document["payload"]):
            slot = groups.setdefault(plain(key), [key, initial()])
            slot[1] = step(slot[1], value)
    rows = [(key, state, finish(state)) for key, state in groups.values()]
    return sorted(rows, key=lambda row: collate(row[0]))


def metrics_rows(documents):
    def emit(payload):
        if isinstance(payload, dict) and isinstance(payload.get("metric"), str) and number(payload.get("value")):
            yield payload["metric"], float(payload["value"])

    def step(state, value):
        if not state["count"]:
            return {"count": 1, "sum": 0.0 + value, "min": value, "max": value}
        total = state["sum"] + value
        if not math.isfinite(total):
            raise Rejected(DatabaseError)
        return {"count": state["count"] + 1, "sum": total,
                "min": min(state["min"], value), "max": max(state["max"], value)}
    return fold(documents, emit, step, lambda: {"count": 0},
                lambda state: {**state, "mean": state["sum"] / state["count"]})


def catalogue_rows(documents):
    def emit(payload):
        if not isinstance(payload, dict):
            return
        category, name, title = payload.get("category"), payload.get("id"), payload.get("title")
        deleted = payload.get("deleted", False)
        if isinstance(category, str) and isinstance(name, str) and isinstance(deleted, bool) \
                and (deleted or isinstance(title, str)):
            yield category, (name, None if deleted else title)

    def step(state, event):
        state = {name: title for name, title in state.items() if name != event[0]}
        if event[1] is not None:
            state[event[0]] = event[1]
        return state
    return fold(documents, emit, step, dict, lambda state: {"count": len(state), "items": state})


def emissions(payload):
    """Shared meaning of callback payloads: {"emit": [[key, value], ...]}."""
    return payload["emit"] if isinstance(payload, dict) and "emit" in payload else []


def trace_rows(documents):
    return fold(documents, emissions, lambda state, value: [*state, value], list, len)


def total_rows(documents):
    def emit(payload):
        return ((key, value) for key, value in emissions(payload) if number(value))

    def step(state, value):
        if not math.isfinite(state + float(value)):
            raise Rejected(DatabaseError)
        return state + float(value)
    return fold(documents, emit, step, lambda: 0.0, lambda state: {"total": state})


# --- Views under test. The callbacks restate the folds independently. --------

class Boom(RuntimeError):
    pass


def trip(payload, stage):
    if isinstance(payload, dict) and payload.get("boom") == stage:
        raise Boom(stage)


def callback_views():
    def traced(document):
        yield from document.payload.get("emit", ()) if isinstance(document.payload, dict) else ()

    def totals(document):
        # Raise only after yielding, from a view that is neither first nor last.
        for key, value in traced(document):
            if type(value) in (int, float):
                yield key, value
        trip(document.payload, "map")

    def tripped(document):
        if isinstance(document.payload, dict) and "boom" in document.payload:
            yield "boom", document.payload

    def step(state, value):
        trip(value, "step")
        return state + 1

    def finish(state):
        if state:
            raise Boom("finalize")
        return state

    return [
        View("trace", version="1", map=traced,
             reducer=OrderedFold([], lambda state, value: state + [value], version="1", finalize=len)),
        View("totals", version="1", map=totals,
             # Persisted state normalizes 2.0 to the integer 2. Convert back, or this
             # would be exact integer arithmetic, which is a different fold.
             reducer=OrderedFold(0.0, lambda state, value: float(state) + float(value), version="1",
                                 finalize=lambda state: {"total": state})),
        View("tripwire", version="1", map=tripped,
             reducer=OrderedFold(0, step, version="1", finalize=finish)),
    ]


# --- Generators. ---------------------------------------------------------------

NUMBERS = st.one_of(
    st.integers(-20, 20),
    st.sampled_from([0.1, 0.2, 0.3, -0.0, 1.0, 1e16, 1e21, 1e22, 1e-7, 5e-324, 1e308, -1e308,
                     2**53, 2**53 + 2, -(2**53), 2**64, 2**53 - 1]),
    st.floats(allow_nan=False, allow_infinity=False),
)
TEXT = st.one_of(st.sampled_from(["a", "ab", "abc", "b", "", "é", "\ue000", "\U0001f680", "\uffff", "1", "\"\\\n"]),
                 st.text(st.characters(exclude_categories=["Cs"]), max_size=4))
KEYS = st.recursive(
    st.one_of(st.none(), st.booleans(), NUMBERS, TEXT),
    lambda inner: st.one_of(st.lists(inner, max_size=3),
                            st.dictionaries(st.sampled_from(["a", "b", "\ue000", "\U0001f680"]), inner, max_size=2)),
    max_leaves=4)
HOT_KEYS = st.sampled_from([1, 1.0, True, "a", "ab", ["a"], ["a", 1], ["a", True], ["ab"], {"a": 1}, {"a": 1.0}, None])
NESTED = []
for _ in range(64):
    NESTED = [NESTED]
INVALID = st.sampled_from([float("nan"), float("-inf"), 2**53 + 1, 2**70 + 1, [NESTED]])

METRICS = st.one_of(
    st.fixed_dictionaries({"metric": TEXT, "value": NUMBERS}),
    st.fixed_dictionaries({"metric": st.sampled_from(["a", "b"]), "value": NUMBERS}),
    st.fixed_dictionaries({"metric": KEYS, "value": KEYS}), KEYS)
CATALOGUE = st.one_of(
    st.fixed_dictionaries({"category": st.sampled_from(["a", "ab", "b"]), "id": TEXT, "title": TEXT},
                          optional={"deleted": st.booleans()}),
    st.fixed_dictionaries({"category": KEYS, "id": KEYS, "title": KEYS, "deleted": KEYS}), KEYS)
CALLBACKS = st.one_of(
    st.fixed_dictionaries({"emit": st.lists(st.tuples(st.one_of(HOT_KEYS, KEYS), KEYS).map(list), max_size=4)}),
    st.fixed_dictionaries({"emit": st.lists(st.tuples(HOT_KEYS, NUMBERS).map(list), min_size=1, max_size=4)}),
    KEYS)
SOURCES = st.sampled_from(["east", "west", "east", "_internal"])


class Machine(RuleBasedStateMachine):
    payloads = METRICS
    oracles = {None: metrics_rows}
    boom = st.none()

    def views(self):
        return [View.bundled("metrics")]

    @initialize()
    def begin(self):
        self.directory = Path(tempfile.mkdtemp(prefix="fold-model-"))
        self.path = self.directory / "model.fold"
        self.accepted, self.snapshots, self.expired = [], [], []
        self.database = None
        self.log = b""  # Bytes at the last close; the log may only ever grow.
        self.saved = False  # Does a valid checkpoint of this generation exist on disk?
        self.open()

    def open(self):
        first, *rest = self.views()
        self.database = Database(self.path, first)
        for view in rest:
            self.database.register(view)

    def teardown(self):
        if getattr(self, "database", None) is not None:
            self.database.close()
            try:
                self.closed_log()
            finally:
                shutil.rmtree(self.directory)

    def closed_log(self):
        """Check the log while no handle is open: Windows locks forbid it earlier."""
        log = self.path.read_bytes()
        assert log.startswith(self.log), "previously closed log bytes changed"
        self.log = log
        return log

    # Reading helpers -----------------------------------------------------------

    def expected(self, name, documents=None):
        return [tuple(map(plain, row)) for row in self.oracles[name](
            self.accepted if documents is None else documents)]

    def read(self, name, limit, cursor=None, **selector):
        rows, after = [], None
        while True:
            page = self.database.query(view=name, limit=limit, cursor=cursor, after=after, **selector)
            assert len(page.rows) <= limit
            rows += page.rows
            if page.complete:
                return rows
            cursor, after = page.cursor, page.after

    @staticmethod
    def simple(rows):
        return [(plain(row.key), plain(row.state), plain(row.result)) for row in rows]

    def evidence(self):
        stats = self.database.stats()
        raw = self.path.read_bytes() if os.name != "nt" else None
        rows = {name: self.read(name, 1024) for name in self.oracles}
        return stats, raw, rows, [self.database.query(view=name).cursor for name in self.oracles]

    # Writes --------------------------------------------------------------------

    # Three rules rather than one flag: writes should outnumber any single read,
    # and most should commit so that later rules have deep histories to disturb.
    @rule(data=st.data())
    def ingest(self, data):
        self.write(data, ["new", "new", "twin", "retry", "retry-unplaced"])

    @rule(data=st.data())
    def ingest_more(self, data):
        self.write(data, ["new", "new", "new", "twin", "retry"])

    @rule(data=st.data())
    def ingest_mixed(self, data):
        self.write(data, ["new"] * 6 + ["retry", "retry-unplaced", "changed", "moved", "renamed", "stale"],
                   faults=True)

    # Otherwise-valid batches: in ingest_mixed most failing callbacks are hidden
    # behind a conflict that rejects the batch before any view runs.
    @rule(data=st.data())
    def ingest_with_failing_view(self, data):
        self.write(data, ["new", "new", "new", "retry"], boom=data.draw(self.boom))

    def write(self, data, choices, faults=False, boom=None):
        EXECUTED["ingest"] += 1
        batch = []
        heads = {}
        for doc in self.accepted:
            heads[doc["source"]] = doc["position"]
        known = list(self.accepted)
        for _ in range(data.draw(st.integers(1, 6))):
            kind = data.draw(st.sampled_from(choices if known else ["new"]))
            if kind in ("new", "twin"):
                source = data.draw(SOURCES)
                position = data.draw(st.one_of(st.none(), st.integers(1, 3)))
                place = heads.get(source, -1) + (position or 1)
                item = {"id": f"d{len(known)}", "source": source,
                        # A twin repeats a payload under a new identity: it must count again.
                        "payload": data.draw(st.sampled_from(known))["payload"] if kind == "twin" and known
                        else data.draw(self.payloads),
                        "position": None if position is None else place}
                heads[source] = place
                known.append({**item, "position": place})
            else:
                item = dict(data.draw(st.sampled_from(known)))
                if kind == "retry-unplaced":
                    item["position"] = None
                elif kind == "changed":
                    item["payload"] = {"changed": item["payload"]}
                elif kind == "moved":
                    item["position"] += 1
                elif kind == "renamed":
                    item["id"] += "-renamed"
                elif kind == "stale":
                    item.update(id=item["id"] + "-stale", position=max(0, item["position"] - 1))
            batch.append(item)
        fault = data.draw(st.integers(0, 5)) if faults else None
        if fault == 0:
            batch.insert(data.draw(st.integers(0, len(batch))),
                         {"id": "invalid", "source": "east", "position": None, "payload": data.draw(INVALID)})
        if fault in (1, 2):
            boom = data.draw(self.boom)
        if boom:
            # An unplaced record of an otherwise unused source is valid anywhere.
            batch.insert(data.draw(st.integers(0, len(batch))),
                         {"id": f"d{len(known)}", "source": "failing", "position": None,
                          "payload": {"emit": [["a", 1]], "boom": boom}})
        self.submit(batch, boom)

    def submit(self, batch, boom=None):
        try:
            new, replayed = resolve(self.accepted, batch)
            # Views run in registration order: this map failure precedes the
            # reducers that could overflow, and the other failures follow them.
            error = Boom if boom == "map" else None
            if error is None:
                for oracle in self.oracles.values():
                    oracle(self.accepted + new)
                error = Boom if boom else None
        except Rejected as rejected:
            error = rejected.kind
        documents = [Document(**item) for item in batch]
        if error is not None:
            EXECUTED["rejected"] += 1
            if error is Boom:
                EXECUTED["callback-failure"] += 1
            before = self.evidence()
            with pytest.raises(Exception) as caught:
                self.database.ingest(documents)
            assert type(caught.value) is error, (caught.value, batch)
            assert self.evidence() == before
            return
        cursor = self.database.stats()["cursor"]
        outcome = self.database.ingest(documents)
        assert (outcome.inserted, outcome.replayed) == (len(new), replayed)
        self.accepted += new
        if not new:
            assert self.database.stats()["cursor"] == cursor

    # Lifecycle -----------------------------------------------------------------

    def expire(self):
        self.expired += self.snapshots[-3:]
        self.snapshots.clear()

    @rule()
    def checkpoint(self):
        EXECUTED["checkpoint"] += 1
        log = self.database.stats()["log"]
        self.database.checkpoint()
        assert self.database.stats()["log"] == log
        self.saved = True

    @rule()
    def rebuild(self):
        EXECUTED["rebuild"] += 1
        self.database.rebuild()
        self.saved = True
        self.expire()

    @rule(how=st.sampled_from(["warm", "warm", "abandon", "cold", "truncated", "flipped"]), where=st.floats(0, 1))
    def reopen(self, how, where):
        EXECUTED["reopen-" + how] += 1
        cache = Path(str(self.path) + ".cache")
        cursors = [self.database.query(view=name).cursor for name in self.oracles]
        if how == "abandon":  # Process exit: no final checkpoint.
            self.database._close_without_checkpoint()
        else:
            self.database.close()
            self.saved = True
        log = self.closed_log()
        if how in ("cold", "truncated", "flipped"):
            raw = bytearray(cache.read_bytes())
            at = int(where * (len(raw) - 1))
            if how == "cold":
                cache.unlink()
            elif how == "truncated":
                cache.write_bytes(raw[:at])
            else:
                raw[at] ^= 1
                cache.write_bytes(raw)
        self.open()
        assert self.path.stat().st_size == len(log)
        if os.name != "nt":  # Elsewhere check now; on Windows, at the next close.
            assert self.path.read_bytes() == log
        if how in ("cold", "truncated", "flipped"):
            self.saved = False
        assert self.database.stats()["cache"]["status"] == "loaded" or not self.saved
        if self.saved:
            assert [self.database.query(view=name).cursor for name in self.oracles] == cursors
        else:
            self.expire()

    @rule(sizes=st.lists(st.integers(1, 7), min_size=1, max_size=4))
    def reingest_with_other_boundaries(self, sizes):
        EXECUTED["reingest"] += 1
        exported = list(self.database.documents(limit=3))
        first, *rest = self.views()
        with Database(":memory:", first) as other:
            for view in rest:
                other.register(view)
            at = turn = 0
            while at < len(exported):
                size = sizes[turn % len(sizes)]
                other.ingest(exported[at:at + size])
                at, turn = at + size, turn + 1
            for name in self.oracles:
                assert self.simple(other.rows(view=name)) == self.expected(name)

    # Reads ---------------------------------------------------------------------

    @rule(limit=st.integers(1, 5), data=st.data())
    def select(self, limit, data):
        EXECUTED["select"] += 1
        name = data.draw(st.sampled_from(list(self.oracles)))
        rows = self.expected(name)
        live = [row.key for row in self.read(name, 1024)]
        assert [plain(key) for key in live] == [row[0] for row in rows]
        pick = st.one_of(KEYS, HOT_KEYS, *([st.sampled_from(live)] if live else []))
        kind = data.draw(st.sampled_from(["key", "range", "prefix", "prefix"]))
        if kind == "key":
            key = data.draw(pick)
            selector, chosen = {"key": key}, lambda item: plain(item) == plain(key)
        elif kind == "range":
            selector = {"inclusive_start": data.draw(st.booleans()), "inclusive_end": data.draw(st.booleans())}
            for bound in data.draw(st.sampled_from([("start_key",), ("end_key",), ("start_key", "end_key")])):
                selector[bound] = data.draw(pick)

            def chosen(item):
                order = collate(item)
                if "start_key" in selector:
                    low = collate(selector["start_key"])
                    if order < low or (order == low and not selector["inclusive_start"]):
                        return False
                if "end_key" in selector:
                    high = collate(selector["end_key"])
                    if order > high or (order == high and not selector["inclusive_end"]):
                        return False
                return True
        else:
            whole = data.draw(pick.filter(lambda key: isinstance(key, (str, list))))
            prefix = whole[:data.draw(st.integers(0, len(whole)))]
            selector = {"prefix": prefix}

            def chosen(item):
                return type(item) is type(prefix) and len(item) >= len(prefix) \
                    and plain(item[:len(prefix)]) == plain(prefix)
        wanted = [row for key, row in zip(live, rows, strict=True) if chosen(key)]
        assert self.simple(self.read(name, limit, **selector)) == wanted, selector
        if name is None:
            self.follow(limit, selector, chosen)

    def follow(self, limit, selector, chosen):
        """filtered_changes(selector) == changes() restricted to the selector."""
        full, since = [], 0
        while True:
            page = self.database.changes(since=since, limit=1024)
            full += page.rows
            since = page.cursor
            if page.complete:
                break
        rows, since = [], 0
        while True:
            page = self.database.filtered_changes(since=since, limit=limit, scan_limit=limit + 1, **selector)
            assert len(page.rows) <= limit and page.scanned <= limit + 1
            rows += page.rows
            since = page.cursor
            if page.complete:
                break
        assert rows == [row for row in full if chosen(row.key)]

    @rule(limit=st.integers(1, 4))
    @precondition(lambda self: None in self.oracles)
    def replay_changes(self, limit):
        EXECUTED["changes"] += 1
        latest, since, last = {}, 0, 0
        while True:
            page = self.database.changes(since=since, limit=limit)
            for row in page.rows:
                assert row.sequence > last
                last = row.sequence
                latest[plain(row.key)] = row
            since = page.cursor
            if page.complete:
                break
        assert since == self.database.stats()["cursor"]
        assert sorted(latest.values(), key=lambda row: collate(row.key)) == self.read(None, 1024)

    @rule()
    def remember(self):
        EXECUTED["snapshot"] += 1
        self.snapshots.append(({name: self.database.query(view=name).cursor for name in self.oracles},
                               len(self.accepted)))

    @rule(limit=st.integers(1, 4), data=st.data())
    @precondition(lambda self: self.snapshots or self.expired)
    def revisit(self, limit, data):
        EXECUTED["revisit"] += 1
        if self.snapshots:
            cursors, length = data.draw(st.sampled_from(self.snapshots))
            for name, cursor in cursors.items():
                assert self.simple(self.read(name, limit, cursor)) == self.expected(name, self.accepted[:length])
        if self.expired:
            cursors, _ = data.draw(st.sampled_from(self.expired))
            for name, cursor in cursors.items():
                with pytest.raises(CursorExpired):
                    self.database.query(view=name, cursor=cursor)

    @invariant()
    def agrees_with_oracle(self):
        if getattr(self, "database", None) is None:
            return
        for name in self.oracles:
            assert self.simple(self.read(name, 1024)) == self.expected(name)
        retained = list(self.database.documents(limit=1024))
        assert [(doc.id, doc.source, doc.position, plain(doc.payload)) for doc in retained] \
            == [(doc["id"], doc["source"], doc["position"], plain(doc["payload"])) for doc in self.accepted]


class CatalogueMachine(Machine):
    payloads = CATALOGUE
    oracles = {None: catalogue_rows}

    def views(self):
        return [View.bundled("catalogue")]


class CallbackMachine(Machine):
    """Several registered views; the middle or last one may raise mid-batch."""
    payloads = CALLBACKS
    oracles = {"trace": trace_rows, "totals": total_rows, "tripwire": lambda documents: []}
    boom = st.sampled_from(["map", "step", "finalize"])

    def views(self):
        return callback_views()


Machine.TestCase.settings = CatalogueMachine.TestCase.settings = CallbackMachine.TestCase.settings = PROFILE
TestMetricsModel = Machine.TestCase
TestCatalogueModel = CatalogueMachine.TestCase


def test_callback_model_and_that_failures_reach_the_views():
    """The guard matters: a rejected batch proves nothing unless a view ran."""
    before = EXECUTED["callback-failure"]
    machine = unittest.TestResult()
    CallbackMachine.TestCase("runTest").run(machine)
    assert machine.wasSuccessful(), machine.failures + machine.errors
    assert EXECUTED["callback-failure"] - before >= 20
