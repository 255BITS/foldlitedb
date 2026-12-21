"""The same module and documents must behave identically in both hosts.

Native Python generates each history, records what happened, and the browser
worker replays it. Rows, states, results, sequences, change feeds, document
order and error types are compared exactly; message text is host-specific.
"""
import base64
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import random
import threading

import pytest

from foldlitedb import Database, DatabaseError, View, portable_assets

playwright = pytest.importorskip("playwright.sync_api")

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
HISTORIES = int(os.environ.get("FOLD_FUZZ_BROWSER", "600" if os.environ.get("FOLD_FUZZ") == "long" else "80"))

RUN = """async ({module, manifest, histories}) => {
  const {BrowserDatabase} = await import('/portable/client.js');
  const bytes = Uint8Array.from(atob(module), char => char.charCodeAt(0));
  const spec = JSON.parse(manifest), results = [];
  // JSON text crosses the page boundary: structured arguments lose -0 and __proto__.
  for (const history of JSON.parse(histories)) {
    const db = await BrowserDatabase.connect({bytes, spec}), steps = [];
    try {
      for (const request of history) {
        const {epoch, cursor} = {epoch: null, ...await db.stats()};
        try {
          const reply = await db.request(request);
          const {cursor: _, ...visible} = reply; delete visible.after;
          steps.push({ok: visible});
        } catch (error) { steps.push({error: error.code, message: error.message}); }
      }
      if (!(await db.replay()).equivalent) steps.push({error: 'replay diverged'});
    } finally { db.close(); }
    results.push(steps);
  }
  return JSON.stringify(results);
}"""


@pytest.fixture(scope="module")
def page(tmp_path_factory):
    root = tmp_path_factory.mktemp("differential")
    (root / "portable").mkdir()
    (root / "index.html").write_text("<!doctype html><title>differential</title>")
    for resource in portable_assets().iterdir():
        if resource.is_file():
            (root / "portable" / resource.name).write_bytes(resource.read_bytes())

    class Quiet(SimpleHTTPRequestHandler):
        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), partial(Quiet, directory=str(root)))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as driver:
            browser = driver.chromium.launch()
            page = browser.new_page()
            page.goto(f"http://127.0.0.1:{server.server_port}/index.html")
            yield page
            browser.close()
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def comparable(value):
    """JSON tree in which 1 == 1.0 and -0.0 == 0, but true != 1."""
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value if not isinstance(value, bool) else ("bool", value)
    if isinstance(value, (int, float)):
        return ("number", 0.0 if value == 0 else float(value))
    if isinstance(value, list):
        return [comparable(item) for item in value]
    return {name: comparable(item) for name, item in value.items()}


def native(view, history):
    steps = []
    with Database(":memory:", view) as database:
        for request in history:
            try:
                reply = database._call(request)
                steps.append({"ok": {name: value for name, value in reply.items() if name not in ("cursor", "after")}})
            except DatabaseError as error:
                steps.append({"error": type(error).__name__, "message": str(error)})
    return steps


def compare(page, module, manifest, histories):
    actual = json.loads(page.evaluate(RUN, {
        "module": base64.b64encode(module).decode(), "manifest": manifest, "histories": json.dumps(histories)}))
    view = View(module)
    for history, browser in zip(histories, actual, strict=True):
        expected = native(view, history)
        for index, (left, right) in enumerate(zip(expected, browser, strict=False)):
            same = left.get("error") == right.get("error") if "error" in left or "error" in right \
                else comparable(left["ok"]) == comparable(right["ok"])
            assert same, f"step {index} {json.dumps(history[index])[:600]}\nnative  {str(left)[:900]}\n" \
                         f"browser {str(right)[:900]}"
        assert len(expected) == len(browser), browser[-1]
    return actual


def assets(name):
    if name == "trace":
        return (FIXTURES / "trace_view.wasm").read_bytes(), (FIXTURES / "trace_view.json").read_text()
    root = portable_assets()
    return root.joinpath(name + ".wasm").read_bytes(), root.joinpath(name + ".json").read_text()


NUMBERS = [0, -0.0, 1, 1.0, -1, 0.1, 0.2, 0.3, 1e-7, 1e16, 1e21, 1e22, 1.5e300, -1e308, 1e308, 5e-324,
           2**53, 2**53 - 1, 2**64, 123456789012345680000.0, 1e18 + 128]
STRINGS = ["a", "ab", "b", "", "A", "é", "e\u0301", "\ue000", "\uffff", "\U0001f680", "1", "10", "2", "\x00",
           "\u2028", "\"\\/\b\n", "__proto__", "constructor", "toString"]


def number(rng):
    if rng.random() < .7:
        return rng.choice(NUMBERS)
    while True:
        value = rng.choice([rng.uniform(-5, 5), math.ldexp(rng.uniform(-1, 1), rng.randint(-1070, 1023))])
        if math.isfinite(value):
            return value


def key(rng, depth=0):
    kind = rng.randrange(8 if depth < 3 else 5)
    if kind == 0:
        return rng.choice([None, True, False])
    if kind in (1, 2):
        return number(rng)
    if kind in (3, 4):
        return rng.choice(STRINGS)
    if kind in (5, 6):
        return [key(rng, depth + 1) for _ in range(rng.randrange(3))]
    return {rng.choice(STRINGS): key(rng, depth + 1) for _ in range(rng.randrange(4))}


def payload(rng, name):
    if rng.random() < .08:
        return key(rng)
    if name == "metrics":
        return {"metric": rng.choice(STRINGS), "value": number(rng) if rng.random() < .9 else key(rng)}
    if name == "catalogue":
        return {"category": rng.choice(STRINGS[:4]), "id": rng.choice(STRINGS), "title": rng.choice(STRINGS),
                **({"deleted": rng.random() < .5} if rng.random() < .4 else {})}
    if rng.random() < .1:
        return {"repeat": rng.choice([31, 32, 33, 65]), "prefix": rng.choice(STRINGS), "value": key(rng)}
    value = "reject" if rng.random() < .02 else key(rng)
    return {"emit": [[key(rng), value] for _ in range(rng.randrange(4))]}


def selector(rng, known):
    def pick():
        return rng.choice(known) if known and rng.random() < .7 else key(rng)
    kind = rng.randrange(3)
    if kind == 0:
        return {"key": pick()}
    if kind == 1:
        bounds = rng.choice([("start_key",), ("end_key",), ("start_key", "end_key")])
        return {**{bound: pick() for bound in bounds}, "inclusive_start": rng.random() < .5,
                "inclusive_end": rng.random() < .5}
    whole = pick()
    if not isinstance(whole, (str, list)):
        whole = rng.choice(["", []])
    return {"prefix": whole[:rng.randint(0, len(whole))]}


def history(rng, name):
    """Requests with deliberately mixed new, retried, conflicting and invalid records."""
    requests, retained, heads, serial = [], [], {}, 0
    for _ in range(rng.randint(3, 9)):
        batch = []
        for _ in range(rng.randint(0, 5)):
            action = rng.random()
            if retained and action < .3:
                record = dict(rng.choice(retained))
                change = rng.randrange(12)
                if change == 0:
                    record["payload"] = {"changed": True}
                elif change == 1:
                    record["position"] += 1
                elif change == 2:
                    record["id"] += "!"
                elif change in (3, 4):
                    del record["position"]
                elif change == 5:
                    record.update(id=record["id"] + "?", position=max(0, record["position"] - 1))
            else:
                source = rng.choice(["s", "s", "t", "_meta", "default"])
                position = heads.get(source, -1) + rng.choice([1, 1, 2])
                record = {"id": f"d{serial}", "source": source, "position": position, "payload": payload(rng, name)}
                serial += 1
                heads[source] = position
                retained.append(record)
                if rng.random() < .03:
                    record = {**record, **rng.choice([{"position": -1}, {"position": 1.5}, {"position": None}, {"id": ""},
                                                      {"id": None}, {"source": ""}, {"source": None}, {"id": 7},
                                                      {"position": "0"}, {"source": "x" * 4097}, {"id": "é" * 2049}])}
            batch.append(record)
        requests.append({"op": "ingest", "documents": batch})
        # A rejected batch must not change what follows; keep offering its records.
        keys = [emitted[0] for record in retained for emitted in
                (record["payload"].get("emit", []) if isinstance(record["payload"], dict) else [])] or STRINGS
        requests.append({"op": "query", "limit": 1024})
        requests.append({"op": "query", "limit": rng.choice([1, 3, 1024]), **selector(rng, keys)})
        requests.append({"op": "filtered_changes", "since": 0, "limit": rng.choice([1, 3, 1024]),
                         "scan_limit": rng.choice([1, 5, 1024]), **selector(rng, keys)})
    requests.append({"op": "changes", "since": 0, "limit": rng.choice([1, 7, 1024])})
    requests.append({"op": "documents", "limit": rng.choice([1, 7, 1024])})
    return requests


@pytest.mark.parametrize("name", ["metrics", "catalogue", "trace"])
def test_random_histories_match_native(page, name):
    seed = int(os.environ.get("FOLD_FUZZ_SEED", "20261221"))
    module, manifest = assets(name)
    for start in range(0, HISTORIES, 40):
        histories = [history(random.Random(f"{seed}-{name}-{start + n}"), name) for n in range(min(40, HISTORIES - start))]
        compare(page, module, manifest, histories)


def test_shared_conformance_histories(page):
    """The fixture's rows come from the test oracle, so agreeing hosts can still both be wrong."""
    fixture = json.loads((FIXTURES / "portable_conformance.json").read_text(encoding="utf-8"))
    for case in fixture["histories"]:
        module, manifest = assets(case["module"])
        requests = [step["request"] for step in case["steps"]]
        browser, = compare(page, module, manifest, [requests])
        for host in (native(View(module), requests), browser):
            for step, actual in zip(case["steps"], host, strict=True):
                label = case["name"], step["request"], str(actual)[:500]
                if "error" in step:
                    assert actual.get("error") == step["error"], label
                elif "reply" in step:
                    assert {name: actual["ok"][name] for name in step["reply"]} == step["reply"], label
                else:
                    rows = [[row["key"], row["state"]] for row in actual["ok"]["rows"]]
                    assert comparable(rows) == comparable(step["rows"]), label


def test_documents_near_the_request_limit_never_diverge_silently(page):
    """The hosts measure this limit differently, so one may refuse; rows may not differ.

    JavaScript spells 1e16 with 17 digits, and the browser also bounds reserved
    documents that native never sends to the module.
    """
    module, manifest = assets("metrics")
    accepted = {"native": 0, "browser": 0}
    for value in (7, 0.1, 1e16, 1e22):
        for size in (259_000, 260_400, 261_000, 262_000, 262_144):
            for source in ("s", "_meta"):
                document = {"metric": "m", "value": 1, "list": [value] * 200}
                document["pad"] = "x" * (size - len(json.dumps(document, separators=(",", ":"))) - 9)
                history = [{"op": "ingest", "documents": [{"id": "d", "source": source, "position": 0,
                                                             "payload": document}]}, {"op": "query", "limit": 10}]
                browser = json.loads(page.evaluate(RUN, {"module": base64.b64encode(module).decode(),
                                                         "manifest": manifest, "histories": json.dumps([history])}))[0]
                expected = native(View(module), history)
                for name, steps in (("native", expected), ("browser", browser)):
                    if "error" in steps[0]:
                        assert "exceeds" in steps[0]["message"] and steps[1]["ok"]["rows"] == []
                    else:
                        accepted[name] += 1
                if "error" not in expected[0] and "error" not in browser[0]:
                    assert comparable(expected[1]) == comparable(browser[1])
    assert accepted["native"] and accepted["browser"]
