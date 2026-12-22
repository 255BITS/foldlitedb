"""Real Chromium gate for portable view execution, native parity, and the demo."""
from functools import partial
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import shutil
import subprocess
import sys
import threading

import pytest
from playwright.sync_api import expect, sync_playwright

from foldlitedb import Document, PortableDatabase, PortableView
from foldlitedb.portable import portable_assets

pytestmark = pytest.mark.browser


def test_map_preview_exposes_filtered_documents_without_retaining_them(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect({name:'catalogue'});
      const bad = {category:'books',id:'atlas',name:'Wrong adapter field'};
      const good = {category:'books',id:'atlas',title:'Field Guide'};
      try {
        const before = await db.stats();
        const filtered = await db.preview(bad), emitted = await db.preview(good);
        const after = await db.stats();
        await db.add(good,{id:'delivery-1'});
        return {before,after,filtered,emitted,documents:await db.export(),rows:await db.rows()};
      } finally {db.close();}
    }""")
    assert result["filtered"] == []
    assert result["emitted"] == [{"key": "books", "value": {"id": "atlas", "title": "Field Guide", "deleted": False}}]
    assert result["before"] == result["after"]
    assert len(result["documents"]) == 1
    assert result["documents"][0]["position"] == 0
    assert result["rows"][0]["result"] == {"count": 1, "items": {"atlas": "Field Guide"}}
    with PortableDatabase(":memory:", PortableView.bundled("catalogue")) as native:
        before = native.stats()
        assert native.preview({"category": "books", "id": "atlas", "name": "Wrong adapter field"}) == result["filtered"]
        assert native.preview({"category": "books", "id": "atlas", "title": "Field Guide"}) == result["emitted"]
        assert native.stats() == before


def test_browser_errors_have_stable_types_codes_and_recovery_guidance(portable_page):
    result = portable_page.evaluate("""async () => {
      const api = await import('./portable/client.js');
      const {BrowserDatabase,DatabaseError,DocumentConflict,SourceOrderError,CursorExpired} = api;
      const db = await BrowserDatabase.connect(), other = await BrowserDatabase.connect();
      const errors=[];
      async function failure(run, Type) {
        try {await run();throw new Error('expected a rejection');}
        catch(error) {
          errors.push({typed:error instanceof Type,base:error instanceof DatabaseError,
            name:error.name,code:error.code,message:error.message});
        }
      }
      try {
        await db.add({metric:'x',value:2},{id:'delivery-1',source:'events',position:2});
        const before=await db.stats();
        await failure(()=>db.add({metric:'x',value:3},{id:'delivery-1',source:'events'}),DocumentConflict);
        await failure(()=>db.add({metric:'x',value:3},{id:'older',source:'events',position:1}),SourceOrderError);
        const foreign=(await other.stats()).cursor;
        await failure(()=>db.changes(foreign),CursorExpired);
        await failure(()=>db.add({metric:'x',value:NaN}),DatabaseError);
        const after=await db.stats();
        db.close();
        await failure(()=>db.stats(),DatabaseError);
        return {errors,before,after};
      } finally {db.close();other.close();}
    }""")
    expected = ["DocumentConflict", "SourceOrderError", "CursorExpired", "DatabaseError", "DatabaseError"]
    assert [item["name"] for item in result["errors"]] == expected
    assert [item["code"] for item in result["errors"]] == expected
    assert all(item["typed"] and item["base"] for item in result["errors"])
    assert "DocumentConflict:" in result["errors"][0]["message"]
    assert "fresh snapshot" in result["errors"][2]["message"]
    assert result["before"] == result["after"]


@pytest.fixture(scope="module")
def portable_page(tmp_path_factory):
    root = tmp_path_factory.mktemp("portable-browser") / "site"
    repository = Path(__file__).resolve().parents[2]
    subprocess.run([sys.executable, str(repository / "scripts/build_docs.py"), "--output", str(root)], check=True, capture_output=True)
    # Exercise the installed package's portable assets, including worker imports.
    shutil.rmtree(root / "portable")
    (root / "portable").mkdir()
    for resource in portable_assets().iterdir():
        if resource.is_file():
            (root / "portable" / resource.name).write_bytes(resource.read_bytes())
    (root / "portable" / "metrics.v1.json").write_bytes((root / "portable" / "metrics.json").read_bytes())
    tampered = root / "portable" / "tampered"
    tampered.mkdir()
    (tampered / "metrics.json").write_bytes((root / "portable" / "metrics.json").read_bytes())
    binary = bytearray((root / "portable" / "metrics.wasm").read_bytes())
    binary[-1] ^= 1
    (tampered / "metrics.wasm").write_bytes(binary)

    class QuietHandler(SimpleHTTPRequestHandler):
        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), partial(QuietHandler, directory=str(root)))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            page = browser.new_page(accept_downloads=True)
            page.goto(f"http://127.0.0.1:{server.server_port}/playground.html")
            page.wait_for_function("window.foldliteDemo?.ready && document.getElementById('document-count').textContent === '12'")
            yield page
            browser.close()
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def test_browser_batches_match_native_wasm_state_sequences_and_replay(portable_page, tmp_path):
    batches = [
        [
            {"id": "a", "source": "events", "position": 0, "payload": {"metric": "latency", "value": 42}},
            {"id": "b", "source": "events", "position": 2, "payload": {"metric": "latency", "value": 12.5}},
            {"id": "a", "source": "other", "position": 0, "payload": {"metric": "\ue000", "value": -3}},
            {"id": "c", "source": "events", "position": 3, "payload": {"metric": "\U0001f680", "value": 1e-7}},
        ],
        [
            {"id": "d", "source": "events", "position": 4, "payload": {"metric": "latency", "value": 8}},
            {"id": "e", "source": "events", "position": 5, "payload": {"metric": "ignored", "value": "nope"}},
            {"id": "f", "source": "events", "position": 6, "payload": {"metric": "\U0001f680", "value": -0.0000001}},
        ],
    ]
    with PortableDatabase(tmp_path / "native.db", PortableView.bundled()) as native:
        native_initial = native.stats()["cursor"]
        first = native._call({"op": "ingest", "documents": batches[0]})
        snapshot = native.query(limit=1)
        native._call({"op": "ingest", "documents": batches[1]})
        expected = native._call({"op": "query", "limit": 1024})["rows"]
        old_rows = list(snapshot.rows)
        while not snapshot.complete:
            snapshot = native.query(limit=1, cursor=snapshot.cursor, after=snapshot.after)
            old_rows.extend(snapshot.rows)
        expected_old = [{"key": row.key, "state": row.state, "result": row.result, "sequence": row.sequence} for row in old_rows]
        native_changes = native.changes(since=native_initial, limit=1024)
        expected_changes = [{"key": row.key, "state": row.state, "result": row.result, "sequence": row.sequence} for row in native_changes.rows]

    result = portable_page.evaluate("""async batches => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect();
      try {
        const initial = (await db.stats()).cursor;
        const first = await db.ingest(batches[0]);
        let snapshot = await db.query({limit:1});
        const oldRows = [...snapshot.rows];
        await db.ingest(batches[1]);
        while (!snapshot.complete) {
          snapshot = await db.query({limit:1,cursor:snapshot.cursor,after:snapshot.after});
          oldRows.push(...snapshot.rows);
        }
        const changes = []; let page = await db.changes(initial,{limit:1});
        changes.push(...page.rows);
        while (!page.complete) { page = await db.changes(page.cursor,{limit:1}); changes.push(...page.rows); }
        return {first,rows:await db.rows(),oldRows,changes,replay:await db.replay(),stats:await db.stats(),documents:await db.export()};
      } finally {db.close();}
    }""", batches)
    assert result["rows"] == expected
    assert result["oldRows"] == expected_old
    assert result["changes"] == expected_changes
    assert {key: value for key, value in result["first"].items() if key != "cursor"} == {key: value for key, value in first.items() if key != "cursor"}
    assert result["first"]["cursor"].endswith(f":{PortableView.bundled().sha256}:7")
    assert result["replay"]["equivalent"] is True
    assert result["stats"]["memory_bytes"] <= 16 * 1024 * 1024
    assert result["stats"]["module_sha256"] == PortableView.bundled().sha256
    # Browser-retained records replay directly into the public Python API.
    with PortableDatabase(tmp_path / "browser-rebuilt.db") as rebuilt:
        exported = [Document(d["id"], d["payload"], d["position"], d["source"]) for d in result["documents"]]
        replay = rebuilt.ingest(exported)
        assert replay.inserted == 7
        assert [(r.key, r.state, r.result) for r in rebuilt.rows()] == [(r["key"], r["state"], r["result"]) for r in expected]
        assert rebuilt.ingest(exported).replayed == 7


def test_browser_conflicts_overflow_ordering_and_finite_json_are_atomic(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect(); const errors=[];
      try {
        const saved = await db.add({metric:'x',value:2},{id:'named',source:'s',position:3});
        const replay = await db.add({value:2,metric:'x'},{id:'named',source:'s'});
        await db.add({metric:'x',value:4},{id:'named',source:'another'});
        const before = await db.stats(), rowsBefore = await db.rows();
        const attempts = [
          [{payload:{metric:'x',value:7}},{id:'named',source:'s',payload:{metric:'x',value:9}}],
          [{payload:{metric:'overflow',value:1e308}},{payload:{metric:'overflow',value:1e308}}],
          [{source:'s',position:2,payload:{metric:'x',value:1}}],
          Array.from({length:1025},() => ({payload:null})),
          [{payload:{metric:'x',value:NaN}}],
          [{payload:{metric:'x',value:Infinity}}],
          [{payload:undefined}],
          [{payload:{'\ud800':'invalid Unicode'}}],
          [{payload:{metric:'\udc00',value:1}}],
        ];
        for (const documents of attempts) { try {await db.ingest(documents);} catch(error) {errors.push(error.message);} }
        return {saved,replay,before,after:await db.stats(),rowsBefore,rowsAfter:await db.rows(),errors};
      } finally {db.close();}
    }""")
    assert result["saved"] == result["replay"]
    assert len(result["errors"]) == 9
    assert "conflict" in result["errors"][0].lower()
    assert "finite" in result["errors"][1].lower() or "overflow" in result["errors"][1].lower()
    assert "increase" in result["errors"][2]
    assert result["before"] == result["after"]
    assert result["rowsBefore"] == result["rowsAfter"]


def test_browser_rejects_cross_database_cursors_and_tampered_modules_without_webcrypto(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const {ViewModule, moduleDigest} = await import('./portable/host.js');
      const db = await BrowserDatabase.connect(), other = await BrowserDatabase.connect(); const errors=[];
      Object.defineProperty(crypto,'subtle',{value:undefined,configurable:true});
      try {
        const view = await ViewModule.load(new URL('./portable/',location.href));
        try {await ViewModule.load(new URL('./portable/tampered/',location.href));} catch(error) {errors.push(error.message);}
        try {await db.changes((await other.stats()).cursor);} catch(error) {errors.push(error.message);}
        const binary = new Uint8Array([0,97,115,109,1,0,0,0]);
        try {await ViewModule.fromBytes(binary,{abi:1,sha256:await moduleDigest(binary)});} catch(error) {errors.push(error.message);}
        const hugeTable = new Uint8Array([0,97,115,109,1,0,0,0,4,9,1,112,1,161,141,6,161,141,6,5,5,1,1,16,128,2]);
        try {await ViewModule.fromBytes(hugeTable,{abi:1,sha256:await moduleDigest(hugeTable)});} catch(error) {errors.push(error.message);}
        return {errors,descriptor:view.descriptor,identity:view.identity()};
      } finally {delete crypto.subtle;db.close();other.close();}
    }""")
    assert len(result["errors"]) == 4
    assert "digest mismatch" in result["errors"][0]
    assert "another database" in result["errors"][1]
    assert "bounded memory" in result["errors"][2]
    assert "table exceeds" in result["errors"][3]
    assert result["descriptor"]["name"] == "metrics"
    assert result["identity"]["count"] == 0


def test_browser_loads_dotted_artifact_names_from_custom_builds(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect({name:'metrics.v1'});
      try {
        await db.add({metric:'invoice',value:12.5});
        return {rows:await db.rows(),info:db.info};
      } finally {db.close();}
    }""")
    assert result["rows"][0]["result"]["sum"] == 12.5
    assert result["info"]["descriptor"]["name"] == "metrics"


def test_browser_deadline_terminates_worker_and_keeps_ui_responsive(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const url = URL.createObjectURL(new Blob(['while(true){}'],{type:'text/javascript'}));
      const db = new BrowserDatabase({timeoutMs:75,workerURL:url});
      let ticks=0; const timer=setInterval(()=>ticks++,5);
      try {await db.request({op:'stats'});return {error:'unexpected success'};}
      catch(error) {return {error:error.message,closed:db.closed,ticks};}
      finally {clearInterval(timer);db.close();URL.revokeObjectURL(url);}
    }""")
    assert "deadline" in result["error"]
    assert result["closed"] is True and result["ticks"] > 0


def test_browser_replay_preserves_accepted_large_document_batches(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect();
      try {
        for(let i=0;i<3;i++) await db.add({metric:'large',value:i,padding:'x'.repeat(100000)});
        const before = await db.stats(), replay = await db.replay();
        let error = '';
        try {await db.addMany(Array.from({length:3},(_,i)=>({metric:'large',value:i,padding:'x'.repeat(100000)})));}
        catch(failure) {error=failure.message;}
        return {before,replay,after:await db.stats(),error};
      } finally {db.close();}
    }""")
    assert result["replay"]["equivalent"] is True
    assert result["before"] == result["after"]
    assert "262144 bytes" in result["error"]


def test_ordered_catalogue_runs_the_same_module_in_browser_and_native(portable_page, tmp_path):
    batches = [
        [{"category": "books", "id": "__proto__", "title": "雪 🚀"}, {"category": "books", "id": "a", "title": "first"}],
        [{"category": "books", "id": "a", "title": "updated"}, {"category": "books", "id": "__proto__", "deleted": True}, {"category": "books", "id": "a\u0000b", "title": "escaped\ncontrol"}],
    ]
    with PortableDatabase(tmp_path / "catalogue.db", PortableView.bundled("catalogue")) as native:
        for batch in batches:
            native.add_many(batch)
        expected = native._call({"op": "query"})["rows"]
    result = portable_page.evaluate("""async batches => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect({name:'catalogue'});
      try {
        for (const batch of batches) await db.addMany(batch);
        return {rows:await db.rows(),replay:await db.replay()};
      } finally {db.close();}
    }""", batches)
    assert result["rows"] == expected
    assert result["rows"][0]["result"] == {"count": 2, "items": {"a": "updated", "a\u0000b": "escaped\ncontrol"}}
    assert result["replay"]["equivalent"] is True


def test_browser_add_validates_positions_before_index_arithmetic(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase, DatabaseError} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect();
      const payload = {metric:'x',value:2};
      try {
        await db.add(payload);
        const before = await db.stats();
        const invalid = [null, false, true, -1, 1.5, [], '0', Number.MAX_SAFE_INTEGER + 1];
        for (const position of invalid) {
          for (const send of [() => db.add(payload, {position}), () => db.addMany([payload], {position})]) {
            const error = await send().catch(error => error);
            if (!(error instanceof DatabaseError) || !error.message.includes('safe integer')) {
              throw new Error('Expected invalid position to reject with DatabaseError');
            }
          }
        }
        const max = Number.MAX_SAFE_INTEGER;
        const overflow = await db.addMany([payload, payload], {position:max}).catch(error => error);
        const after = await db.stats();
        const valid = await db.addMany([payload, payload], {position:max - 1});
        return {before, after, rejected:overflow instanceof DatabaseError, positions:valid.documents.map(d=>d.position)};
      } finally {db.close();}
    }""")
    assert result["before"] == result["after"]
    assert result["rejected"]
    assert result["positions"] == [2**53 - 2, 2**53 - 1]


@pytest.mark.parametrize("nested", [False, True], ids=["byte-budget", "wasm-memory"])
def test_playground_restores_multiple_batches_after_reload_atomically(portable_page, nested):
    page = portable_page
    page.get_by_role("button", name="Reset example").click()
    page.wait_for_function("window.foldliteDemo.ready")
    notes = "x" * 132000
    if nested:
        # The pair fits the byte budget, but decoding both together exhausts
        # the view's Wasm heap. Each individual map still succeeds.
        elem = {}
        for _ in range(10):
            elem = {"": elem}
        notes = [elem] * 2396
    for value in (1, 2):
        payload = {"metric": "large", "value": value, "notes": notes}
        if nested and value == 1:
            # A zero-emission batch creates no sequence gap, so the two
            # nested records are tried together before the adaptive split.
            del payload["metric"]
        page.locator("#document-file").set_input_files({
            "name": f"{value}.json", "mimeType": "application/json", "buffer": json.dumps([payload]).encode(),
        })
        expect(page.locator("#document-count")).to_have_text(str(12 + value))
    with page.expect_download() as downloaded:
        page.get_by_role("button", name="Export documents").click()
    exported = Path(downloaded.value.path()).read_bytes()
    records = json.loads(exported)
    assert len(records) == 14
    assert (len(exported) <= 262144) == nested
    page.reload()
    page.wait_for_function("window.foldliteDemo?.ready")
    before = page.evaluate("window.foldliteDemo.database.stats()")
    # The conflict comes after a batch of new observations has already succeeded.
    bad = [*records, {**records[0], "payload": "!" * 8192}]
    page.locator("#document-file").set_input_files({
        "name": "conflict.json", "mimeType": "application/json", "buffer": json.dumps(bad).encode(),
    })
    expect(page.locator("#playground-error")).to_contain_text("DocumentConflict")
    assert page.evaluate("window.foldliteDemo.database.stats()") == before
    page.locator("#document-file").set_input_files({
        "name": "restore.json", "mimeType": "application/json", "buffer": exported,
    })
    expect(page.locator("#document-count")).to_have_text("14")
    expect(page.locator("#playground-status")).to_contain_text("12 identical replays")
    restored = page.evaluate("async () => JSON.stringify(await window.foldliteDemo.database.export())")
    assert json.loads(restored) == records
    rows = page.evaluate("window.foldliteDemo.database.rows({key:'large'})")
    assert rows[0]["result"]["sum"] == (2 if nested else 3)


def test_playground_restores_download_at_retained_byte_limit(portable_page):
    page = portable_page
    page.reload()
    page.wait_for_function("window.foldliteDemo?.ready")
    sequence = page.evaluate("""async () => {
      const db = window.foldliteDemo.database;
      // These pairs fit the map request but exceed it with identity fields
      // included. Splitting them creates extra change events and makes the
      // sequence numbers of later records take more bytes.
      const large = {metric:'x',value:1,notes:'X'.repeat(130995)};
      for (let i = 0; i < 63; i++) await db.addMany([large, large]);
      await db.addMany(Array.from({length:1024}, () => ({metric:'x',value:1})));
      const size = record => JSON.stringify(record).length; // All fields use ASCII.
      const used = (await db.export()).reduce((total, record) => total + size(record), 0);
      const last = {id:'last',source:'end',position:0,payload:{metric:'x',value:1,notes:''}};
      const overhead = size({...last, sequence:(await db.stats()).sequence + 1});
      last.payload.notes = 'X'.repeat(16 * 1024 * 1024 - used - overhead);
      return (await db.ingest([last])).sequence;
    }""")
    with page.expect_download() as downloaded:
        page.get_by_role("button", name="Export documents").click()
    path = Path(downloaded.value.path())
    assert path.stat().st_size == 16 * 1024 * 1024 + 1163 + 2
    page.reload()
    page.wait_for_function("window.foldliteDemo?.ready")
    page.locator("#document-file").set_input_files(path)
    expect(page.locator("#document-count")).to_have_text("1,163", timeout=30000)
    assert page.evaluate("async () => (await window.foldliteDemo.database.stats()).sequence") == sequence
    rows = page.evaluate("window.foldliteDemo.database.rows({key:'x'})")
    assert rows[0]["result"]["count"] == 1151


def test_playground_import_add_replay_export_and_mobile_layout(portable_page):
    page = portable_page
    page.get_by_role("button", name="Reset example").click()
    expect(page.locator("#document-count")).to_have_text("12")
    page.locator("#metric-input").fill("latency_ms")
    page.locator("#value-input").fill("100")
    page.locator("#measurement-form button").click()
    expect(page.locator("#document-count")).to_have_text("13")
    latency = page.locator("#view-rows tr").filter(has=page.get_by_role("rowheader", name="latency_ms", exact=True))
    expect(latency.locator("td").nth(0)).to_have_text("5")
    expect(latency.locator("td").nth(1)).to_have_text("59.2")
    page.locator("#document-file").set_input_files({"name": "metrics.jsonl", "mimeType": "application/json", "buffer": b'{"metric":"imported","value":3}\n{"metric":"imported","value":7}\n'})
    expect(page.locator("#document-count")).to_have_text("15")
    expect(page.locator("#group-count")).to_have_text("4")
    page.get_by_role("button", name="Rebuild & verify").click()
    expect(page.locator("#replay-state")).to_have_text("Verified ✓")
    with page.expect_download() as downloaded:
        page.get_by_role("button", name="Export documents").click()
    exported = Path(downloaded.value.path()).read_bytes()
    assert len(json.loads(exported)) == 15
    page.locator("#document-file").set_input_files({"name": "replay.json", "mimeType": "application/json", "buffer": exported})
    expect(page.locator("#playground-status")).to_contain_text("15 identical replays")
    expect(page.locator("#document-count")).to_have_text("15")
    # A dropped file follows the same local import path.
    page.evaluate("""() => {
      const transfer = new DataTransfer();
      transfer.items.add(new File(['[{"metric":"dropped","value":9}]'],'dropped.json',{type:'application/json'}));
      document.getElementById('file-drop').dispatchEvent(new DragEvent('drop',{dataTransfer:transfer,bubbles:true,cancelable:true}));
    }""")
    expect(page.locator("#document-count")).to_have_text("16")
    page.get_by_role("button", name="Start live stream").click()
    page.wait_for_function("Number(document.getElementById('document-count').textContent) > 16")
    page.get_by_role("button", name="Pause live stream").click()
    expect(page.locator("#toggle-stream")).to_have_attribute("aria-pressed", "false")
    page.set_viewport_size({"width": 375, "height": 900})
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    expect(page.locator("#measurement-form button")).to_be_visible()
    page.set_viewport_size({"width": 1280, "height": 900})


def test_shared_conformance_sources_depth_and_relocated_output(portable_page):
    fixture = json.loads((Path(__file__).resolve().parents[1] / "fixtures" / "portable_conformance.json").read_text())
    result = portable_page.evaluate("""async fixture => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const {ViewModule,sha256Hex} = await import('./portable/host.js');
      const sources = [], depths = [], modules = [];
      for (const test of fixture.source_cases) {
        const db = await BrowserDatabase.connect();
        try {
          const record = {id:'one',source:test.source,payload:{metric:'x',value:2}};
          const accepted = await db.ingest([record]);
          const rows = await db.rows();
          const replay = await db.ingest([record]);
          sources.push({inserted:accepted.inserted,replayed:replay.replayed,
            rows,source:(await db.export())[0].source,equivalent:(await db.replay()).equivalent});
        } finally {db.close();}
      }
      for (const test of fixture.payload_depth_cases) {
        const db = await BrowserDatabase.connect();
        let payload = null;
        for (let i=0; i<test.depth; i++) payload=[payload];
        try {
          try {await db.add(payload);depths.push({accepted:true,documents:(await db.stats()).documents});}
          catch(error) {depths.push({accepted:false,documents:(await db.stats()).documents,error:error.message});}
        } finally {db.close();}
      }
      for (const test of fixture.output_modules) {
        const bytes = Uint8Array.from(test.hex.match(/../g), pair=>parseInt(pair,16));
        const spec = {abi:1,module:'moving.wasm',sha256:sha256Hex(bytes),descriptor:fixture.descriptor};
        try {await ViewModule.fromBytes(bytes,spec);modules.push({accepted:true});}
        catch(error) {modules.push({accepted:false,error:error.message});}
      }
      return {sources,depths,modules};
    }""", fixture)
    for case, actual in zip(fixture["source_cases"], result["sources"], strict=True):
        assert actual["inserted"] == actual["replayed"] == 1
        assert len(actual["rows"]) == int(case["mapped"])
        assert actual["source"] == case["source"] and actual["equivalent"]
        with PortableDatabase(":memory:") as native:
            native.add({"metric": "x", "value": 2}, id="one", source=case["source"])
            assert native._call({"op": "query"})["rows"] == actual["rows"]
    for case, actual in zip(fixture["payload_depth_cases"], result["depths"], strict=True):
        assert actual["accepted"] == case["accepted"], (case, actual)
        assert actual["documents"] == int(case["accepted"])
    for case, actual in zip(fixture["output_modules"], result["modules"], strict=True):
        assert actual["accepted"] == case["accepted"], (case["output_pointer"], actual)
        if not actual["accepted"]:
            assert "output buffer" in actual["error"]


def _query_keys_fixture():
    return json.loads((Path(__file__).resolve().parents[1] / "fixtures" / "query_keys.json").read_text(encoding="utf-8"))


def test_semantic_key_order_and_range_prefix_pages_match_native(portable_page):
    fixture = _query_keys_fixture()
    selections = [
        {},
        {"start_key": -20, "end_key": 10},
        {"start_key": -20, "end_key": 10, "inclusive_start": False, "inclusive_end": False},
        {"start_key": 2, "end_key": 2},
        {"start_key": 2, "end_key": 2, "inclusive_end": False},
        {"start_key": 10, "end_key": 2},
        {"start_key": None, "end_key": False},
        {"end_key": None},
        {"start_key": "\ue000", "end_key": "\U0001f680"},
        {"start_key": ["sales", "alice", 2], "end_key": ["sales", "alice", 10]},
        {"prefix": "al"},
        {"prefix": ""},
        {"prefix": ["sales"]},
        {"prefix": ["sales", "alice"]},
        {"prefix": []},
        {"prefix": [None]},
        {"prefix": ["absent"]},
        {"key": {"b": 2, "a": 1}},
        {"key": False},
        {"key": None},
        {"prefix": [False]},
        {"prefix": [0]},
        {"prefix": [[0]]},
        {"key": {"a": 10, "b": 0}},
    ]
    expected = []
    with PortableDatabase(":memory:", PortableView(bytes.fromhex(fixture["hex"]))) as native:
        native.add({})
        all_keys = [row.key for row in native.rows()]
        assert all_keys == fixture["keys"]
        for selection in selections:
            rows = []
            page = native.query(**selection, limit=1)
            rows.extend(page.rows)
            while not page.complete:
                page = native.query(**selection, limit=3, cursor=page.cursor, after=page.after)
                rows.extend(page.rows)
            expected.append([{"key": r.key, "state": r.state, "result": r.result, "sequence": r.sequence} for r in rows])

    actual = portable_page.evaluate("""async ({fixture,selections}) => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const {sha256Hex,compareKeys} = await import('./portable/host.js');
      const bytes = Uint8Array.from(fixture.hex.match(/../g), pair=>parseInt(pair,16));
      const spec = {abi:1,module:'query-keys.wasm',sha256:sha256Hex(bytes),descriptor:fixture.descriptor};
      const db = await BrowserDatabase.connect({bytes,spec});
      try {
        await db.add({});
        const selectionsRows=[];
        for (const selection of selections) {
          let page=await db.query({...selection,limit:1}), rows=[...page.rows];
          while(!page.complete) {
            page=await db.query({...selection,limit:3,cursor:page.cursor,after:page.after});
            rows.push(...page.rows);
          }
          const convenience=await db.rows({...selection,limit:2});
          if(JSON.stringify(rows)!==JSON.stringify(convenience)) throw new Error('rows() differs from page iteration');
          if (Object.keys(selection).length) {
            // This fixture emits each key once, so its selected changes and
            // snapshot contain the same rows in different orders.
            const changes = await db.filteredChanges(0, selection);
            const ordered = [...rows].sort((a, b) => a.sequence - b.sequence);
            if (!changes.complete || JSON.stringify(changes.rows) !== JSON.stringify(ordered))
              throw new Error('filteredChanges() differs from selected snapshot');
          }
          selectionsRows.push(rows);
        }
        return {selectionsRows,sorted:[...fixture.keys].reverse().sort(compareKeys),replay:await db.replay()};
      } finally {db.close();}
    }""", {"fixture": fixture, "selections": selections})
    assert actual["sorted"] == fixture["keys"]
    assert actual["selectionsRows"] == expected
    assert actual["replay"]["equivalent"]
    assert [r["key"] for r in actual["selectionsRows"][11]] == [k for k in fixture["keys"] if isinstance(k, str)]
    assert [r["key"] for r in actual["selectionsRows"][14]] == [k for k in fixture["keys"] if isinstance(k, list)]


def test_browser_ranges_validate_selectors_and_bind_query_continuations(portable_page):
    fixture = _query_keys_fixture()
    invalid = [
        {"key": 2, "start_key": 1},
        {"key": 2, "prefix": []},
        {"prefix": [], "end_key": []},
        {"prefix": None}, {"prefix": 2}, {"prefix": {}},
        {"inclusive_start": 0}, {"inclusive_start": None},
        {"inclusive_end": "false"}, {"inclusive_end": 1},
    ]
    result = portable_page.evaluate("""async ({fixture,invalid}) => {
      const {BrowserDatabase,DatabaseError} = await import('./portable/client.js');
      const {canonical,sha256Hex} = await import('./portable/host.js');
      const bytes=Uint8Array.from(fixture.hex.match(/../g), pair=>parseInt(pair,16));
      const spec={abi:1,module:'query-keys.wasm',sha256:sha256Hex(bytes),descriptor:fixture.descriptor};
      const db=await BrowserDatabase.connect({bytes,spec}), other=await BrowserDatabase.connect({bytes,spec});
      const errors=[];
      async function rejected(selection) {
        try {await db.query(selection);return false;}
        catch(error) {errors.push({message:error.message,typed:error instanceof DatabaseError});return true;}
      }
      try {
        await db.add({});
        const before=await db.stats();
        const first=await db.query({prefix:'',limit:1});
        const token=JSON.parse(first.after);
        const attempts=[...invalid,
          {prefix:'al',cursor:first.cursor,after:first.after},
          {prefix:'',inclusive_end:false,cursor:first.cursor,after:first.after},
          {prefix:'',cursor:(await other.stats()).cursor,after:first.after},
          {prefix:'',cursor:first.cursor,after:JSON.stringify([first.cursor,token[3]])},
          {prefix:'',cursor:first.cursor,after:'not-json'},
          {prefix:'',cursor:first.cursor,after:JSON.stringify({})},
          {prefix:'',cursor:first.cursor,after:JSON.stringify([token[0],token[1],token[2],'null'])},
          {prefix:'',cursor:first.cursor,after:JSON.stringify([token[0],token[1],token[2],'"\\\\u0061"'])},
          {prefix:'',cursor:first.cursor,after:JSON.stringify([token[0],token[1],token[2],canonical(['wrong-type'])])},
        ];
        const rejectedAttempts=[];
        for(const attempt of attempts) rejectedAttempts.push(await rejected(attempt));
        const second=await db.query({prefix:'',limit:3,cursor:first.cursor,after:first.after});
        const docs=await db.request({op:'documents',limit:1});
        return {rejectedAttempts,errors,before,after:await db.stats(),first,second,docs};
      } finally {db.close();other.close();}
    }""", {"fixture": fixture, "invalid": invalid})
    assert all(result["rejectedAttempts"]), result
    assert all(error["typed"] for error in result["errors"])
    assert result["before"] == result["after"]
    assert result["first"]["rows"][0]["key"] != result["second"]["rows"][0]["key"]
    assert len(result["docs"]["documents"]) == 1
    assert result["docs"]["complete"]


def test_browser_filtered_snapshot_pages_keep_original_states_during_ingestion(portable_page):
    initial = [{"metric": "alpha", "value": 1}, {"metric": "alpine", "value": 2}, {"metric": "beta", "value": 3}]
    suffix = [{"metric": "alpha", "value": 100}, {"metric": "amber", "value": 5}, {"metric": "alpine", "value": 20}]
    selections = [{"prefix": "a"}, {"start_key": "a", "end_key": "az"}]
    expected = []
    for selection in selections:
        with PortableDatabase(":memory:") as native:
            native.add_many(initial)
            page = native.query(**selection, limit=1)
            rows = list(page.rows)
            native.add_many(suffix)
            while not page.complete:
                page = native.query(**selection, limit=1, cursor=page.cursor, after=page.after)
                rows.extend(page.rows)
            expected.append([{"key": r.key, "state": r.state, "result": r.result, "sequence": r.sequence} for r in rows])

    actual = portable_page.evaluate("""async ({initial,suffix,selections}) => {
      const {BrowserDatabase}=await import('./portable/client.js');
      const results=[];
      for(const selection of selections) {
        const db=await BrowserDatabase.connect();
        try {
          await db.addMany(initial);
          let page=await db.query({...selection,limit:1}), rows=[...page.rows];
          let documents=await db.request({op:'documents',limit:1}), retained=[...documents.documents];
          await db.addMany(suffix);
          while(!page.complete) {
            page=await db.query({...selection,limit:1,cursor:page.cursor,after:page.after});
            rows.push(...page.rows);
          }
          while(!documents.complete) {
            documents=await db.request({op:'documents',limit:2,cursor:documents.cursor,after:documents.after});
            retained.push(...documents.documents);
          }
          results.push({rows,current:await db.rows(selection),documents:retained});
        } finally {db.close();}
      }
      return results;
    }""", {"initial": initial, "suffix": suffix, "selections": selections})
    assert [item["rows"] for item in actual] == expected
    for item in actual:
        assert [r["key"] for r in item["rows"]] == ["alpha", "alpine"]
        assert [r["result"]["sum"] for r in item["rows"]] == [1, 2]
        assert [r["key"] for r in item["current"]] == ["alpha", "alpine", "amber"]
        assert [r["result"]["sum"] for r in item["current"]] == [101, 22, 5]
        assert [document["payload"] for document in item["documents"]] == initial


def test_browser_selector_depth_budget_is_per_key_and_matches_native(portable_page):
    fixture = _query_keys_fixture()
    fields = ["key", "start_key", "end_key", "prefix"]
    expected = []
    value = None
    for _ in range(64):
        value = [value]
    with PortableDatabase(":memory:", PortableView(bytes.fromhex(fixture["hex"]))) as native:
        native.add({})
        for field in fields:
            expected.append([row.key for row in native.query(**{field: value}, limit=100).rows])
    actual = portable_page.evaluate("""async ({fixture,fields}) => {
      const {BrowserDatabase,DatabaseError}=await import('./portable/client.js');
      const {sha256Hex}=await import('./portable/host.js');
      const bytes=Uint8Array.from(fixture.hex.match(/../g),pair=>parseInt(pair,16));
      const spec={abi:1,module:'query-keys.wasm',sha256:sha256Hex(bytes),descriptor:fixture.descriptor};
      const db=await BrowserDatabase.connect({bytes,spec});
      try {
        await db.add({});
        let key=null;for(let i=0;i<64;i++) key=[key];
        const rows=[],errors=[];
        for(const field of fields) {
          rows.push((await db.query({[field]:key})).rows.map(row=>row.key));
          const changes = await db.filteredChanges(0, {[field]:key});
          await db.filteredChanges(changes.cursor, {[field]:key});
          for(const call of [() => db.query({[field]:[key]}), () => db.filteredChanges(0, {[field]:[key]})]) {
            try {await call();errors.push(false);}
            catch(error) {errors.push(error instanceof DatabaseError && /nesting/.test(error.message));}
          }
        }
        return {rows,errors};
      } finally {db.close();}
    }""", {"fixture": fixture, "fields": fields})
    assert actual["rows"] == expected
    assert all(actual["errors"])


def test_browser_rows_snapshots_mutable_selectors_before_awaiting_pages(portable_page):
    fixture = _query_keys_fixture()
    actual = portable_page.evaluate("""async fixture => {
      const {BrowserDatabase,DatabaseError}=await import('./portable/client.js');
      const {sha256Hex}=await import('./portable/host.js');
      const bytes=Uint8Array.from(fixture.hex.match(/../g),pair=>parseInt(pair,16));
      const spec={abi:1,module:'query-keys.wasm',sha256:sha256Hex(bytes),descriptor:fixture.descriptor};
      const db=await BrowserDatabase.connect({bytes,spec});
      try {
        await db.add({});
        const prefix=['sales','alice'], options={prefix,limit:1};
        const pending=db.rows(options);
        prefix[1]='bob';options.prefix=['missing'];options.limit=0;
        const prefixKeys=(await pending).map(row=>row.key);
        const start=['sales','alice'],end=['sales','alice',10];
        const bounds={start_key:start,end_key:end,limit:1};
        const bounded=db.rows(bounds);
        start[1]='bob';end[2]=0;bounds.inclusive_end=false;
        const rangeKeys=(await bounded).map(row=>row.key);
        let typed=false;
        try {await db.rows({prefix:[()=>{}]});}
        catch(error) {typed=error instanceof DatabaseError;}
        return {prefixKeys,rangeKeys,typed};
      } finally {db.close();}
    }""", fixture)
    expected = [["sales", "alice"], ["sales", "alice", 2], ["sales", "alice", 10]]
    assert actual["prefixKeys"] == expected
    assert actual["rangeKeys"] == expected
    assert actual["typed"]


def _leb_u(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _leb_s(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if (value == 0 and not (byte & 0x40)) or (value == -1 and (byte & 0x40)):
            out.append(byte)
            return bytes(out)
        out.append(byte | 0x80)


def _guest_view_wasm(map_response: bytes):
    descriptor = {"abi": 1, "name": "guest", "version": "1", "state_version": "1", "mergeable": False}
    desc_bytes = json.dumps({"ok": descriptor}, separators=(",", ":")).encode("utf-8")
    null_bytes = b'{"ok":null}'

    def sec(sec_id: int, payload: bytes) -> bytes:
        return bytes([sec_id]) + _leb_u(len(payload)) + payload

    def fn_body(code: bytes) -> bytes:
        body = b"\x00" + code + b"\x0b"
        return _leb_u(len(body)) + body

    # Byte 7 is 'd' for descriptor. Browser map requests start with {"op":"map",
    # and native map requests start with {"documents", so match 'm' or 'e'.
    exec_code = (
        b"\x41\x07\x2d\x00\x00\x41" + _leb_s(100) + b"\x46\x04\x7f"
        + b"\x41" + _leb_s(300_000) + b"\x24\x00\x41" + _leb_s(len(desc_bytes))
        + b"\x05\x41\x07\x2d\x00\x00\x41" + _leb_s(109) + b"\x46"
        + b"\x41\x07\x2d\x00\x00\x41" + _leb_s(101) + b"\x46\x72\x04\x7f"
        + b"\x41" + _leb_s(310_000) + b"\x24\x00\x41" + _leb_s(len(map_response))
        + b"\x05\x41" + _leb_s(320_000) + b"\x24\x00\x41" + _leb_s(len(null_bytes))
        + b"\x0b\x0b"
    )
    exports = [
        ("memory", 2, 0),
        ("abi_version", 0, 0),
        ("input_ptr", 0, 1),
        ("input_capacity", 0, 2),
        ("output_ptr", 0, 3),
        ("execute", 0, 4),
    ]
    export_payload = _leb_u(len(exports)) + b"".join(
        _leb_u(len(name)) + name.encode("ascii") + bytes([kind]) + _leb_u(idx)
        for name, kind, idx in exports
    )
    segments = [(300_000, desc_bytes), (310_000, map_response), (320_000, null_bytes)]
    data_payload = _leb_u(len(segments)) + b"".join(
        b"\x00\x41" + _leb_s(offset) + b"\x0b" + _leb_u(len(raw)) + raw
        for offset, raw in segments
    )
    wasm = (
        b"\x00asm\x01\x00\x00\x00"
        + sec(1, b"\x02\x60\x00\x01\x7f\x60\x01\x7f\x01\x7f")
        + sec(3, b"\x05\x00\x00\x00\x00\x01")
        + sec(5, b"\x01\x01\x10\x80\x02")
        + sec(6, b"\x01\x7f\x01\x41" + _leb_s(300_000) + b"\x0b")
        + sec(7, export_payload)
        + sec(10, _leb_u(5)
              + fn_body(b"\x41\x01")
              + fn_body(b"\x41\x00")
              + fn_body(b"\x41" + _leb_s(262_144))
              + fn_body(b"\x23\x00")
              + fn_body(exec_code))
        + sec(11, data_payload)
    )
    return wasm.hex(), descriptor


@pytest.mark.parametrize("literal,accepted", [
    ("-9223372036854775809", False),
    ("18446744073709551617", False),
    (str(2**128 + 1), False),
    ("-9223372036854777856", True),  # exact double below i64::MIN
    ("-9223372036854778000", True),  # shortest JavaScript spelling of that double
    ("18446744073709551616", True),  # exact double above u64::MAX
    ("18446744073709552000", True),  # shortest JavaScript spelling of that double
    (str(2**128), True),
    (str(int(sys.float_info.max)), True),
])
def test_guest_integer_tokens_across_native_and_browser_hosts(portable_page, literal, accepted):
    from foldlitedb import DatabaseError

    response = b'{"ok":[[{"key":' + literal.encode() + b',"value":"18446744073709551617"}]]}'
    binary, descriptor = _guest_view_wasm(response)
    with PortableDatabase(":memory:", bytes.fromhex(binary)) as db:
        if accepted:
            assert db.preview(None)[0]["key"] == float(literal)
            db.add(None)
            assert next(db.rows()).key == float(literal)
        else:
            for operation in (db.preview, db.add):
                with pytest.raises(DatabaseError, match="not exactly representable"):
                    operation(None)
            assert db.stats()["documents"] == 0

    result = portable_page.evaluate("""async ({binary, descriptor}) => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const {sha256Hex} = await import('./portable/host.js');
      const bytes = Uint8Array.from(binary.match(/../g), p => parseInt(p, 16));
      const db = await BrowserDatabase.connect({
        bytes, spec: {abi: 1, module: 'guest.wasm', sha256: sha256Hex(bytes), descriptor},
      });
      try {
        const errors = [];
        let key;
        try { key = (await db.preview(null))[0].key; } catch (err) { errors.push(err.message); }
        try { await db.add(null); } catch (err) { errors.push(err.message); }
        return {errors, key, documents: (await db.stats()).documents};
      } finally { db.close(); }
    }""", {"binary": binary, "descriptor": descriptor})
    if accepted:
        assert result["errors"] == []
        assert float(result["key"]) == float(literal)
        assert result["documents"] == 1
    else:
        assert len(result["errors"]) == 2
        assert all("not exactly representable" in error for error in result["errors"])
        assert result["documents"] == 0


def test_browser_guest_inexact_integers_negative_zero_keys_and_cursor_error_types(portable_page):
    bad_hex, descriptor = _guest_view_wasm(b'{"ok":[[{"key":9007199254740993,"value":1}]]}')
    good_hex, _ = _guest_view_wasm(
        b'{"ok":[[{"key":-0.0,"value":{"exact":9007199254740994,"short":1000000000000000100}}]]}'
    )
    result = portable_page.evaluate("""async ({badHex, goodHex, descriptor}) => {
      const {BrowserDatabase, DatabaseError, CursorExpired} = await import('./portable/client.js');
      const {sha256Hex} = await import('./portable/host.js');
      const fromHex = h => Uint8Array.from(h.match(/../g), p => parseInt(p, 16));
      const badBytes = fromHex(badHex), goodBytes = fromHex(goodHex);
      const badDb = await BrowserDatabase.connect({
        bytes: badBytes,
        spec: {abi: 1, module: 'bad.wasm', sha256: sha256Hex(badBytes), descriptor},
      });
      const goodDb = await BrowserDatabase.connect({
        bytes: goodBytes,
        spec: {abi: 1, module: 'good.wasm', sha256: sha256Hex(goodBytes), descriptor},
      });
      try {
        let inexactError = '';
        try { await badDb.preview(null); } catch (err) { inexactError = err.message; }

        await goodDb.add({x: 1});
        const rows = await goodDb.rows();
        const keyIsPositiveZero = Object.is(rows[0].key, 0);

        const stats = await goodDb.stats();
        const prefix = stats.cursor.slice(0, stats.cursor.lastIndexOf(':') + 1);
        const cursorErrors = [];
        for (const call of [
          () => goodDb.changes(123),
          () => goodDb.changes(prefix + 'not-a-number'),
          () => goodDb.changes(prefix + '999999'),
        ]) {
          try { await call(); cursorErrors.push('ok'); }
          catch (err) {
            cursorErrors.push({
              isExpired: err instanceof CursorExpired,
              isDbError: err instanceof DatabaseError,
            });
          }
        }
        return {inexactError, keyIsPositiveZero, rows, cursorErrors};
      } finally {
        badDb.close();
        goodDb.close();
      }
    }""", {"badHex": bad_hex, "goodHex": good_hex, "descriptor": descriptor})
    assert "9007199254740993" in result["inexactError"]
    assert "not exactly representable" in result["inexactError"]
    assert result["keyIsPositiveZero"] is True
    assert result["cursorErrors"] == [
        {"isExpired": False, "isDbError": True},
        {"isExpired": False, "isDbError": True},
        {"isExpired": True, "isDbError": True},
    ]


def test_browser_overlay_staging_atomic_multi_batch_rollback(portable_page, tmp_path):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase, DatabaseError, DocumentConflict, SourceOrderError} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect();
      const failures = [];
      async function expectFail(batch, Type) {
        try {
          await db.ingest(batch);
          throw new Error('expected batch failure');
        } catch (err) {
          failures.push({typed: err instanceof Type, code: err.code, message: err.message});
        }
      }
      try {
        // Batch 1: commit initial state across two sources plus intra-batch replay.
        const first = await db.ingest([
          {id: 'a0', source: 'events', position: 0, payload: {metric: 'alpha', value: 10}},
          {id: 'a0', source: 'events', position: 0, payload: {value: 10, metric: 'alpha'}},
          {id: 'b0', source: 'other', position: 0, payload: {metric: 'beta', value: 5}},
        ]);
        const before = {
          stats: await db.stats(),
          rows: await db.rows(),
          documents: await db.export(),
          changes: (await db.changes(0, {limit: 100})).rows,
        };

        // 1. Mid-batch intra-batch identity conflict after staging a new doc & new source.
        await expectFail([
          {id: 'a1', source: 'events', position: 1, payload: {metric: 'alpha', value: 20}},
          {id: 'f0', source: 'fresh', position: 0, payload: {metric: 'gamma', value: 1}},
          {id: 'a1', source: 'events', position: 1, payload: {metric: 'alpha', value: 999}},
        ], DocumentConflict);

        // 2. Mid-batch cross-batch position conflict against committed 'other' pos 0.
        await expectFail([
          {id: 'a1', source: 'events', position: 1, payload: {metric: 'alpha', value: 20}},
          {id: 'b-conflict', source: 'other', position: 0, payload: {metric: 'beta', value: 99}},
        ], DocumentConflict);

        // 3. Mid-batch intra-batch SourceOrderError against staged checkpoint (pos 5 then pos 4).
        await expectFail([
          {id: 'a5', source: 'events', position: 5, payload: {metric: 'alpha', value: 20}},
          {id: 'a4', source: 'events', position: 4, payload: {metric: 'alpha', value: 21}},
        ], SourceOrderError);

        // 4. Mid-batch document byte limit error after staging a valid doc.
        await expectFail([
          {id: 'a1', source: 'events', position: 1, payload: {metric: 'alpha', value: 20}},
          {id: 'huge', source: 'events', position: 2, payload: {metric: 'alpha', value: 1, pad: 'x'.repeat(262145)}},
        ], DatabaseError);

        // 5. Wasm reduction overflow failure AFTER staging documents, checkpoints, and new sources.
        await expectFail([
          {id: 'a1', source: 'events', position: 1, payload: {metric: 'alpha', value: 20}},
          {id: 'f0', source: 'fresh', position: 0, payload: {metric: 'overflow', value: 1e308}},
          {id: 'f1', source: 'fresh', position: 1, payload: {metric: 'overflow', value: 1e308}},
        ], DatabaseError);

        const afterFailures = {
          stats: await db.stats(),
          rows: await db.rows(),
          documents: await db.export(),
          changes: (await db.changes(0, {limit: 100})).rows,
        };

        // Batch 2: reuse the exact ids/positions/sources that rolled back.
        const second = await db.ingest([
          {id: 'a1', source: 'events', position: 1, payload: {metric: 'alpha', value: 20}},
          {id: 'f0', source: 'fresh', position: 0, payload: {metric: 'gamma', value: 7}},
        ]);
        const finalRows = await db.rows();
        const finalStats = await db.stats();
        const replay = await db.replay();
        return {first, before, afterFailures, failures, second, finalRows, finalStats, replay};
      } finally {
        db.close();
      }
    }""")
    assert result["first"]["inserted"] == 2
    assert result["first"]["replayed"] == 1
    assert len(result["failures"]) == 5
    assert all(f["typed"] for f in result["failures"])
    assert [f["code"] for f in result["failures"]] == [
        "DocumentConflict", "DocumentConflict", "SourceOrderError", "DatabaseError", "DatabaseError",
    ]
    assert result["before"] == result["afterFailures"]
    assert result["second"]["inserted"] == 2
    assert result["second"]["replayed"] == 0
    assert result["finalStats"]["checkpoints"] == {"events": 1, "other": 0, "fresh": 0}
    assert result["replay"]["equivalent"] is True
    with PortableDatabase(tmp_path / "overlay-native.db") as native:
        native._call({"op": "ingest", "documents": [
            {"id": "a0", "source": "events", "position": 0, "payload": {"metric": "alpha", "value": 10}},
            {"id": "b0", "source": "other", "position": 0, "payload": {"metric": "beta", "value": 5}},
        ]})
        native._call({"op": "ingest", "documents": [
            {"id": "a1", "source": "events", "position": 1, "payload": {"metric": "alpha", "value": 20}},
            {"id": "f0", "source": "fresh", "position": 0, "payload": {"metric": "gamma", "value": 7}},
        ]})
        assert result["finalRows"] == native._call({"op": "query", "limit": 100})["rows"]


def test_browser_filtered_changes_seek_by_key_and_advance_over_nonmatches(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect();
      try {
        await db.add({metric:'b',value:1});
        const snapshot = await db.query({key:'b'});
        await db.addMany(['a','ab','b','c'].map(metric => ({metric,value:2})));
        await db.addMany(['b','c'].map(metric => ({metric,value:3})));
        await db.add({ignored:true});
        const all = await db.changes(snapshot.cursor, {limit:null});
        const exact = await db.filteredChanges(snapshot.cursor, {key:'b',scan_limit:1});
        const next = await db.filteredChanges(exact.cursor, {key:'b',inclusive_start:true,limit:1});
        const missing = await db.filteredChanges(0, {key:'absent',scan_limit:1});
        const empty = await db.filteredChanges(snapshot.cursor, {prefix:'b',scan_limit:2});
        const first = await db.filteredChanges(empty.cursor, {prefix:'b',limit:1});
        const last = await db.filteredChanges(first.cursor, {prefix:'b'});
        const range = await db.filteredChanges(snapshot.cursor, {start_key:'ab',inclusive_start:false,end_key:'b'});
        const idle = await db.filteredChanges(last.cursor, {prefix:'b'});
        await db.add({metric:'b',value:4});
        const resumed = await db.filteredChanges(idle.cursor, {prefix:'b'});
        return {all,exact,next,missing,empty,first,last,range,idle,resumed};
      } finally { db.close(); }
    }""")
    selected = [row for row in result["all"]["rows"] if row["key"] == "b"]
    assert len(selected) == 2
    for name, count in {"exact": 1, "next": 1, "missing": 0, "empty": 2, "first": 1, "last": 3, "range": 6, "idle": 0}.items():
        page = result[name]
        assert page["scanned"] == count
        assert page["complete"] == (name not in {"exact", "empty", "first"})
        if page["complete"]:
            version, position, _selector = json.loads(page["cursor"])
            assert version == "foldlite-changes-v1"
            assert position == result["all"]["cursor"]
    assert result["exact"]["rows"] == result["first"]["rows"] == selected[:1]
    assert result["next"]["rows"] == result["last"]["rows"] == selected[1:]
    assert result["range"]["rows"] == selected
    assert result["empty"]["rows"] == result["missing"]["rows"] == result["idle"]["rows"] == []
    assert result["resumed"]["scanned"] == 1
    assert [row["key"] for row in result["resumed"]["rows"]] == ["b"]
    assert result["resumed"]["rows"][0]["sequence"] > selected[-1]["sequence"]


def test_browser_filtered_changes_default_scan_and_row_limits(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect();
      try {
        await db.addMany(Array.from({length:1024}, (_,i) => ({metric:'a'+i,value:i})));
        await db.add({metric:'z',value:1});
        const rows = await db.filteredChanges(0, {prefix:'a'});
        const scan = await db.filteredChanges(0, {prefix:'z'});
        const next = await db.filteredChanges(scan.cursor, {prefix:'z'});
        return {count:rows.rows.length,scan,next};
      } finally { db.close(); }
    }""")
    assert result["count"] == 100
    assert result["scan"]["scanned"] == 1024
    assert not result["scan"]["rows"] and not result["scan"]["complete"]
    assert result["next"]["complete"] and result["next"]["scanned"] == 1
    assert result["next"]["rows"][0]["key"] == "z"


def test_browser_filtered_change_cursors_fit_large_selectors(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect();
      try {
        await db.addMany([{metric:'a', value:1}, {metric:'b', value:2}]);
        const options = {end_key:'z'.repeat(2200000), limit:1};
        const first = await db.filteredChanges(0, options);
        const next = await db.filteredChanges(first.cursor, options);
        const small = await db.filteredChanges(0, {key:{b:2,a:1}});
        await db.filteredChanges(small.cursor, {key:{a:1,b:2}});
        let tooLarge;
        try { await db.filteredChanges(0, {key:'z'.repeat(4 * 1024 * 1024 - 100)}); }
        catch (error) { tooLarge = error.message; }
        return {first,next,small,tooLarge};
      } finally { db.close(); }
    }""")
    assert len(result["first"]["cursor"]) < 256
    assert not result["first"]["complete"] and result["next"]["complete"]
    assert result["first"]["rows"][0]["key"] == "a"
    assert result["next"]["rows"][0]["key"] == "b"
    assert "4 MiB" in result["tooLarge"]
    expected = b'{"inclusive_end":true,"inclusive_start":true,"key":{"a":1,"b":2}}'
    assert json.loads(result["small"]["cursor"])[2] == hashlib.sha256(expected).hexdigest()


def test_browser_changes_reject_unsupported_options_and_reused_selectors(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect(), other = await BrowserDatabase.connect();
      async function rejected(call) {
        try { await call(); }
        catch (error) { return {code:error.code, message:error.message}; }
        throw new Error('Expected rejection');
      }
      try {
        await db.add({metric:'a',value:1});
        const {cursor} = await db.filteredChanges(0, {key:'a'});
        const unsupported = [];
        for (const options of [{key:'a'}, {prefix:'a'}, {start_key:null}, {end_key:1}, {scan_limit:1}, {id:'a'}, {typo:0}])
          unsupported.push(await rejected(() => db.changes(0, options)));
        // The worker must enforce the same rule for older clients.
        unsupported.push(await rejected(() => db._call({op:'changes',key:'a'})));
        unsupported.push(await rejected(() => db.filteredChanges(0, {key:'a',typo:0})));
        const invalid = [];
        for (const options of [{}, {key:'a',prefix:'a'}, {prefix:null}, {key:'a',scan_limit:null}, {key:'a',limit:null},
            {key:'a',scan_limit:0}, {key:'a',scan_limit:1025}, {key:'a',limit:0}, {key:'a',limit:1025}])
          invalid.push(await rejected(() => db.filteredChanges(0, options)));
        const mismatch = await rejected(() => db.filteredChanges(cursor, {key:'b'}));
        const changedFlag = await rejected(() => db.filteredChanges(cursor, {key:'a',inclusive_end:false}));
        const malformed = await rejected(() => db.filteredChanges('[', {key:'a'}));
        const expired = [
          await rejected(() => db.changes(cursor)),
          await rejected(() => db.query({cursor})),
          await rejected(() => other.filteredChanges(cursor, {key:'a'})),
        ];
        return {unsupported,invalid,mismatch,changedFlag,malformed,expired};
      } finally { db.close(); other.close(); }
    }""")
    assert all("Unsupported" in error["message"] for error in result["unsupported"])
    assert "requires a key" in result["invalid"][0]["message"]
    assert "different selector" in result["mismatch"]["message"]
    assert "different selector" in result["changedFlag"]["message"]
    assert "Invalid filtered changes cursor" in result["malformed"]["message"]
    for error in [*result["unsupported"], *result["invalid"], result["mismatch"], result["changedFlag"], result["malformed"]]:
        assert error["code"] == "DatabaseError"
    assert all(error["code"] == "CursorExpired" for error in result["expired"])


def test_browser_split_change_cursor_cannot_expose_partial_snapshot(portable_page):
    result = portable_page.evaluate("""async () => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect();
      try {
        await db.addMany([{metric:'a',value:1}, {metric:'b',value:2}]);
        const split = await db.changes(0, {limit:1});
        const failures = [];
        for (const op of ['query', 'documents']) {
          try { await db.request({op, cursor:split.cursor}); }
          catch (error) { failures.push([error.code, error.message]); }
        }
        await db.add({ignored:true});
        const filtered = (await db.stats()).cursor;
        await db.add({metric:'c',value:1});
        const end = await db.changes(split.cursor, {limit:1});
        const selected = await db.filteredChanges(split.cursor, {key:'b'});
        const snapshot = await db.query({cursor:end.cursor});
        const documents = await db.request({op:'documents', cursor:filtered});
        return {failures, split, end, selected, snapshot, documents};
      } finally { db.close(); }
    }""")
    assert len(result["failures"]) == 2
    for code, message in result["failures"]:
        assert code == "DatabaseError"
        assert "committed batch boundary" in message
    assert not result["split"]["complete"]
    assert not result["end"]["complete"]
    assert result["end"]["rows"][0]["key"] == "b"
    assert result["selected"]["rows"] == result["end"]["rows"]
    assert [row["key"] for row in result["snapshot"]["rows"]] == ["a", "b"]
    assert len(result["documents"]["documents"]) == 3


def test_browser_binary_search_documents_and_changes_boundaries(portable_page, tmp_path):
    batches = [
        [
            {"id": "d0", "source": "s", "position": 0, "payload": {"metric": "m1", "value": 1}},
            {"id": "d1", "source": "s", "position": 1, "payload": {"metric": "m2", "value": 2}},
            {"id": "d2", "source": "_meta", "position": 0, "payload": {"note": "internal"}},
        ],
        [
            {"id": "d3", "source": "s", "position": 2, "payload": {"metric": "m1", "value": 3}},
            {"id": "d4", "source": "s", "position": 3, "payload": {"metric": "ignored", "value": "bad"}},
            {"id": "d5", "source": "s", "position": 4, "payload": {"metric": "m3", "value": 4}},
        ],
        [
            {"id": "d6", "source": "s", "position": 5, "payload": {"metric": "ignored", "value": "tail"}},
        ],
    ]
    with PortableDatabase(tmp_path / "pages-native.db") as native:
        n_cursors = [native.stats()["cursor"]]
        for batch in batches:
            native._call({"op": "ingest", "documents": batch})
            n_cursors.append(native.stats()["cursor"])
        expected_docs_all = native._call({"op": "documents", "limit": 100})["documents"]
        expected_docs_c1 = native._call({"op": "documents", "cursor": n_cursors[1], "limit": 100})["documents"]
        expected_changes_all = native._call({"op": "changes", "since": 0, "limit": 100})["rows"]
        expected_changes_c1 = native._call({"op": "changes", "since": n_cursors[1], "limit": 100})["rows"]

    result = portable_page.evaluate("""async batches => {
      const {BrowserDatabase} = await import('./portable/client.js');
      const db = await BrowserDatabase.connect();
      async function drainDocs(cursor, limit) {
        const docs = [], pages = [];
        let page = await db.request({op: 'documents', cursor, limit});
        pages.push({count: page.documents.length, complete: page.complete, hasAfter: page.after !== null});
        docs.push(...page.documents);
        while (!page.complete) {
          page = await db.request({op: 'documents', cursor, after: page.after, limit});
          pages.push({count: page.documents.length, complete: page.complete, hasAfter: page.after !== null});
          docs.push(...page.documents);
        }
        return {docs, pages};
      }
      async function drainChanges(since, limit) {
        const rows = [], pages = [];
        let page = await db.changes(since, {limit});
        pages.push({count: page.rows.length, complete: page.complete, cursor: page.cursor});
        rows.push(...page.rows);
        while (!page.complete) {
          page = await db.changes(page.cursor, {limit});
          pages.push({count: page.rows.length, complete: page.complete, cursor: page.cursor});
          rows.push(...page.rows);
        }
        return {rows, pages, endCursor: page.cursor};
      }
      try {
        const emptyDocs = await db.request({op: 'documents', limit: 1});
        const emptyChanges = await db.changes(0, {limit: 1});
        const cursors = [(await db.stats()).cursor];
        for (const batch of batches) {
          await db.ingest(batch);
          cursors.push((await db.stats()).cursor);
        }
        const finalCursor = cursors[3];
        // Test empty snapshot cursor after later writes, exact-fit limits, limit-1, limit=1, and past-end after token.
        const docsAtC0 = await drainDocs(cursors[0], 1);
        const docsAtC1Lim1 = await drainDocs(cursors[1], 1);
        const docsAtC1Exact = await drainDocs(cursors[1], 3);
        const docsAtC1Lim2 = await drainDocs(cursors[1], 2);
        const docsAllLim1 = await drainDocs(finalCursor, 1);
        const docsAllLim6 = await drainDocs(finalCursor, 6);
        const docsAllExact = await drainDocs(finalCursor, 7);
        const docsAllOver = await drainDocs(finalCursor, 20);
        // Continuation token whose sequence equals snapshot (a history/tail sequence).
        const snapSeq = Number(cursors[1].slice(cursors[1].lastIndexOf(':') + 1));
        const docsAtSnapEnd = await db.request({
          op: 'documents', cursor: cursors[1], after: JSON.stringify([cursors[1], snapSeq]), limit: 2,
        });

        // Changes boundaries: total history rows = 4 (m1, m2 in batch 1; m1, m3 in batch 2; 0 in batch 3).
        const chAllLim1 = await drainChanges(0, 1);
        const chAllLim3 = await drainChanges(0, 3);
        const chAllExact = await drainChanges(0, 4);
        const chAllOver = await drainChanges(0, 10);
        const chFromC1Lim1 = await drainChanges(cursors[1], 1);
        const chFromC1Exact = await drainChanges(cursors[1], 2);
        const chFromC2 = await drainChanges(cursors[2], 1);
        const chFromC3 = await drainChanges(cursors[3], 1);

        return {
          emptyDocs, emptyChanges, finalCursor,
          docsAtC0, docsAtC1Lim1, docsAtC1Exact, docsAtC1Lim2,
          docsAllLim1, docsAllLim6, docsAllExact, docsAllOver, docsAtSnapEnd,
          chAllLim1, chAllLim3, chAllExact, chAllOver,
          chFromC1Lim1, chFromC1Exact, chFromC2, chFromC3,
        };
      } finally {
        db.close();
      }
    }""", batches)

    assert result["emptyDocs"]["documents"] == [] and result["emptyDocs"]["complete"] is True and result["emptyDocs"]["after"] is None
    assert result["emptyChanges"]["rows"] == [] and result["emptyChanges"]["complete"] is True
    assert result["docsAtC0"]["docs"] == [] and result["docsAtC0"]["pages"] == [{"count": 0, "complete": True, "hasAfter": False}]
    assert result["docsAtC1Lim1"]["docs"] == expected_docs_c1
    assert result["docsAtC1Exact"]["docs"] == expected_docs_c1
    assert result["docsAtC1Exact"]["pages"] == [{"count": 3, "complete": True, "hasAfter": False}]
    assert result["docsAtC1Lim2"]["docs"] == expected_docs_c1
    assert result["docsAtC1Lim2"]["pages"] == [
        {"count": 2, "complete": False, "hasAfter": True},
        {"count": 1, "complete": True, "hasAfter": False},
    ]
    assert result["docsAtSnapEnd"]["documents"] == [] and result["docsAtSnapEnd"]["complete"] is True and result["docsAtSnapEnd"]["after"] is None
    for key in ("docsAllLim1", "docsAllLim6", "docsAllExact", "docsAllOver"):
        assert result[key]["docs"] == expected_docs_all, key
    assert result["docsAllLim6"]["pages"] == [
        {"count": 6, "complete": False, "hasAfter": True},
        {"count": 1, "complete": True, "hasAfter": False},
    ]
    assert result["docsAllExact"]["pages"] == [{"count": 7, "complete": True, "hasAfter": False}]

    for key in ("chAllLim1", "chAllLim3", "chAllExact", "chAllOver"):
        assert result[key]["rows"] == expected_changes_all, key
        assert result[key]["endCursor"] == result["finalCursor"], key
    assert len(result["chAllLim3"]["pages"]) == 2
    assert result["chAllLim3"]["pages"][0]["complete"] is False
    assert result["chAllExact"]["pages"][0]["complete"] is True
    assert result["chFromC1Lim1"]["rows"] == expected_changes_c1
    assert result["chFromC1Exact"]["rows"] == expected_changes_c1
    assert len(result["chFromC1Exact"]["pages"]) == 1 and result["chFromC1Exact"]["pages"][0]["complete"] is True
    assert result["chFromC2"]["rows"] == [] and result["chFromC2"]["endCursor"] == result["finalCursor"]
    assert result["chFromC3"]["rows"] == [] and result["chFromC3"]["endCursor"] == result["finalCursor"]


def test_browser_scalar_compare_surrogate_pair_and_unicode_parity(portable_page):
    samples = [
        "",
        "\u0000",
        "a",
        "ab",
        "\u007f",
        "\u0080",
        "\u07ff",
        "\u0800",
        "\ud7ff",
        "\ue000",
        "\uffff",
        "\U00010000",
        "\U00010000a",
        "\U0001f680",
        "\U0001f680a",
        "\U0001f680\ue000",
        "\U0001f680\U0001f680",
        "\U0010ffff",
    ]
    expected_order = sorted(samples)
    assert expected_order == samples  # Python str comparison is Unicode scalar order.

    result = portable_page.evaluate("""async samples => {
      const {scalarCompare, compareKeys, canonical, canonicalValidated} = await import('./portable/host.js');
      const reversed = [...samples].reverse();
      const sorted = [...reversed].sort(scalarCompare);
      const keySorted = [...reversed].sort(compareKeys);
      const objSorted = reversed.map(k => ({[k]: 1})).sort(compareKeys).map(o => Object.keys(o)[0]);

      let pairwiseOk = true;
      for (let i = 0; i < samples.length; i++) {
        if (scalarCompare(samples[i], samples[i]) !== 0) pairwiseOk = false;
        for (let j = i + 1; j < samples.length; j++) {
          if (!(scalarCompare(samples[i], samples[j]) < 0)) pairwiseOk = false;
          if (!(scalarCompare(samples[j], samples[i]) > 0)) pairwiseOk = false;
        }
      }

      // Direct canonical() still validates Unicode and finiteness, both with and without isWellFormed().
      const checkRejections = () => {
        const rejected = [];
        for (const bad of ['\\ud800', '\\udc00', '\\ud800a', NaN, Infinity, {['\\ud800']: 1}]) {
          try { canonical(bad); rejected.push(false); }
          catch { rejected.push(true); }
        }
        return rejected;
      };
      const rejectedFast = checkRejections();
      const origIsWellFormed = String.prototype.isWellFormed;
      let rejectedFallback;
      try {
        Object.defineProperty(String.prototype, 'isWellFormed', {value: undefined, configurable: true, writable: true});
        rejectedFallback = checkRejections();
      } finally {
        Object.defineProperty(String.prototype, 'isWellFormed', {value: origIsWellFormed, configurable: true, writable: true});
      }

      const canonicalParity = samples.every(s => canonical(s) === canonicalValidated(s));
      return {sorted, keySorted, objSorted, pairwiseOk, rejectedFast, rejectedFallback, canonicalParity};
    }""", samples)

    assert result["sorted"] == expected_order
    assert result["keySorted"] == expected_order
    assert result["objSorted"] == expected_order
    assert result["pairwiseOk"] is True
    assert all(result["rejectedFast"])
    assert all(result["rejectedFallback"])
    assert result["canonicalParity"] is True
