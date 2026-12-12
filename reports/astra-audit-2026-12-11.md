# Astra engineering audit of Foldlite DB

**11 December 2026** · Version **0.5.2** · `develop` at `3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300`

This report records the original 0.5.2 findings. See the [0.6.0 changelog](../CHANGELOG.md) for fixes and upgrade guidance.

## Assessment

**Fix the five P1 findings before relying on the affected paths for durable storage or reproducible views.** Two operations deleted unrelated source data in disposable test directories. A named retry succeeded without a successful sync of the recovered log frame. Two callback cases produced different answers from the same retained documents depending on checkpoint history.

The standard suites passed all 526 tests across Python, Rust, Chromium and Node. The native engine already [validates the module before opening storage](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/lib.rs#L223-L229) and [publishes staged updates after append](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/lib.rs#L557-L566). Keep those guarantees. Extend the tests to check which files survive a failed operation, which file actually gets synced, and whether a cached reopen and full replay agree with the live result.

| Priority | Count | Meaning in this review |
| --- | ---: | --- |
| P1 | 5 | Observed source loss, missing durability guarantee, or failure of callback reconstruction |
| P2 | 14 | Incorrect results, unsafe input handling, deployment or scaling problems under specific conditions |
| P3 | 1 | Inconsistent instructions for users and contributors |

**Immediate precautions.** Give each external projection a dedicated disposable path. Use absolute paths for new logs and migrations, and keep a closed backup before migration. After an uncertain write, retain the upstream records until durability is established. For callback deployments, compare a cached reopen with a replay on a copy of the log before trusting changed references or large integer accumulators.

## P1 findings

### A01. The JSONL projection helper can erase an ordinary database

An untagged database with documents raises `GenerationMismatch` when opened with a generation. [The materializer](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/projection.py#L268-L295) catches that exception and immediately retries with `reset=True`. [The generation check](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/database.py#L347-L357) establishes no ownership by the projection helper. The descriptor mismatch path also closes and reopens destructively.

**Reproduction.** In a temporary directory, create a normal database at `path`, add one metric with ID `original`, and close it. Using the existing [projection test helper](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/tests/test_projection_cache.py#L26-L58), run `asyncio.run(materialize(path, [], []))`. It returned `()`. Reopening showed only `_meta/_generation` and `get("original")` returned `None`. Even an empty external stream triggered the loss. The caller never requested a reset.

**Fix and test.** Mark projection stores explicitly. Under the same ownership lock, verify the store identity and reject ordinary, mixed or unrecognized logs before any automatic replacement. Validate the proposed view first. Assert byte-for-byte preservation of unrelated logs and retain coverage for legitimate generation changes.

### A02. A working-directory change can redirect migration cleanup to a different log

[Path resolution](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/storage.rs#L221-L245) canonicalizes existing files but can return a relative path for a new file. The engine [retains that path](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/storage.rs#L449-L459). On a failed copy, [cleanup](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/storage.rs#L499-L528) resolves it again against the process's current directory.

**Reproduction.** In two temporary directories, place an unrelated closed database at `B/copy.fold`. Start a migration in A using a relative destination `copy.fold` and an absolute source. After A's copy begins, change the process directory to B and induce a write failure. On Linux, a 3 MiB file-size limit on a roughly 4 MiB copy produced this outcome.

| Path | Expected after cleanup | Observed |
| --- | --- | --- |
| `A/copy.fold` | Partial destination removed | Partial file remained |
| `B/copy.fold` | Unchanged | Existing database deleted |

The same defect affects ordinary [checkpoint replacement](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/storage.rs#L660-L702). Opening a new relative log in A and closing it from B overwrote B's same-named cache with A's payload. B's log survived, but its next open rejected the cache and expired its cursor.

**Fix and test.** Resolve both migration paths against one captured working directory before I/O. Anchor new files to their resolved parent and retain that location for locking, checkpointing and cleanup. Verify the destination still identifies the created file before removal. Exercise both directory changes with a deterministic failure after destination creation.

### A03. An identical retry can succeed without a successful log sync

The [recovery instructions](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/docs/api.html#L264) advise reopening and retrying by identity after an uncertain append. A full frame can be visible when [the append sync fails](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/storage.rs#L896-L912). [Recovery](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/storage.rs#L858-L872) syncs only when truncating a torn tail. With a complete frame, both [direct](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/lib.rs#L557-L567) and [prepared](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/lib.rs#L601-L614) retries skip writing when every document is already present.

**Reproduction.** Start with one synced batch. After the second named batch was written, a debugger forced the next log `fsync` to return an error before executing. The writer reported an uncertain outcome and became poisoned. Close reported an error and released ownership. Reopen found two complete batches. Retrying the second returned `inserted=0, replayed=1, sequence=4`. A trace of `fsync` and `fdatasync` through clean close showed successful syncs only for a cache temporary file and directory. This demonstrates a missing durability step. Physical power loss was not simulated.

**Fix and test.** Require a successful sync of the verified writable log before acknowledging recovered records, and propagate recovery sync failures. Extend the [existing append failure test](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/storage.rs#L984-L1029) to assert a successful log sync between the injected failure and retry success. Also fail that recovery sync and require the retry to remain unacknowledged.

### A04. Changing a callback reference can silently drop untouched groups

[Python registration](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/database.py#L673-L692) and [external projection restore](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/_callbacks.py#L299-L324) use Python value equality. It treats `1`, `1.0` and `True` as equal. [Native checkpoint merging](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/callback.rs#L97-L113) distinguishes these representations and replaces a mismatched checkpoint with the incoming delta. The delta contains only changed groups.

**Reproduction.** Use the same counting view across three clean opens of a temporary log. Map each document to `(document.payload, 1)` and sum by key. Only the reference value changes.

| Open | References | Operation | Visible keys |
| --- | --- | --- | --- |
| 1 | `{"a": 1}` | Add `"a"` and close | `a` |
| 2 | `{"a": 1.0}` | Add `"b"`, save the query cursor and close | `a, b` |
| 3 | `{"a": 1.0}` | Query with the saved cursor | `b` |
| 3 | unchanged | Rebuild and query again | `a, b` |

Both source documents survived. A separate `1` to `True` test changed a multiplier via the references. The external projection returned stale totals of 2 and 3 where a fresh projection returned 4 and 6.

**Fix and test.** Use one type-sensitive descriptor representation for signatures, restore, delta merging and external progress. A mismatched delta must trigger replay or require a complete replacement. Test numeric and boolean changes with at least one untouched group and compare the saved snapshot before and after reopen.

### A05. A cached numeric fold can accept a batch that cold replay rejects

[Callback staging](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/_callbacks.py#L154-L160) retains the [validated Python integer](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/types.py#L363-L370). For an exact integer outside the native 64-bit range, the [Python bridge](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/python/src/lib.rs#L53-L73) persists a double. The next fold step therefore sees different arithmetic after a cached reopen.

**Reproduction.** Map every document to one key with its payload as the contribution. Use `OrderedFold(0, lambda s, v: s + v[0] * v[1], version="1")`. Append `[2**32, 2**32]`, close, reopen with the cache, then append `[1, 1]`. Both appends succeeded. The restored float rounded away the increment. Both `rebuild()` and a subsequent reopen without the cache failed because the integer `2**64 + 1` was inexact.

A second fold used `(s + 1) - s` on a final null payload. With the same first batch, the cached path returned 0 and replay returned 1. Every result in this second case is representable.

**Fix and test.** Normalize callback state recursively to its persisted numeric representation before publishing it or passing it to the next step. Apply the same rule during replay and finalization. Compare uninterrupted execution, a checkpoint between batches, explicit rebuild and cache loss for both examples.

## P2 findings

### Storage and reads

**A06. Invalid constructor arguments can truncate a log.** [Database initialization](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/database.py#L339-L349) tests the truthiness of `reset` and validates `generation` after [native reset](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/storage.rs#L375-L388). On separate populated fixtures, `reset="false"` silently opened an empty database and `reset=True, generation=""` raised a validation error after clearing the database. Both cases involve invalid arguments. Require a boolean reset flag and validate the generation before opening the engine. Assert that invalid arguments leave the log and sidecars unchanged.

**A07. Reopening can widen cache permissions.** On Linux, creating and closing a database under umask `077` produced mode `0600` for both log and cache. Reopening and closing without any writes under umask `022` left the log at `0600` and changed the cache to `0644`. The cache contained the full test payload. [Checkpoint creation](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/storage.rs#L660-L669) uses default permissions for the new temporary file and [renames it into place](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/storage.rs#L693-L702). Create the temporary file with restrictive permissions from the start. Test that checkpoint replacement preserves stricter log and cache access restrictions.

**A08. A change cursor can expose half a batch as a complete snapshot.** Append metrics `a` and `b` in one batch. In Python, `p = db.changes(since=0, limit=1)` returned an incomplete page at sequence 3. `db.query(cursor=p.cursor)` returned only `a` with `complete=True`. Chromium reproduced the same result. [The contract](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/docs/concepts.html#L69) allows a change page to split updates, but the only committed snapshots here are empty and `a, b`. This requires passing a change cursor to a snapshot read. Validate snapshot boundaries in [Rust](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/lib.rs#L711-L768) and [the worker](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/portable_assets/worker.js#L210-L249), while preserving the ability to resume `changes` at an intermediate sequence.

**A09. Equivalent Python read APIs can select different keys.** Define `class Metric(str, Enum): A = "a"`. Insert metrics keyed by `Metric.A` and the literal `"Metric.A"` with values 1 and 99. [`query(key=Metric.A)`](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/database.py#L756-L769) returned the first group. [`rows(key=Metric.A)`](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/database.py#L787-L802) returned the second. [The Python copy](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/types.py#L339-L355) calls the enum's display conversion, while [the bridge](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/python/src/lib.rs#L90-L94) reads the underlying string. Preserve the base string value in selectors and nested object keys. Test both read APIs with string subclasses that customize `__str__`.

### Callback behavior and replay cost

**A10. Reusing a mutable mapper key merges distinct emissions.** [Emission collection](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/_callbacks.py#L92-L112) copies contributions immediately and saves key references until the mapper finishes. A generator yielded `(["a"], 1)`, mutated that same list to `["b"]`, then yielded it with 2. A summing fold returned one group `["b"] → 3`. Snapshot the key at each yield, before reducer preparation, and test reused lists and nested dictionaries.

**A11. Full callback replay does quadratic work in the number of batches.** [Python replay](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/_callbacks.py#L327-L338) requests one batch per call. [The engine](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/lib.rs#L623-L645) scans the batch list from the start to validate the snapshot and coverage on each call, then performs a binary search. On an in-memory database, registering an empty callback under a new version took the following times. Each batch held one metadata document so the mapper and reducer were skipped.

| Batches | 5,000 | 10,000 | 20,000 | 40,000 |
| --- | ---: | ---: | ---: | ---: |
| Registration time, one local run | 28 ms | 80 ms | 268 ms | 1,049 ms |

Use a direct check for the current sequence and binary search for historical boundaries. Reuse the coverage index to locate the next batch. Track scaling across many small batches separately from portable Wasm replay.

### JSONL paging and server-sent events

These findings affect the separately imported `foldlitedb.streams` and `foldlitedb.streaming` helpers. The native `Database.changes()` path is independent.

**A12. A stale replay watermark can cause endless reads or deliver a replacement file.** [The replay loop](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/streaming.py#L129-L162) compares byte offsets and validates the newly reached cursor at the end. Start with an allowed missing-file cursor at offset 0, create `1\n` and capture its watermark at 2. Replace the file with `2345\n` before replay. Every read returned end offset 5 and the loop immediately broke without advancing. The probe stopped after ten identical reads despite `replay_limit=1`. Replacing the file with `3\n` instead emitted frame 3 and `ready` under a new file identity. Validate the original watermark and bind replay to its file generation. Require strictly increasing offsets and emit `reset_required` on an unreachable boundary or changed source.

**A13. A slow live subscriber can miss its overflow notification.** With `Subscriber("s", max_items=1)`, consume `ready` and one live frame. While the generator is paused at that yield, offer two more frames. [Overflow](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/streaming.py#L64-L75) queues a `gap` event and closes the subscriber. [The generator](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/streaming.py#L167-L188) then exits with the gap still queued. Let the existing closed-and-empty check drain the queue first. Assert one gap followed by end of stream for item and byte overflow.

**A14. The JSONL fast path supplies a stale anchor to callbacks.** Read `1\n2\n` and have `consume` copy the current anchor into an application cursor field. On the second call, both modes reported offset 2. With `include_cursors=True` the anchor was the hash of `1\n`. With the default mode it was the hash of the empty prefix. This also changed the final encoded application cursor. [The two loops](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/streams.py#L80-L123) update the anchor at different times. Keep offset and anchor consistent at every callback and make only per-document encoding optional. Compare the callback-visible states as well as the final cursor in regression tests.

### Browser and portable views

**A15. Browser appends coerce invalid positions into valid replay identities.** [The client](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/portable_assets/client.js#L78-L84) adds an array index before [worker validation](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/portable_assets/worker.js#L128-L136). Even for a single append, `false` and `null` become 0 and `true` becomes 1. In Chromium, adding the same payload with `position: false` after a normal append returned the existing ID and left the count at one. Direct `ingest` rejected the invalid position. Validate any supplied starting position as a nonnegative safe integer before arithmetic and test unchanged state on rejection.

**A16. The playground can reject its own export after reload.** Import two separate one-record files with a metric and a 132,000-character notes field each. Export, reload and import the download. The 14-record, 266,418-byte file met the UI limits, but [the importer](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/docs/static/playground.js#L64-L85) submitted it as one batch. Chromium reported `Request exceeds 262144 bytes` and retained only 12 sample documents. The exported records were intact. [The existing test](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/tests/browser/test_portable_browser.py#L329-L335) reimports into the same worker, where duplicate records skip mapping. Preserve batch boundaries or restore in bounded batches in a separate worker, switching only after success. Test [the advertised round trip](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/docs/playground.html#L66) after a reload.

**A17. Both hosts can merge distinct integer keys emitted by a custom Wasm view.** A test module based on the [guest fixture](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/tests/browser/test_portable_browser.py#L665) returned literal keys `18446744073709551617` and `18446744073709551618`. Neither is exact nor the shortest JavaScript spelling allowed by [the ABI](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/docs/portable.html#L203). Both hosts accepted them as the same double and committed one group. [Rust parses first](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/runtime.rs#L208-L215), losing the [original integer spelling](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/json.rs#L28-L39). [JavaScript skips the check](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/src/foldlitedb/portable_assets/host.js#L252-L261) outside the signed/unsigned 64-bit interval. Validate raw integer tokens before conversion and add shared tests on both sides of those bounds, including valid shortest spellings.

### Embedding the Rust engine

**A18. A new Rust consumer cannot resolve the pinned Wasmi release.** In a fresh binary crate with only a path dependency on `native/engine`, `cargo generate-lockfile` failed with `version 2.0.0 is yanked`. [The exact pin](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/Cargo.toml#L16) blocks [direct embedding](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/docs/api.html#L267). [Wasmi's release page](https://docs.rs/crate/wasmi/2.0.0) confirms the withdrawal. [Cargo's resolver rules](https://doc.rust-lang.org/cargo/reference/resolver.html#yanked-versions) explain why the repository lockfile and Python builds still worked. Move to a compatible available release, refresh the lockfile and notices, rerun fuel and replay tests, and add a clean consumer build without an inherited lockfile.

**A19. A consumer's JSON feature can change object equality and query results.** With a lockfile seeded from this repository, enable `serde_json/preserve_order` in an external Rust consumer. Replaying ID `d` with the same payload members in reverse order raised a conflict. With the [query fixture](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/tests/fixtures/query_keys.json), `{"a":10,"b":0}` returned a row and `{"b":0,"a":10}` returned none. [Canonical encoding](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/json.rs#L227-L250) and [query collation](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/native/engine/src/query.rs#L45-L56) assume sorted map iteration. Ensure the required UTF-16 order for canonicalization and Unicode scalar order for comparison independently of dependency features. Run the fixture in both consumer configurations.

## P3 documentation finding

**A20. The upgrade and SDK guides disagree with current package metadata.** The [upgrade guide](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/docs/upgrading.html#L1-L14) mentions 0.5.2 but still directs readers to install 0.5.0. The [SDK guide](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/views/README.md#L8-L32) says Node 20+ and exactly two modules. [The package](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/views/package.json#L18) specifies a narrower range and [the build](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/views/scripts/build.mjs#L44) includes the internal `documents` module. Update the current instructions, label historical steps explicitly and extend [the metadata checker](https://github.com/255BITS/foldlitedb/blob/3837645ea86f4a7ee5b3a9c96a9dcb0d7e554300/scripts/check_release_metadata.py#L33-L47) to cover both guides.

## Verification and limits

The review used tracked files at the commit above. Builds ran from a temporary `git archive` export. The pre-existing untracked `worktrees/` directory was excluded. All data-loss tests used disposable fixtures. The original review changed only this report.

| Local checks | Result |
| --- | --- |
| Linux x86-64, Python 3.15.0, Maturin 1.15.0, Cargo 1.90.0 | Locked release wheel built and installed in an isolated environment |
| Installed wheel, `python -I -m pytest` against the exported tests | 396 passed |
| Fresh source archive, separate locked release build and install | Same 396 tests passed again |
| Rust engine and reducer crates, `cargo test --locked` | 85 engine and 2 reducer tests passed |
| Browser suite, Chromium 158.0.8127.18 | 27 passed |
| Node 22.23.4, locked npm dependencies | 16 passed and all three portable Wasm builds matched |
| Rustfmt, Clippy with warnings denied, Ruff, release metadata, native notices and reducer Wasm reproducibility | Passed |
| Documentation build and `check_docs.py --execute --browser` | 7 pages, 180 local links, 19 Python examples and desktop/mobile checks passed |
| Native replay smoke test on tmpfs | 256 documents in batches of 64 plus 8 suffix records. Log preservation and result checks passed |

The test count excludes the repeated source-archive run and the targeted probes. The review did not run the Windows, macOS, ARM64 or full Python-version matrices, publish artifacts, inspect hosted CI settings, or simulate physical power loss. The timing sample measures one local workload. It does not establish production capacity.
