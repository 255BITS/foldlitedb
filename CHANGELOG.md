# Changelog

Release dates below are UTC publication dates. See the
[step-by-step upgrade guide](https://255bits.github.io/foldlitedb/upgrading.html)
before moving existing databases to 0.7.0. Each version links its GitHub release;
the 0.2.0 release also includes a receipt for its tested distributions.

## Unreleased

### Upgrading

- The document format and bundled portable view modules are unchanged. The
  separate numeric reducer was rebuilt. [Replay persisted bootstraps](docs/upgrading.html#reducer-bootstrap)
  from the original projection frames before switching consumers to its new digest.
- Views that use `RustReducer` replay their retained documents once. External
  projections using it need their original stream available to reread the prefix.
  Check the results and refresh callback snapshots after replay.

### Maintenance

- Update sha2 to 0.11, PyO3 to 0.30 and serde. Rebuild the numeric reducer with
  the existing Rust 1.90.0 toolchain. Ship this change in a new package version,
  separately from the digest-preserving dependency update below.

### Digest-preserving dependency update

- Update uuid, ryu-js and transitive native crates, and compile the bundled views
  with AssemblyScript 0.28.21. The bundled Wasm modules and their digests are
  unchanged in this update, so checkpoints and cursors stay valid.

## [0.7.0](https://github.com/255BITS/foldlitedb/releases/tag/v0.7.0) — 2026-12-22

### Upgrading

- Existing 0.6.0 logs, checkpoints, cursors and marked external projections open directly.
- Raw `changes` requests now reject unknown options, including key selectors
  that earlier versions silently ignored. Existing unfiltered requests,
  snapshot cursors, logs, checkpoints and view modules remain compatible.
- Opening an emptied log whose `.lock` file shows it was initialized now raises
  `DatabaseError` instead of silently starting a new database. Restore the log
  from a backup, or pass `reset=True` to start over. Missing logs, and empty
  files without a completed lock, still open as new databases.
- Recreate persisted `foldlitedb.reducers.bootstrap` values, which name the
  bundled reducer's digest. `RustReducer` projections are unaffected.
- Raise the Node.js versions used for authoring and testing portable views
  to 22.24.0, 24.24.0 and 26.15.0.

### Added

- Add `filtered_changes` for portable views in Rust and Python, and
  `filteredChanges` in the browser. Select one key, a range or a prefix.
  Exact reads seek per-key history. Range and prefix reads bound scanned
  versions and advance across nonmatches, even on empty pages.

### Fixes

- Fix `reset=True`, and an external projection's source or view change, leaving a
  log that could not be opened if the process was killed partway through.
- Fix a killed `migrate` leaving a destination that opened normally but was
  missing batches. The destination now appears only when complete.
- Reclaim the temporary file left by a killed checkpoint. Files named
  `<log>.cache.<uuid>.tmp` left by earlier versions can be deleted while the
  database is closed.
- Fix an external projection failing permanently after 64 consecutive deltas
  once all its groups together exceeded the 8 MiB log frame.
- Keep the 0.6.0 spelling of numbers in log frames and view requests. The
  updated serde_json writes `1e+22` for `1e22`, which could push a batch accepted by an
  earlier version over the 256 KiB request limit during replay.

### Security and maintenance

- Update the native storage engine, Python extension and bundled WebAssembly
  reducer to serde_json 1.0.157 for RUSTSEC-2026-0649, RUSTSEC-2026-0650 and
  RUSTSEC-2026-0659. Rebuild the reducer with the existing Rust 1.90.0 toolchain.
- Add model-based, crash-injection and native/browser differential tests. The
  `test` and `dev` extras now include Hypothesis.

## [0.6.0](https://github.com/255BITS/foldlitedb/releases/tag/v0.6.0) — 2026-12-12

### Upgrading

- Existing `FOLDLOG2` document logs open directly. Allow time for a one-time replay of ordinary callback checkpoints and get a fresh callback snapshot.
- **Use a new dedicated path for `materialize_jsonl_view`** and rebuild from the external stream. The helper refuses to replace an ordinary database, mixed log or unmarked projection from a previous release. Only a verified projection can refresh in place.
- Pass a boolean for `reset`. A supplied generation must be a nonempty string of at most 4096 UTF-8 bytes. Use partial change cursors only to resume changes.

### Fixes

- Keep native file operations tied to the original directory and guard migration cleanup against path replacement. Sync recovered frames before acknowledging retries. Limit Unix log and cache permissions and validate arguments before a destructive reset.
- Bind callback checkpoints, deltas and cursors to typed reference signatures. Normalize numeric state and dictionary order across live updates and replay. Capture mutable keys at emission, use the underlying string for enum selectors and locate callback batches by binary search.
- Validate JSONL replay progress and watermarks, deliver queued overflow gaps and keep consumption anchors aligned even when returning no per-record cursors.
- Validate browser positions before coercion. Restore large playground exports in bounded batches using a separate worker so failed restores leave the active database intact.
- Reject inexact guest integer tokens beyond 64 bits in both hosts. Preserve Rust object identity and ordering with either `serde_json` object backend.
- Upgrade to Wasmi 2.0.6 for fresh Rust consumers and compile eagerly for consistent fuel use. Test custom views near their fuel limits on a cold rebuild. CI now checks independent Rust consumers, the upgrade guide and the SDK guide.

## [0.5.2](https://github.com/255BITS/foldlitedb/releases/tag/v0.5.2) — 2026-12-03

### Python projection, stream paging, and JSON fast paths

- Optimize `read_jsonl_page` (`src/foldlitedb/streams.py`) to compute the 256-byte SHA-256 boundary anchor once per page when `include_cursors=False` (and slice directly when line length `>= 256` with `include_cursors=True`), preserving bit-identical cursors and boundary validation.
- Speed up finite JSON decoding/encoding (`src/foldlitedb/projection.py`, `src/foldlitedb/types.py`, `src/foldlitedb/streaming.py`, `src/foldlitedb/reducers/__init__.py`) with a module-level finite `JSONDecoder`/`scan_once` UTF-8 fast path in `load_json`, reusable thread-safe C `JSONEncoder` fast paths, inlined primitive leaf checks in `_validate_value`/`_clone_value`, UTF-8 decoding in `cursor_offset`, and unsorted fast validation for `Reducer.request` `add` batches.
- Optimize `materialize_jsonl_view`, `RustReducer`, and external callback projections (`src/foldlitedb/projection.py`, `src/foldlitedb/database.py`, `src/foldlitedb/_callbacks.py`) with type-safe memoized key canonicalization, single-pass positioned contribution copy/byte-sizing, cached `RustReducer.identity()`, single-batch `RustReducer.add()` sizing, whole-page `cursor_position` checks, direct `_external_view_keys` lookup (skipping redundant pre-loop `read_groups`), off-event-loop page mapping (`asyncio.to_thread`), `limit=1024` delta-chain restore, trusted internal handoffs, and skipping redundant `.cache` rewrites on clean unchanged warm reopens.
- Existing 0.5.0 and 0.5.1 logs, caches, and portable views remain directly compatible.

## [0.5.1](https://github.com/255BITS/foldlitedb/releases/tag/v0.5.1) — 2026-12-02

- Update the native Python extension to PyO3 0.29.3 and rustix 1.1.6, and refresh the bundled native license notices.
- Existing 0.5.0 logs and portable views are compatible with this patch.

## [0.5.0](https://github.com/255BITS/foldlitedb/releases/tag/v0.5.0) — 2026-11-22

### Portable AssemblyScript SDK and bundled views

- Implement optional ABI v1 `reduce_groups` in the AssemblyScript SDK (`views/assembly/sdk/index.ts`) with opt-in `reduceGroups` descriptor advertising (`"reduce_groups": true`), new-group-only `identity` emission, mutation isolation across `add()` and `finalize()`, direct `OUTPUT` buffer encoding with `{"ok": {"split": true}}` capacity fallback, and depth-0 per-group validation. Opt bundled `metrics` (with non-mutating `finalize()` and single-lookup validation) and `catalogue` into `reduce_groups: true`.
- Collapse the SDK JSON pipeline into a single-pass strict RFC 8259 parser (`views/assembly/sdk/parse.ts`) with zero-escape string slicing, direct UTF-16 escape decoding, a stack-`u64` fast path in `number.ts`, a `hasRun`-guarded `__collect()`, and lowered initial linear memory (`--initialMemory 10`). Rebuild bundled `metrics`, `catalogue`, and `documents` Wasm assets; existing `FOLDLOG2` logs require no migration and automatically rebuild their disposable `.cache` on first open.

### Native Rust engine, storage, and PyO3 bridge

- Optimize native engine hot paths (`native/engine/`) with single-pass payload validation/normalization and lazy `canonical_json` on replay, typed `stage_retained` for replay/rebuild, `HashMap` indexes with borrowed lookup keys (`IdentityLookup`/`PositionLookup`), owned `map_documents` tuples, `query()` key/token reuse, direct JSON string escaping with a `< U+E000` UTF-16 sort skip in `canonical_json`, direct `Map::iter().zip` in `compare_json_keys`, and zero-copy Wasm response parsing/validation.
- Optimize storage and warm reopen (`storage.rs`, `state.rs`) by placing `BufWriter` outside `DigestWriter` in `checkpoint`, using `<= 64 MiB` `from_slice` in `load_checkpoint`, streaming prefix verification in `Engine::open` without buffering all cached batches simultaneously, reusing frame/payload buffers in `BufReader`-backed log scanning, backfilling log headers in place on `append`, and skipping duplicate key re-parsing in `validate_and_index`. Modularize `native/engine/src/` into `json.rs`, `callback.rs`, `state.rs`, and `wasm.rs`.
- Add a direct PyO3 value bridge (`Engine::execute`), yield-time snapshotting `NativeBatch` (`Engine::execute_batch`), and lightweight `Engine::cursor()` (`NativeEngine::current_cursor()`) while keeping `execute_json` 100% backwards-compatible.

### Python API and browser worker

- Speed up Python JSON validation/cloning (`_encode`, `_copy`, `_clone_trusted`), cache `_RegisteredView.signature`, add `CompiledSelector` with O(1) exact-key lookup and single `key_order` computation per key in `_query.py`/`_callbacks.py`, extract callback helpers into `_callbacks.py`, unify `_canonical_json`, and wire `Database` hot paths through the direct PyO3 bridge.
- Replace O(N²) full-`Map` copies in `portable_assets/worker.js` with per-batch overlay staging and atomic rollback, skip redundant validation via `canonicalValidated()`, hoist `TextEncoder` in `client.js`, use binary search (`partitionPoint`) for `documents` and `changes` pagination, and deduplicate `scalarCompare` with a zero-allocation `codePointAt` implementation plus `isWellFormed()` fast path in `host.js`.

### Release automation

- Publish new versions to PyPI and publish the tested source tag to GitHub Releases automatically on `master` merges, and deploy documentation on `master` merges.

## [0.4.2](https://github.com/255BITS/foldlitedb/releases/tag/v0.4.2) — 2026-11-15

### Grouped portable view reduction

- Add optional `reduce_groups: true` support to portable view ABI v1 across the native Rust engine (`foldlitedb-portable-engine`) and browser worker runtime (`portable_assets/host.js` and `worker.js`). Views opting in fold up to 32 groups per fresh Wasm instantiation via `{"op": "reduce_groups", "groups": [...]}` with automatic recursive binary splitting on 256 KiB ABI capacity, Wasmi fuel exhaustion, or explicit `{"ok": {"split": true}}` responses, amortizing linear-memory allocation across high-cardinality batches while preserving fresh-global isolation and identical per-key state/result checkpoints. Bundled views and existing `FOLDLOG2` / `.cache` artifacts remain unchanged.

## [0.4.1](https://github.com/255BITS/foldlitedb/releases/tag/v0.4.1) — 2026-11-10

This release publishes the changes prepared in 0.4.0 and 0.3.3. **0.4.0 and
0.3.3 were not published to PyPI:** the Apple Silicon wheel build referenced the
retired `macos-14` GitHub Actions runner image (`wheels.yml` now uses
`macos-15`). Their GitHub tags are retained without moving them.

## [0.4.0](https://github.com/255BITS/foldlitedb/releases/tag/v0.4.0) — 2026-11-10

### Reproducible reducers and portable SDK hardening

- Build the bundled `reducer.wasm` module reproducibly in-repo from `native/reducer` (`foldlitedb-reducer-wasm`, ABI v1: `mean/v1`, `envelope/v1`, `sum/v1`, `count/v1`, and `finite-scalar-position/v1`) with zero-buffering borrowed deserialization, `scripts/build_reducer_wasm.py --check`, generated third-party license notices, and domain-neutral terminology.
- Harden the AssemblyScript view SDK (`views/assembly/sdk/`) to reject lone UTF-16 surrogate escapes, reject trailing non-whitespace JSON tokens, and cap decimal mantissa scanning at 768 significant digits with a sticky nonzero remainder bit to prevent superlinear big-decimal inputs. Rebuild bundled `metrics`, `catalogue`, and `documents` Wasm modules; opening existing `0.2.0`/`0.3.x` logs with bundled views automatically reconstructs their disposable `.cache` without log migration.
- Enforce exact IEEE-754 double / JS shortest-spelling integer validation on Wasm responses in `portable_assets/host.js`, canonicalize `-0` retained keys and align cursor error types in `portable_assets/worker.js`, and validate empty-coverage bootstrap state keys plus pre-write buffer overlap and post-call failure poisoning across Rust and JS reducer hosts.

### Native storage, PyO3, and Python API

- Allow `Database.migrate(source, destination)` on `FOLDLOG1` logs to skip an incomplete torn final frame directly without requiring a separate open/close pass, allow opening read-only logs inside unwriteable parent directories, load `.cache` checkpoints in a single streaming SHA-256 pass, hash log frames without redundant cloning, enforce the 8 MiB frame limit on `:memory:`, and export `MAX_CACHE_BYTES`.
- Replace English substring exception matching across Rust and PyO3 with structured `EngineError` / `ErrorKind` tuples (`DatabaseError`, `DocumentConflict`, `SourceOrderError`, `CursorExpired`).
- Decouple per-batch callback commits from full-state serialization via incremental `callback_updates`, batch `canonical_keys` normalization across groups, raise the PyO3 request ceiling for checkpoint persistence to 1 GiB, and set `opt-level = 1` on `wasmi` in dev/test Cargo profiles.
- Make `Database.query()` and `Database.rows()` use the optional positional parameter strictly for a registered callback `view_name` (requiring `key=...` for exact key selection), support `Database.get(id=None, *, position=None, source="default")` with strict validation, wire up `batch_size` / `max_batch_bytes` per-group flushing in `materialize_jsonl_view`, append incremental suffix deltas (`"delta": True`) in `Database.projection`, and ship `py.typed`.
- Fix `read_jsonl_tail` exact newline-boundary line retention, validate `sse()` event names against empty/`\r`/`\n`/`:`, wake idle `stream_events` generators immediately on `Subscriber.close()`, `fsync` `repair_jsonl_tail` truncations, handle empty `AppendJournal.sync()`, remove vestigial `MANIFEST.in`, and enforce `rustfmt`, `clippy`, `ruff`, and reducer Wasm reproducibility in CI.

## [0.3.3](https://github.com/255BITS/foldlitedb/releases/tag/v0.3.3) — 2026-11-10

### State machine and lifecycle hardening

- Validate callback `View` definitions before opening or resetting the native storage engine so invalid callback views never truncate an existing log when `reset=True` is passed, and make `View.module` read-only.
- Release native ownership without writing a checkpoint (`{"op": "close", "checkpoint": false}`) when `Database(...)` initialization aborts on a generation mismatch or callback registration error, preserving any existing valid `.cache` sidecar on disk; reject opening an existing non-empty untagged database with an explicit `generation`.
- Consolidate Python callback view state into a cohesive `_RegisteredView` structure with atomic rollback on failed `register()`, enforce re-entrancy guards (`_callback_evaluating`) across lazy group finalization and incremental projection reduction, and pass rebuilt callback checkpoints into `{"op": "rebuild"}` so `Database.rebuild()` writes and syncs `.cache` once with accurate `cache.bytes` reporting.
- Support an explicit `view=` keyword argument on `Database.query()` and `Database.rows()`, reject ambiguous simultaneous positional and keyword key selectors, and prevent guest Wasm `"View rejected operation: ..."` messages from being misclassified as `DocumentConflict` or `CursorExpired`.
- Resolve symlink targets (including dangling symlinks) before validating primary log paths so dangling symlinks cannot target reserved `.cache` or `.lock` sidecars, allow read-only `FOLDLOG1` and migration source logs to open without write permissions or in-place tail truncation, skip reading obsolete checkpoints when `reset=True`, and validate ABI input/output buffer disjointness in native and JS reducer hosts.
- Preserve caller watermark dictionaries in `stream_events`, emit `gap` without a false `ready` frame when a subscriber overflows during replay, terminate closed subscriber loops cleanly, reject boolean `max_bytes` in `read_jsonl_tail`, and mark `AppendJournal` failed on `sync()` verification errors.

## [0.3.2](https://github.com/255BITS/foldlitedb/releases/tag/v0.3.2) — 2026-11-03

### Native execution

- Upgrade the native Wasm interpreter from Wasmi 0.47.2 to 2.0.0 and use direct instantiation for import-free modules. Keep fresh instances for portable operations, guest validation, memory bounds, and deterministic fuel interruption.
- Retain the Python API, ABI v1, bundled module bytes, document log and cache formats, and compatible 0.3.1 cursors. No migration is required from 0.3.1.
- Wasmi 2.0 meters fuel by input Wasm operations. Applications supplying custom numeric reducer fuel budgets should recalibrate them; exhausted reducer instances remain unusable.
- Calibrate the bounded portable operation budget to 500 million Wasmi 2.0 units for near-capacity requests. The previous 100 million-unit budget rejected the new 249,882-byte fixture on both interpreter versions; accepting it broadens the measured workload envelope. Bundled numeric reducers keep their configurable 50 million-unit default.
- Add regression coverage for fuel exhaustion, fresh guest state, memory growth limits, and supported maximum-sized workloads, and refresh native dependency notices.

## [0.3.1](https://github.com/255BITS/foldlitedb/releases/tag/v0.3.1) — 2026-11-03

This release includes the range-query changes prepared for 0.3.0. **0.3.0 was
not published to PyPI:** its Windows validation caught test fixture encoding and
open-log locking assumptions. Its GitHub tag is retained without moving it.

### Queries

- Add ascending range queries with `start_key`/`end_key` and inclusive or
  exclusive endpoints, plus string and structural array `prefix` selection.
- Expose the same selectors in Python `query()`/`rows()`, named callback views,
  and the browser worker. Ranges return existing per-key results; query-time
  reduction across selected keys is not implemented.
- Order keys by JSON type, numbers numerically, strings by Unicode codepoint,
  and compound keys recursively. This replaces serialized-JSON row ordering;
  string collation is binary rather than CouchDB's ICU ordering.
- Bind versioned query continuations to the complete selector and snapshot.
  Preserve stable pages during ingestion and allow page-size changes. Reject
  changed selectors and legacy query tokens explicitly.
- Maintain a derived ordered native query index without changing canonical
  group identity, ingestion order, or sequence allocation. Existing 0.2.0 logs
  and compatible caches require no migration; snapshot/change cursors and
  document pagination remain compatible. Start a fresh query traversal after
  upgrading from 0.2.0.

### Documentation

- Add this consolidated history and a dedicated upgrade guide with backup,
  migration, verification, cutover, rollback, and compatibility steps.
- Document range/prefix semantics, executable examples, and the 0.2.0-to-0.3.1
  query compatibility steps. Include the changelog in source distributions.

### Cross-platform verification

- Read the shared Unicode query fixture explicitly as UTF-8 and compare log
  bytes after releasing the database's Windows ownership lock.
- Run the Windows Python 3.11 installed-wheel/source-rebuild checks on every
  pull request and mainline push, alongside the existing Linux checks.

## [0.2.0](https://github.com/255BITS/foldlitedb/releases/tag/v0.2.0) — 2026-11-03

### Compatibility and migration

- New databases use `FOLDLOG2`. Existing `FOLDLOG1` logs remain readable, but
  appends require `Database.migrate(source, destination)` into a new file. Copy
  migration preserves source bytes, document identities, and original batches.
- Primary filenames ending in `.cache` or `.lock`, or containing `.cache.`, are
  reserved for sidecars, case-insensitively.
- Sources beginning `_` are metadata: both native and browser hosts retain them
  and advance source progress without contributing to views.
- A primary Python callback view now supplies `query()` and `rows()` results.
  Callback `preview()` and `changes()` explicitly reject unsupported operations.
  Portable Wasm views keep those operations.
- Callback descriptors govern cache reuse. Changed view/reducer versions or
  references reconstruct ordinary views and invalidate external projection
  progress together with derived state.

### Correctness and durability

- Hold native ownership locks throughout reset and validate modules before
  destructive changes. Prevent checkpoints from overwriting another log through
  a sidecar name collision.
- Persist predecessor hashes in log frames to detect omitted, reordered, and
  cross-log spliced frames. A predecessor chain alone cannot detect removal of
  a complete final suffix without an independently trusted end boundary.
- Route callback appends through native acceptance and deduplication. Stage all
  maps, reducers, and finalizers before durable commit; recover disposable
  callback caches from original batches after reopen or cache loss.
- Bound `ingest` iterator consumption and snapshot each yielded payload. Protect
  callback mutation guards, isolate named snapshot cursors, and preserve ordered
  contributions when external projection keys have equivalent JSON numbers.
- Align native/browser payload depth and relocated Wasm output-buffer checks,
  with a shared conformance corpus and rebuilt portable modules.

### Verification and operations

- Run core checks on pull requests and on `develop`/`master`, with broader weekly
  interpreter and platform coverage.
- Add storage I/O failure injection, a real legacy-log migration fixture, and
  native/callback lifecycle tests against independent results.
- Record replay, latency, and memory measurements at 1,000, 10,000, and 100,000
  documents. These fixtures do not establish a universal capacity limit.
- Verify five wheel platforms and a rebuilt source archive before publication;
  attach a receipt with the tested distribution hashes to the release.

See the [engineering review and resolution](reports/review-2026-11-02.md) and the
[upgrade guide](https://255bits.github.io/foldlitedb/upgrading.html#before-you-start).

## [0.1.4](https://github.com/255BITS/foldlitedb/releases/tag/v0.1.4) — 2026-11-02

- Upgrade `wasmi` to 0.47.2 to address
  [GHSA-g4v2-cjqp-rfmq](https://github.com/wasmi-labs/wasmi/security/advisories/GHSA-g4v2-cjqp-rfmq).
- Reject native JSON integers that cannot be represented exactly as doubles,
  matching Python validation rather than silently rounding them.
- Export Rust limit constants and make limit errors identify the operation,
  observed size, and limit.
- Expose writer health through `writer_poisoned()`, `is_writable()`, and stats;
  release ownership even if the final cache checkpoint fails.
- Require the documented patched Node runtime range for view authoring.

This release includes changes prepared for 0.1.3. **0.1.3 was not published
separately.**

## [0.1.2](https://github.com/255BITS/foldlitedb/releases/tag/v0.1.2) — 2026-10-20

- Batch external projection reductions across source pages.
- Keep projection logs compact by avoiding duplicate raw source frames.
- Cache finalized group results across queries.

## [0.1.1](https://github.com/255BITS/foldlitedb/releases/tag/v0.1.1) — 2026-10-20

- Add native `wasmi` reducers and historical view materialization.

## [0.1.0](https://github.com/255BITS/foldlitedb/releases/tag/v0.1.0) — 2026-10-20

- First PyPI release: immutable JSON document logs, atomic batches,
  source-scoped identity, retry-safe imports, and rebuildable map/reduce views.
- Expose the Rust storage/Wasm engine through Python `Database` and `View`,
  including snapshots, change feeds, and disposable cache checkpoints.
- Bundle metrics/catalogue modules and a browser worker using the same view
  bytes.
- Publish Python 3.11+ native wheels for Linux x86-64/ARM64, macOS Intel/Apple
  Silicon, and Windows x86-64, plus a source distribution.
