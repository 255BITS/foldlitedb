# Foldlite DB design

Foldlite DB derives live views from immutable documents. Its computation model is
inspired by CouchDB: map each document into keyed contributions, then reduce each
key. Its persistence model is a Rust append-only document log with a disposable
cache. Python exposes that engine directly. One compiled WebAssembly module
contains the full map and reducer, and runs unchanged in the native host and a
browser worker.

## Separate facts from derived state

The document log is the persistent source for this engine. Accepted documents are
immutable. An identical replay is a no-op; conflicting reuse of an identity or
source position is an error. Changes in a domain are new documents, rather than
mutations of old observations.

Document indexes, source checkpoints, group states, finalized results, and change
history are derived from those facts and the exact view module. They can be
reconstructed. A cache is useful only while its dependencies can be verified:
format version, document-log identity, committed prefix and digest, and compiled
module digest. Missing, corrupt, or incompatible cache data cannot silently
become authoritative.

Applications must back up the document log and computation artifacts, or retain
an external authoritative document stream with stable identities and order.
Deleting a cache is safe; deleting the only copy of the log is data loss. A
reference version is insufficient to reproduce a lost reference snapshot; any
reference data needed by a deterministic view must remain reproducible.

## Native durability

`native/engine` owns storage and Wasm execution. The path passed to `Database`
is a log file; `.cache` and `.lock` siblings hold an optional cache checkpoint and
an operating-system lock. One active owner may open a persistent log. `:memory:`
uses the same computation without persistent files or durable acknowledgements.

The engine resolves file paths at open or migration time. Later directory
changes cannot redirect sidecars or migration cleanup. On Unix, new log files
and cache replacements are limited to owner read/write access. A replacement
also respects stricter permissions on the log and prior cache.

New logs use FOLDLOG2 with an identity, payload checksums, and a persisted
predecessor digest in every batch frame. Omitted, reordered, and cross-log
spliced unchanged frames fail verification. Complete final-suffix removal needs
an independently trusted end boundary and cannot be proved by a predecessor
chain alone. FOLDLOG1 logs open read-only; Database.migrate(source, destination)
verifies and copies their original batches to a new FOLDLOG2 log without changing
the source or replacing an existing destination. The copy is built under a reserved
sidecar name and linked to its final name only when complete and synced, so a
killed migration leaves no destination and can be repeated. The source format does not contain a view-module dependency.

Creation and reset clear the lock marker, empty the log, write and sync the new
header, and then restore the marker. After a crash, an incomplete marker beside
an empty or partial header identifies an interrupted initialization, which
the next open restarts. An empty log or partial header beside a complete marker is
reported as data loss; an explicit reset can start over. A missing log is created.

An ingestion operation validates identities, source order, limits, mapping, and
reduction before writing. The engine appends the complete frame and syncs it
before acknowledging the batch, then exposes its already-computed derived state.
A failed validation or view operation cannot commit a batch prefix. An I/O error
can leave commit outcome uncertain, as with any durable append; reopen and retry
using explicit document identities rather than assuming a failed acknowledgement
means absence. Until then the writer is poisoned: it refuses appends and
checkpoints while reads continue. `Engine::writer_poisoned()` and the
`log.writer_poisoned` stat report this so applications can surface health and
reopen.

Opening verifies the complete log. A writable reopen syncs nonempty verified
logs before a retry can be acknowledged as an existing batch. An incomplete final frame can be discarded
as an interrupted append. A complete frame with corrupt checksums or invalid
content is an error; the engine does not skip committed source data. Frame size
is bounded to 8 MiB. The ordinary map-request limit is smaller and often limits a
batch first.

`checkpoint()` writes an atomic derived snapshot, and graceful `close()` also
checkpoints. Checkpoints are not written after every ingestion. Encoded cache
snapshots are limited to 1 GiB. A killed checkpoint can leave one
`.cache.tmp` file, which the next writable open removes. Checkpoint errors, including on close, are reported;
they do not undo already-synced document batches. A failed close still releases
the native handle. A valid snapshot
must match the log identity, exact module digest, and verified prefix. The host
loads it and replays only the original suffix batches through Wasm. A missing,
invalid, or different-module cache triggers a full rebuild from the log.

A checkpoint is a performance hint: failure or absence must not change the
meaning of accepted documents. Its checksum and verified log prefix detect
accidental corruption and stale files; they are not an authenticity guarantee
against an adversary who can rewrite local files and checksums.

## Rebuild as the ordinary computation path

Live ingestion and replay use the same map, grouping, ordered fold, and finalizer.
Rebuild preserves accepted document order and original batch boundaries. That
also preserves batch-dependent engine sequence allocation; a separate export and
re-import with different boundaries need only preserve view state and results.

`rebuild()` discards derived state, replays the log, creates a new cursor
generation, and checkpoints it. Opening the same log with a changed module does
the same reconstruction automatically. Neither operation rewrites documents.
An unchanged valid cache preserves its generation across reopen; cursor consumers
must obtain a new snapshot after reconstruction.

Rebuild cost is a linear read of the log plus Wasm work for uncached documents
and their emissions. A valid cache avoids Wasm execution for its verified prefix,
but opening still reads that prefix to validate it. There is no unmeasured
throughput promise. Current documents, indexes, grouped states, and change history
grow in host memory; bounded per-call Wasm memory is not a total-memory bound.
Compaction, incremental checkpoint formats, and multiple native views remain
future work rather than implicit capabilities.

## Identity and order

The public input is a `Document(id, payload, position, source)`. Payloads are
finite JSON. `add` can generate IDs and source positions; `add_many` resolves one
atomic batch. Generated IDs are stable only after resolution, so an unnamed
retry creates another observation. External sources can provide their own IDs
and monotonically increasing positions with gaps. Positions start at zero when
assigned automatically and are scoped to a source.

An identical named append reuses its original position even after later records
arrive. A supplied source position can also identify a replay without a supplied
ID. Reusing an ID or position with different content fails. Previously unseen
positions behind the source checkpoint fail. Source progress and document
acceptance are one logical commit.

Per-key reduction follows ingestion order, including within a batch. Source
positions do not sort documents across sources, and timestamps do not reorder a
fold. Applications choose domain order before ingestion. Maps receive payloads;
identity, deduplication, positions, and transaction boundaries belong to the host.
Any domain metadata a view needs belongs in its explicit payload or declared
reproducible module data.

## Portable computation

A view exports `descriptor`, `map`, `identity`, `add`, `finalize`, and optionally
`merge` through ABI v1. AssemblyScript is the first SDK; the ABI does not require
that source language. A map returns zero or more JSON key/value contributions.
The host partitions by canonical keys and supplies ordered contributions to the
module's reducer.

State is explicit. Fresh Wasm instances prevent module globals from carrying
state between requests. Views must not depend on clocks, randomness, mutable
external data, or request boundaries. Splitting one ordered contribution sequence
across successive `add` calls must produce equivalent state. Implement `merge`
only when independently covered compatible states can be combined correctly;
an ordered lifecycle fold need not be mergeable.

A descriptor may opt in to `reduce_groups: true`. The optional operation accepts
up to 32 independent previous-state/contribution groups and returns their new
states and finalized results in request order. An omitted previous state asks
for identity; null remains an ordinary state. Opt-in views must produce equivalent
results across operation/chunk boundaries and retries, without dependence on
other groups, hidden globals, or JSON object member enumeration order, and must
isolate mutating finalizers from retained state. New-group responses include the
serialized identity for host validation. Host chunks obey the existing byte,
data-depth, memory, and fuel bounds; exact capacity signals (`{"split": true}`)
or native fuel exhaustion split a chunk recursively, and singleton capacity
falls back to ordinary `identity`/`add`/`finalize` operations. Other failures
reject the staged batch atomically. Legacy descriptors retain separate
fresh-instance calls.

The exact module SHA-256 binds cached state to computation, state schema, compiler,
and SDK runtime. Human-readable view and state versions explain changes but do
not override a changed digest. Preserve the previous module to reproduce its
previous result. Opening the same documents with another module is a new derived
view and invalidates old cursors.

Modules have no host imports. ABI requests and responses are limited to 256 KiB,
linear memory to 16 MiB, and native execution to a fuel budget. Ingestion is
bounded to 1024 documents and 4096 emissions per batch. JSON nesting is bounded
to 64 levels. Python releases the GIL while the native engine runs. These limits
isolate individual operations; they do not bound accumulated host storage. The
Rust crate exports them (`ABI_BUFFER_BYTES`, `MAX_BATCH_DOCUMENTS`,
`MAX_BATCH_EMISSIONS`, `MAX_LOG_FRAME_BYTES`, `MAX_JSON_DEPTH`,
`MAX_SAFE_INTEGER`) so embedding applications can pre-validate, and a limit error
names the operation, the size, and the limit rather than a host-specific API.
The native engine measures its own number spelling (`1e16`, `1.0`), which is kept
stable across releases so an accepted batch always replays.

Native execution uses Wasmi 2.0.6 with eager compilation so first and
repeated calls on fresh stores pay the same guest fuel cost. Each portable operation,
including module startup, receives 500 million fuel units; bundled numeric
reducers retain their configurable 50 million-unit default per request and
50 million-unit startup budget. These units count input Wasm operations and
cannot be compared directly with budgets from Wasmi 0.47.2. A 249,882-byte map
request containing 1024 metrics with padding consumed 348,731,825 units in the
[calibration fixture](https://github.com/255BITS/foldlitedb/blob/master/reports/wasmi-2.0-calibration-0.6.0.json). The bounded portable budget admits that fixture; arbitrary
views and inputs can still exhaust fuel before reaching other limits. Numeric
reducer instances remain poisoned after exhaustion and must be replaced.

JSON numbers follow finite IEEE-754 double semantics in both hosts. The native
engine, like Python before it, rejects integers that cannot be represented
exactly as doubles (`int(float(n)) == n`) instead of rounding them. It checks
payloads and keys during ingestion validation, before mapping or any durable
write. A view response integer must be exact or the shortest JavaScript spelling
of a double, as `JSON.stringify` emits. Accepted integers above 2^53 - 1 are
returned with floating-point spelling. Source positions
and engine sequences stay within JavaScript's nonnegative safe integer range.
Canonical object keys and numeric formatting agree across hosts. Floating-point
addition is not associative, so arbitrary merge trees can change rounding.

## Reads and cursor generations

A snapshot identifies a database generation, module digest, and committed
sequence at a complete batch boundary. A change cursor within a batch
can resume changes but cannot identify a snapshot. Bounded pages retain a stable prefix while ingestion continues. Change
pages return complete resulting key states after a cursor, coalesced per key
within each batch. Zero-emission documents still advance progress. Sequence is
not a document count: inserted documents and changed group states allocate it.

Queries select one exact key, a bounded or open-ended ascending range, or a
string/array prefix. Bounds are inclusive by default. Explicit null is a key or
bound; omission means unbounded. Prefixes match strings by leading characters
and arrays by complete leading elements, including exact-length arrays. Empty
prefixes match all keys of their own container type. Selectors are mutually
exclusive. Reversed ranges are empty. Queries return already-maintained per-key
state and results, with no query-time reduction or grouping across keys.

Query collation is `null < false < true < numbers < strings < arrays < objects`.
Numbers compare numerically, strings by Unicode scalar/codepoint order, and
arrays recursively and lexicographically, with a shorter equal prefix first.
Objects compare their members in codepoint-sorted name order, comparing each
name then its value, with a shorter equal member sequence first. This is a
binary string ordering, not CouchDB's ICU collation. Canonical JSON remains the
equality/group identity; ingestion group order and sequence allocation remain
unchanged. A separate derived native ordered index supports seeking ranges and
prefixes without sorting the complete key set on every query. Browser and
Python callback queries apply the same collation to their in-memory groups.

Versioned query continuation tokens bind the snapshot, canonical selector,
inclusive flags, and last key. Changing selectors or using a 0.2.x query
token fails explicitly; page size can change. Document continuation tokens are
unchanged. Existing 0.2.0 caches reconstruct the derived query index on load,
preserving snapshot/change cursors and computation sequence allocation. A fresh
query is required for an old paused query traversal; no log migration is needed.

`changes` accepts only `since` and `limit`. A snapshot cursor describes the
whole database at that position, regardless of the query selector.
`filtered_changes` explicitly requires a selector and follows the live sequence
from zero, a snapshot, or an ordinary change cursor. Every returned cursor
wraps a normal position with a format tag and a SHA-256 digest of the canonical
query selector and inclusive flags. This keeps the cursor small and detects a
changed selector even when polling again after a complete page. Only
`filtered_changes` with the same selector accepts this cursor. The application
must enforce access policy independently. A client can supply its own keys or
construct a cursor, and sequence gaps or scan counts can reveal activity.

Both hosts binary-search per-key versions for exact keys. Ranges and prefixes
seek the global history by sequence and check each key in that order. A page
stops at `limit` matching rows or `scan_limit` inspected versions. Its cursor
points at the last inspected version while more work remains. At exhaustion it
advances to the current database sequence, including documents with no group
updates. No new data is written to the log or checkpoint.

`rows()` and `documents()` pin their prefix on first iteration and release the
engine between pages. No lock spans a yield into application code. The persistent
file's ownership lock is retained for the database lifetime. Cursors are local
continuation markers, not access credentials. Rebuild or module change starts a
new generation and explicitly expires old cursors. Current history is retained;
there is no compaction or reader-retention policy yet.

## Python packaging and the browser

`Database` and `View` are the primary Python types; `PortableDatabase` and
`PortableView` are exact aliases. The package has one native storage and
acceptance/commit path. `native/python` provides PyO3 bindings, and maturin builds the
extension into wheels. Source builds need Python 3.11+, Rust/Cargo 1.90+, and a C
toolchain. Bundled modules need no Node; authoring uses Node.js matching `^22.24.0 || ^24.24.0 || >=26.15.0`.

The browser worker runs the same module bytes, with JavaScript owning grouping
and in-memory storage. It does not run the Rust log engine and has no persistent
browser storage yet. Export and replay resolved documents to preserve work.
Worker deadlines, retained-byte limits, and document/group/history caps bound
this preview's requests and retained data. It bounds every payload, including
reserved sources, to 256 KiB of JavaScript JSON, where `1e16` takes 17 digits. A
document close to the limit can therefore be accepted natively and rejected here;
accepted documents produce the same rows. A timeout discards its memory.

## Python callbacks and external projections

Python callback views use native preparation for document identity, deduplication,
positions, and Wasm validation. Under one Python operation lock, maps, reducer
updates, finalizers, and finite-JSON validation stage on copied state before a
prepared native batch is durably appended. A native token prevents stale
preparations from committing after another mutation. Only a successful append
publishes the staged callbacks and native state. Callbacks must be deterministic,
must not mutate the database, and run as trusted Python without Wasm isolation.

Each emission captures its key before the mapper resumes. Callback state is
normalized to the persisted numeric representation and sorted object keys at
each step. A versioned signature captures typed references before normalization,
so changing a boolean to a number invalidates the callback checkpoint and cursor.

Ordinary callback state is a descriptor-bound disposable native cache. Cached
coverage is an original batch boundary. Reopen recovers any missing suffix in
original order and batch boundaries; cache loss or a changed descriptor replays
retained documents. A primary callback view supplies query/rows; additional
registered views are selected by name. Snapshot cursors bind native generation,
module, and callback descriptor; historical pages reconstruct from batches.
Callback change feeds and preview are explicitly unsupported. Portable Wasm
views continue to support both.

External JSONL projections are different only in source ownership: the external
stream is authoritative, and the compact projection log stores descriptor-bound
progress and grouped state together. It cannot reconstruct external documents
from its own cache. A source generation or view/reducer/reference change rereads
the external source. The materializer verifies the projection marker and
every cursor/checkpoint pair while holding ownership locks before it can
replace an obsolete projection. Runs append changed groups and compact to a full
snapshot after 64 such deltas. If the snapshot would exceed the 8 MiB frame, the
chain continues and compaction is tried again later. The first run and any run that
changes every group still need all groups to fit one frame. An unmarked or mixed log requires a fresh path.

Sources beginning with _ are reserved metadata, retained/exported/replayed and
advancing source progress while excluded from view computation in both hosts.
Primary filenames ending .cache/.lock or containing .cache. are reserved
case-insensitively. Native reset retains stable coordination and actual-log locks;
view validation precedes destructive reset. A reset I/O failure is reported and
its outcome may be uncertain. Unknown auxiliary cache bytes are preserved under
a unique .cache.unrecognized.* filename; authoritative logs and symlink sidecars
are rejected.

## Acceptance and evidence

Correctness requires immutable-identity conflicts, source-order enforcement,
atomic batches, interrupted-tail recovery, complete-corruption rejection,
single-owner locking, checkpoint validation, suffix replay, module replacement,
and explicit rebuild. Rebuild and live execution must agree on structured keys,
ordered state, and results. Snapshot/change continuity survives a valid cache
reopen and fails explicitly after a new generation. Native and actual browser
execution must agree for the same module and supported numerical inputs.

Model-based, crash-injection and cross-host differential suites check these
properties against oracles that share no engine code. They run short profiles by
default; `FOLD_FUZZ=long` runs the long ones.

Installation checks exercise built wheels without local compilers, and source
distributions with build prerequisites. Release publication runs after package verification. Future
performance evidence must record workload, fixture, batch size, documents,
emissions, key cardinality, host/runtime, durability, log/cache bytes, peak memory,
rebuild time, reopen validation time, and document-to-query latency. Run `python scripts/benchmark_database.py --documents 10000 --keys 16
--batch-size 100 --live-documents 20 --output native-benchmark.json` to produce a
reproducible local report; `--storage-root` selects the measured filesystem. The
design promises reconstructibility and a clear cost model, rather than an
unmeasured speedup.
