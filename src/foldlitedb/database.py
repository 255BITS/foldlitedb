"""Native append-only document storage and disposable Wasm view caches.

Python supplies a small API over the Rust engine. Immutable document batches are
its durable input; every view state, index, and checkpoint can be recreated.
"""
from __future__ import annotations

from functools import wraps
import hashlib
from importlib.resources import files
import json
import os
from pathlib import Path
from threading import RLock
from typing import Any, Callable, Iterable, Iterator, Mapping

from ._callbacks import (
    _MISSING,
    _RegisteredView,
    callback_checkpoint,
    collect_view_emissions,
    commit_projection_suffix,
    finalize_view_group,
    flush_view_checkpoints,
    query_callback,
    reduce_view_group,
    replay_callbacks,
    restore_callback_groups,
    restore_external_projection,
    stage_callbacks,
    validate_callback_view,
)
from .types import (
    ChangePage,
    CursorExpired,
    DatabaseError,
    Document,
    DocumentConflict,
    FilteredChangePage,
    GenerationMismatch,
    IngestResult,
    Row,
    Snapshot,
    SourceOrderError,
    _ENCODE_TRANSPORT_ASCII,
    _clone_trusted,
    _copy,
    _encode,  # noqa: F401 - re-exported for tests/helpers
    _json,
)


def _identity(value: str, label: str) -> str:
    if isinstance(value, str):
        value = str.__str__(value)
    if not isinstance(value, str) or not value:
        raise DatabaseError(f"{label} must contain 1..4096 UTF-8 bytes")
    try:
        encoded = value.encode("utf-8")
    except UnicodeError as error:
        raise DatabaseError(f"{label} must contain valid Unicode scalar values") from error
    if len(encoded) > 4096:
        raise DatabaseError(f"{label} must contain 1..4096 UTF-8 bytes")
    return value


def _synchronized(method):
    @wraps(method)
    def synchronized(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)
    return synchronized


def portable_assets():
    """Return packaged Wasm examples and the buildless browser worker/client."""
    return files("foldlitedb").joinpath("portable_assets")


class RustReducer:
    """Adapter for the bundled, bounded Rust/WASM numeric reducers.

    Maps emit finite numbers or null. Source and document identity plus emission
    order provide deterministic tie breaking for envelope positions.
    """

    _stateless_native_reducer = True

    def __init__(self, name: str, *, runtime=None, positioned: bool = False):
        self.name = name
        self._runtime = runtime
        self._owns_runtime = runtime is None
        self.positioned = positioned
        self._identity_cache = None

    @property
    def descriptor(self):
        from .reducers import descriptor
        return {"kind": "rust", "name": self.name, "positioned": self.positioned,
                "module_sha256": descriptor()["sha256"]}

    @property
    def runtime(self):
        if self._runtime is None:
            from .reducers import Reducer
            self._runtime = Reducer()
        return self._runtime

    def _invoke(self, fn):
        from .reducers import Reducer, ReducerError
        try:
            return fn(self.runtime)
        except ReducerError as error:
            if self._owns_runtime and "trapped" in str(error):
                self._runtime = Reducer()
                self._identity_cache = None
            raise DatabaseError(str(error)) from error

    def identity(self):
        if self._identity_cache is None:
            self._identity_cache = self._invoke(lambda rt: rt.identity(self.name))
        return _clone_trusted(self._identity_cache)

    def prepare(self, value, document: Document, ordinal: int):
        if self.positioned:
            return value
        if value is not None and (type(value) not in (int, float)):
            raise DatabaseError("Rust numeric reducers accept numbers or null")
        tie = hashlib.sha256(_json([document.source, document.id, ordinal]).encode()).hexdigest()
        return {"value": value, "position": [document.position, tie]}

    def add(self, state, values):
        from .reducers import MAX_BATCH_VALUES, MAX_REQUEST_BYTES
        if not isinstance(values, (list, tuple)):
            values = list(values)
        if not values:
            return state
        encode_ascii = _ENCODE_TRANSPORT_ASCII
        if len(values) <= MAX_BATCH_VALUES:
            single_batch = values if type(values) is list else list(values)
            if len(encode_ascii({"op": "add", "state": state, "values": single_batch})) <= MAX_REQUEST_BYTES:
                return self._invoke(lambda rt: rt.add(state, single_batch))
        batch = []

        def overhead(current):
            return len(encode_ascii({"op": "add", "state": current, "values": []}))

        used = overhead(state)
        for value in values:
            size = len(encode_ascii(value))
            if batch and (len(batch) >= MAX_BATCH_VALUES or used + size + 1 > MAX_REQUEST_BYTES):
                state = self._invoke(lambda rt, s=state, b=batch: rt.add(s, b))
                batch = []
                used = overhead(state)
            if used + size + bool(batch) > MAX_REQUEST_BYTES:
                raise DatabaseError("One numeric contribution exceeds the reducer request byte budget")
            used += size + bool(batch)
            batch.append(value)
        return self._invoke(lambda rt, s=state, b=batch: rt.add(s, b)) if batch else state

    def merge(self, left, right):
        return self._invoke(lambda rt: rt.merge(left, right))

    def finalize(self, state):
        return self._invoke(lambda rt: rt.finalize(state))


class OrderedFold:
    """A versioned Python fold in persisted ingestion order, without merge.

    ``step(state, contribution)`` returns the next finite JSON state. Changing
    code or captured reference inputs requires a new version or view references.
    """

    def __init__(self, initial: Any, step: Callable[[Any, Any], Any], *, version: str,
                 finalize: Callable[[Any], Any] | None = None):
        self._initial = _json(initial)
        self.step = step
        self.version = _identity(version, "fold version")
        self._finalize = finalize

    @property
    def descriptor(self):
        return {"kind": "ordered-fold", "version": self.version,
                "initial": json.loads(self._initial), "order": "ingestion"}

    def identity(self):
        return json.loads(self._initial)

    def add(self, state, values):
        for index, value in enumerate(values):
            # Within a batch each step sees the same state it would have
            # received across a commit. The caller copies the final state.
            if index:
                state = _copy(state, normalize=True)
            state = self.step(state, value)
        return state

    def finalize(self, state):
        return self._finalize(state) if self._finalize else state


class View:
    """Immutable view definition, supporting compiled Wasm modules or callback specifications."""

    def __init__(
        self,
        name_or_module: bytes | str | os.PathLike,
        *,
        version: str | None = None,
        map: Callable[[Document], Iterable[tuple[Any, Any]]] | None = None,
        reducer: Any = None,
        references: Mapping[str, Any] | None = None,
        sha256: str | None = None,
    ):
        if (
            map is not None
            or reducer is not None
            or version is not None
            or references is not None
        ):
            self.name = _identity(str(name_or_module), "view name")
            self.version = _identity("1" if version is None else version, "view version")
            self.map = map
            self.reducer = reducer
            self.references = _copy(dict(references or {}))
            self.is_callback = True
            self._bundled_module = None
            self._module = None
            self.sha256 = ""
        else:
            binary = name_or_module if isinstance(name_or_module, bytes) else Path(name_or_module).read_bytes()
            if not binary or len(binary) > 16 * 1024 * 1024:
                raise DatabaseError("View module must contain 1..16777216 bytes")
            digest = hashlib.sha256(binary).hexdigest()
            if sha256 is not None and digest != sha256:
                raise DatabaseError("View module digest mismatch")
            self._module = binary
            self.sha256 = digest
            self.is_callback = False
            self.name = "default"
            self.version = "1"
            self.map = None
            self.reducer = None
            self.references = {}
            self._bundled_module = None

    @property
    def module(self) -> bytes:
        if self.is_callback:
            if self._bundled_module is None:
                resources = portable_assets()
                manifest = json.loads(resources.joinpath("documents.json").read_text(encoding="utf-8"))
                self._bundled_module = View(resources.joinpath("documents.wasm").read_bytes(),
                                            sha256=manifest["sha256"]).module
            return self._bundled_module
        return self._module

    @classmethod
    def bundled(cls, name: str = "metrics") -> View:
        """Load a checked, precompiled example without an AssemblyScript compiler."""
        if name not in ("metrics", "catalogue"):
            raise DatabaseError("Bundled view must be metrics or catalogue")
        resources = portable_assets()
        manifest = json.loads(resources.joinpath(name + ".json").read_text(encoding="utf-8"))
        return cls(resources.joinpath(name + ".wasm").read_bytes(), sha256=manifest["sha256"])


def _validate_callback_view(view: View) -> tuple[View, dict[str, Any]]:
    return validate_callback_view(view, _identity, View)


_ERROR_KINDS = {
    "DatabaseError": DatabaseError,
    "DocumentConflict": DocumentConflict,
    "SourceOrderError": SourceOrderError,
    "CursorExpired": CursorExpired,
}


def _native_error(error: BaseException) -> DatabaseError:
    args = getattr(error, "args", ())
    if (
        len(args) == 2
        and isinstance(args[0], str)
        and isinstance(args[1], str)
        and args[0] in _ERROR_KINDS
    ):
        return _ERROR_KINDS[args[0]](args[1])
    return DatabaseError(str(error))


def _document(value):
    return Document(value["id"], value["payload"], value["position"], value["source"])


def _rows(values):
    return tuple(Row(value["key"], value["result"], value["state"], value["sequence"])
                 for value in values)


def _selector_options(key, start_key, end_key, prefix, inclusive_start, inclusive_end):
    options = {"inclusive_start": inclusive_start, "inclusive_end": inclusive_end}
    for option, value in (("key", key), ("start_key", start_key), ("end_key", end_key), ("prefix", prefix)):
        if value is not _MISSING:
            options[option] = value
    return options


class Database:
    """A Rust document log with a disposable, reproducible Wasm view cache.

    ``path`` names the immutable append-only log. Its sibling ``path.cache`` is
    an optional checkpoint, and ``path.lock`` coordinates exclusive ownership.
    Use ``":memory:"`` for an entirely transient database. One active owner may
    open a disk log; calls through that owner are safe across Python threads.

    Ingest acknowledges a batch after syncing the log. Missing, corrupt, or
    incompatible checkpoints are rebuilt from the original document batches.
    Opening the log with a different view automatically rebuilds its cache.
    """

    def __init__(
        self,
        path,
        view: View | bytes | str | os.PathLike | None = None,
        *,
        generation: str | None = None,
        reset: bool = False,
    ):
        self._lock = RLock()
        self._callback_evaluating = False
        if type(reset) is not bool:
            raise DatabaseError("reset must be a boolean")
        if generation is not None:
            generation = _identity(generation, "generation")
        path_str = os.fspath(path)

        if view is None:
            self.view = View.bundled()
        elif isinstance(view, View):
            self.view = view
        else:
            self.view = View(view)
        # Capture the descriptor once, before an explicit reset can discard data.
        callback = _validate_callback_view(self.view) if getattr(self.view, "is_callback", False) else None

        self._views: dict[str, _RegisteredView] = {}

        try:
            from ._native import Engine, NativeBatch
        except ImportError as error:
            raise RuntimeError(
                "Database requires the native Foldlite DB extension. "
                "Install a built foldlitedb wheel, or build this checkout with "
                "python -m pip install . (requires Rust when building from source)."
            ) from error
        self._batch_cls = NativeBatch
        try:
            self._engine = (Engine(path_str, self.view.module, reset=True) if reset
                            else Engine(path_str, self.view.module))
        except (ValueError, TypeError, OverflowError) as error:
            raise _native_error(error) from error

        try:
            if generation is not None:
                existing_gen = self.get("_generation", source="_meta")
                if existing_gen is not None:
                    found = existing_gen.payload.get("generation") if isinstance(existing_gen.payload, dict) else None
                    if found != generation:
                        raise GenerationMismatch(f"Database generation mismatch: expected {generation}, found {found}")
                elif self.stats()["documents"] > 0:
                    raise GenerationMismatch(f"Database generation mismatch: expected {generation}, found None")
                else:
                    self._ingest_records([{"id": "_generation", "source": "_meta", "position": 0, "payload": {"generation": generation}}])

            if callback is not None:
                self._register_validated(*callback, external=False)
        except BaseException:
            self._close_without_checkpoint()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    @_synchronized
    def _close_without_checkpoint(self):
        engine, self._engine = self._engine, None
        if engine is not None:
            try:
                self._execute_json(engine, '{"op":"close","checkpoint":false}')
            except BaseException:
                pass

    @_synchronized
    def close(self):
        """Write a disposable checkpoint and release ownership of the log.

        Closing an already closed database is harmless. Checkpoint errors are
        reported, and the native handle is released even when writing fails.
        """
        self._assert_mutable()
        error = None
        if self._engine is not None:
            try:
                self._flush_view_checkpoints()
            except BaseException as failure:
                error = failure
        engine, self._engine = self._engine, None
        if engine is not None:
            try:
                self._execute_json(engine, '{"op":"close"}')
            except BaseException:
                if error is None:
                    raise
        if error is not None:
            raise error

    @staticmethod
    def migrate(source, destination):
        """Copy an older log into the current format without changing its source."""
        from ._native import Engine
        try:
            Engine.migrate_log(os.fspath(source), os.fspath(destination))
        except (ValueError, TypeError, OverflowError) as error:
            raise _native_error(error) from error

    def _assert_mutable(self):
        if self._callback_evaluating:
            raise DatabaseError("A view callback must not mutate its database")

    @classmethod
    def _open_projection(cls, path, generation: str, view: View):
        """Open only a dedicated projection log, retaining ownership across refreshes."""
        generation = _identity(generation, "generation")
        registered, descriptor = _validate_callback_view(view)
        database = cls(path)
        try:
            initialized = database._call({
                "op": "ensure_projection", "generation": generation, "view": registered.name,
                "signature": descriptor["signature"],
            })
            database._register_validated(registered, descriptor, external=True)
            return database, initialized
        except BaseException:
            # In particular, do not replace an unrelated log's valid cache.
            database._close_without_checkpoint()
            raise

    @_synchronized
    def _external_view_keys(self, name: str) -> set[str]:
        entry = self._views.get(name)
        return set(entry.states) if entry is not None else set()

    @_synchronized
    def _call(self, request):
        engine = self._engine
        if engine is None:
            raise DatabaseError("Database is closed")
        try:
            return engine.execute(request)
        except (ValueError, TypeError, OverflowError) as error:
            raise _native_error(error) from error

    @_synchronized
    def _cursor(self) -> str:
        engine = self._engine
        if engine is None:
            raise DatabaseError("Database is closed")
        try:
            return engine.cursor()
        except (ValueError, TypeError, OverflowError) as error:
            raise _native_error(error) from error

    @_synchronized
    def _execute_batch(self, op: str, batch):
        engine = self._engine
        if engine is None:
            raise DatabaseError("Database is closed")
        try:
            return engine.execute_batch(op, batch)
        except (ValueError, TypeError, OverflowError) as error:
            raise _native_error(error) from error

    @_synchronized
    def _call_json(self, request):
        engine = self._engine
        if engine is None:
            raise DatabaseError("Database is closed")
        return self._execute_json(engine, request)

    def _execute_json(self, engine, request):
        try:
            return json.loads(engine.execute_json(request))
        except (ValueError, TypeError, OverflowError) as error:
            raise _native_error(error) from error

    @_synchronized
    def _ingest_batch(self, batch, *, callbacks: bool = True):
        self._assert_mutable()
        try:
            regular_views = [name for name, entry in self._views.items() if entry.mode == "documents"]
            if not callbacks or not regular_views:
                return self._execute_batch("ingest", batch)
            prepared = self._execute_batch("prepare_ingest", batch)
            try:
                if not prepared["new_documents"]:
                    return self._call({"op": "commit_prepared", "token": prepared["token"]})
                deltas = self._stage_callback_deltas(
                    prepared["new_documents"], prepared["sequence"], regular_views
                )
                updates = {name: self._callback_checkpoint(name, delta, prepared["sequence"])
                           for name, delta in deltas.items()}
                result = self._call({"op": "commit_prepared", "token": prepared["token"],
                                     "callback_updates": updates})
            except BaseException:
                self._call({"op": "cancel_prepared"})
                raise
            for name, delta in deltas.items():
                self._views[name].states.update(delta)
            return result
        except DatabaseError as error:
            # The engine's limit errors are host-neutral; add the Python recovery.
            if "(ABI_BUFFER_BYTES)" in str(error) or "(MAX_BATCH_" in str(error):
                raise type(error)(
                    f"{error} In Python, iterate db.ingest_many(..., batch_size=...) "
                    "with a smaller batch_size."
                ) from error
            raise

    @_synchronized
    def _ingest_records(self, records, *, callbacks=True):
        self._assert_mutable()
        batch = self._batch_cls()
        for index, record in enumerate(records):
            if index >= 1024:
                raise DatabaseError(
                    "Batch exceeds max_batch (1024). Use smaller batches or iterate "
                    "db.ingest_many(..., batch_size=...) with a smaller batch_size."
                )
            # Snapshot at each yield; the record envelope is not payload depth.
            try:
                batch.push(record)
            except (ValueError, TypeError, OverflowError) as error:
                raise _native_error(error) from error
        return self._ingest_batch(batch, callbacks=callbacks)

    def add(self, payload: Any, *, id=None, source="default", position=None) -> Document:
        record = {"payload": payload, "source": source}
        if id is not None:
            record["id"] = id
        if position is not None:
            record["position"] = position
        return _document(self._ingest_records([record])["documents"][0])

    def add_many(self, payloads: Iterable[Any], *, source="default") -> tuple[Document, ...]:
        _identity(source, "source")
        result = self._ingest_records({"payload": payload, "source": source} for payload in payloads)
        return tuple(_document(value) for value in result["documents"])

    def ingest(self, documents: Iterable[Document]) -> IngestResult:
        """Atomically append named observations or replay retained records.

        A ``Document`` with no position receives the next source position; an
        identical named retry retains its original position. Explicit positions
        retain their source ordering and replay semantics.
        """
        def records():
            for document in documents:
                if not isinstance(document, Document):
                    raise DatabaseError("ingest expects Document instances")
                record = {"id": document.id, "payload": document.payload,
                          "source": document.source}
                if document.position is not None:
                    record["position"] = document.position
                yield record

        result = self._ingest_records(records())
        return IngestResult(result["inserted"], result["replayed"], result["sequence"])

    def ingest_many(self, documents: Iterable[Document], *, batch_size=100) -> Iterator[IngestResult]:
        """Replay a larger iterable as bounded, separately committed batches."""
        if type(batch_size) is not int or not 1 <= batch_size <= 1024:
            raise DatabaseError("batch_size must be between 1 and 1024")
        batch = self._batch_cls()
        for document in documents:
            if not isinstance(document, Document):
                raise DatabaseError("ingest expects Document instances")
            record = {"id": document.id, "payload": document.payload, "source": document.source}
            if document.position is not None:
                record["position"] = document.position
            # Snapshot directly into native Value once per yield without JSON encoding.
            try:
                batch.push(record)
            except (ValueError, TypeError, OverflowError) as error:
                raise _native_error(error) from error
            if len(batch) == batch_size:
                result = self._ingest_batch(batch)
                yield IngestResult(result["inserted"], result["replayed"], result["sequence"])
        if len(batch):
            result = self._ingest_batch(batch)
            yield IngestResult(result["inserted"], result["replayed"], result["sequence"])

    def _canonical_key(self, key):
        key = _copy(key, normalize=True)
        # Validate from the key itself, independently of the transport envelope.
        return self._call({"op": "canonical_key", "key": key}), key

    def _canonical_keys(self, keys: list[Any], *, _trusted: bool = False) -> list[tuple[str, Any]]:
        if not keys:
            return []
        copied = keys if _trusted else [_copy(key, normalize=True) for key in keys]
        results: list[tuple[str, Any]] = []
        for offset in range(0, len(copied), 4096):
            chunk = copied[offset:offset + 4096]
            encoded = self._call({"op": "canonical_keys", "keys": chunk})
            results.extend(zip(encoded, chunk, strict=True))
        return results

    def _callback_checkpoint(self, name, state_map, sequence):
        return callback_checkpoint(self, name, state_map, sequence)

    def _collect_view_emissions(self, view: View, documents, *, copy_payload: bool = True):
        return collect_view_emissions(self, view, documents, copy_payload=copy_payload)

    def _stage_callback_deltas(self, documents, sequence, names):
        return stage_callbacks(self, documents, sequence, names, deltas_only=True)

    def _stage_callbacks(self, documents, sequence, names, *, initial=None):
        return stage_callbacks(self, documents, sequence, names, initial=initial, deltas_only=False)

    @_synchronized
    def _reduce_view_group(
        self,
        view_name: str,
        canon_key: str | None,
        orig_key: Any,
        vals: list[Any],
        sequence: int,
        *,
        _trusted: bool = False,
    ) -> None:
        reduce_view_group(self, view_name, canon_key, orig_key, vals, sequence, _trusted=_trusted)

    def _finalize_view_group(self, view_name: str, canon_key: str):
        return finalize_view_group(self, view_name, canon_key)

    @_synchronized
    def _commit_projection_suffix(
        self,
        view_name: str,
        pending_emissions: dict[str, tuple[Any, list[Any]] | tuple[Any, list[Any], int]],
        checkpoint: int,
        replay: Any,
        *,
        _trusted: bool = False,
    ) -> None:
        commit_projection_suffix(self, view_name, pending_emissions, checkpoint, replay, _trusted=_trusted)

    def preview(self, payload: Any) -> list[dict[str, Any]]:
        """Map one payload to ``{key, value}`` emissions without writing."""
        if self.view.is_callback:
            raise DatabaseError("Callback preview requires a resolved Document; call view.map(document) explicitly")
        return self._call({"op": "preview", "payload": payload})

    def _restore_external_projection(self, view_name: str, descriptor: dict[str, Any], watermark: int):
        return restore_external_projection(self, view_name, descriptor, watermark)

    @_synchronized
    def register(self, view: View) -> str:
        """Attach a descriptor-bound callback projection and recover its coverage.

        Ordinary callback projections replay retained source batches. The external
        materializer separately validates its authoritative stream and stores
        atomic progress/state records.
        """
        self._assert_mutable()
        registered, descriptor = _validate_callback_view(view)
        return self._register_validated(registered, descriptor, external=False)

    def _register_validated(self, view: View, descriptor: dict[str, Any], *, external: bool) -> str:
        previous = self._views.get(view.name)
        if previous is not None:
            previous = previous.copy()
        entry = _RegisteredView(
            view=view,
            descriptor=descriptor,
            states={},
            mode="external" if external else "documents",
            dirty_keys=set(),
        )
        self._views[view.name] = entry
        try:
            if external:
                watermark = self.stats()["checkpoints"].get(f"_view:{view.name}")
                if watermark is not None:
                    matches, restored, delta_count = self._restore_external_projection(
                        view.name, descriptor, watermark
                    )
                    if not matches:
                        raise DatabaseError("Invalid projection checkpoint chain. Rebuild at a fresh path.")
                    entry.external_descriptor_matches = True
                    entry.states = restored
                    entry.delta_count = delta_count
            else:
                saved = self._call({"op": "callback_checkpoints"}).get(view.name)
                sequence = self.stats()["sequence"]
                coverage = 0
                loaded_warm = False
                if saved is not None and saved.get("descriptor") == descriptor:
                    try:
                        entry.states = self._restore_callback_groups(saved, _trusted=True)
                        coverage = saved["sequence"]
                        # Coverage must be a real boundary in this native generation.
                        self._call({"op": "document_batches", "since": coverage})
                        loaded_warm = True
                    except (DatabaseError, KeyError, TypeError):
                        entry.states = {}
                        coverage = 0
                        loaded_warm = False
                if not loaded_warm or coverage != sequence:
                    states = self._replay_callbacks([view.name], coverage)
                    checkpoints = {view.name: self._callback_checkpoint(view.name, states[view.name], sequence)}
                    self._call({"op": "set_callback_checkpoints", "checkpoints": checkpoints})
                    entry.states = states[view.name]
                entry.dirty = False
        except BaseException:
            if previous is None:
                self._views.pop(view.name, None)
            else:
                self._views[view.name] = previous
            raise
        return view.version

    def _restore_callback_groups(self, checkpoint, *, _trusted: bool = False):
        return restore_callback_groups(self, checkpoint, _trusted=_trusted)

    def _replay_callbacks(self, names, coverage=0, *, cursor=None, initial=None):
        return replay_callbacks(self, names, coverage, cursor=cursor, initial=initial)

    def get(
        self,
        id: str | None = None,
        *,
        position: int | None = None,
        source: str = "default",
    ) -> Document | None:
        """Fetch an immutable document by its id or source position in O(1)."""
        _identity(source, "source")
        if (id is None) == (position is None):
            raise DatabaseError("get requires either id or position, not both")
        request: dict[str, Any] = {"op": "get", "source": source}
        if id is not None:
            request["id"] = _identity(id, "id")
        else:
            if type(position) is not int or not 0 <= position <= 9_007_199_254_740_991:
                raise DatabaseError("position must be a nonnegative JavaScript-safe integer")
            request["position"] = position
        result = self._call(request)
        return _document(result) if result else None

    @_synchronized
    def query(self, view_name=_MISSING, *, view: str | None = None, key=_MISSING,
              start_key=_MISSING, end_key=_MISSING, prefix=_MISSING,
              inclusive_start=True, inclusive_end=True, limit=100, cursor=None, after=None) -> Snapshot:
        """Read exact keys, an ascending key range, or a string/array prefix.

        Bounds are inclusive by default. Supply the same selector and both
        continuation tokens on subsequent pages; page size may change.
        """
        if view_name is not _MISSING and view is not None:
            raise DatabaseError("Cannot specify both positional view name and keyword view=")
        selected_view = view if view is not None else (view_name if view_name is not _MISSING else None)
        if selected_view is not None:
            if not isinstance(selected_view, str) or selected_view not in self._views:
                raise DatabaseError(f"Unknown registered callback view: {selected_view!r}")
            return self._query_callback(
                selected_view, key=key, start_key=start_key, end_key=end_key, prefix=prefix,
                inclusive_start=inclusive_start, inclusive_end=inclusive_end,
                limit=limit, cursor=cursor, after=after,
            )
        if self.view.is_callback:
            return self._query_callback(
                self.view.name, key=key, start_key=start_key, end_key=end_key, prefix=prefix,
                inclusive_start=inclusive_start, inclusive_end=inclusive_end,
                limit=limit, cursor=cursor, after=after,
            )

        request = _selector_options(key, start_key, end_key, prefix, inclusive_start, inclusive_end)
        request.update(op="query", limit=limit)
        if cursor is not None:
            request["cursor"] = cursor
        if after is not None:
            request["after"] = after
        # Keys have their own JSON depth budget, validated per-field by the native engine.
        result = self._call(request)
        return Snapshot(_rows(result["rows"]), result["cursor"], result.get("after"), result["complete"])

    def _query_callback(self, name, *, key, start_key, end_key, prefix,
                        inclusive_start, inclusive_end, limit, cursor, after):
        return query_callback(
            self,
            name,
            key=key,
            start_key=start_key,
            end_key=end_key,
            prefix=prefix,
            inclusive_start=inclusive_start,
            inclusive_end=inclusive_end,
            limit=limit,
            cursor=cursor,
            after=after,
        )

    def rows(self, view_name=_MISSING, *, view: str | None = None, key=_MISSING,
             start_key=_MISSING, end_key=_MISSING, prefix=_MISSING,
             inclusive_start=True, inclusive_end=True, limit=100) -> Iterator[Row]:
        options = {"inclusive_start": inclusive_start, "inclusive_end": inclusive_end}
        if view is not None:
            options["view"] = view
        for option, value in (("key", key), ("start_key", start_key), ("end_key", end_key), ("prefix", prefix)):
            if value is not _MISSING:
                options[option] = _copy(value)
        args = (view_name,) if view_name is not _MISSING else ()
        page = self.query(*args, limit=limit, **options)
        while True:
            yield from page.rows
            if page.complete:
                return
            page = self.query(*args, limit=limit, cursor=page.cursor, after=page.after, **options)

    def _read_changes(self, request):
        if self.view.is_callback:
            raise DatabaseError("Callback views do not expose a change feed; obtain a fresh query snapshot")
        return self._call(request)

    def changes(self, *, since, limit=100) -> ChangePage:
        result = self._read_changes({"op": "changes", "since": since, "limit": limit})
        return ChangePage(_rows(result["rows"]), result["cursor"], result["complete"])

    def filtered_changes(self, *, since, key=_MISSING, start_key=_MISSING, end_key=_MISSING, prefix=_MISSING,
                         inclusive_start=True, inclusive_end=True, limit=100, scan_limit=1024) -> FilteredChangePage:
        """Read changes for one exact key, a key range, or a string/array prefix.

        Start at zero or an ordinary cursor, then pass the returned cursor
        with the same selector. Both limits accept 1..1024. Exact keys scan
        only their own versions. Range and prefix scans can return empty
        pages before reaching the end, so advance until ``complete`` is true.
        Callback views require a fresh query snapshot instead.
        """
        request = _selector_options(key, start_key, end_key, prefix, inclusive_start, inclusive_end)
        request.update(op="filtered_changes", since=since, limit=limit, scan_limit=scan_limit)
        result = self._read_changes(request)
        return FilteredChangePage(_rows(result["rows"]), result["cursor"], result["complete"], result["scanned"])

    def documents(self, *, limit=100) -> Iterator[Document]:
        """Export resolved source records in ingestion order at a fixed snapshot."""
        request = {"op": "documents", "limit": limit}
        while True:
            page = self._call(request)
            yield from (_document(value) for value in page["documents"])
            if page["complete"]:
                return
            request.update(cursor=page["cursor"], after=page["after"])

    def stats(self):
        """Return document, view, log, cache, and replay metadata."""
        return self._call({"op": "stats"})

    @_synchronized
    def _flush_view_checkpoints(self):
        """Update disposable native callback caches without changing source bytes."""
        flush_view_checkpoints(self)

    @_synchronized
    def checkpoint(self, source: str | None = None):
        """Persist a disposable cache snapshot without modifying the log.

        If source is specified, return the committed source watermark position in O(1).
        """
        self._assert_mutable()
        if source is not None:
            return self.stats().get("checkpoints", {}).get(source)
        self._flush_view_checkpoints()
        return self._call({"op": "checkpoint"})

    @_synchronized
    def rebuild(self):
        """Reconstruct native and callback projections from original source batches."""
        self._assert_mutable()
        names = [name for name, entry in self._views.items() if entry.mode == "documents"]
        states = self._replay_callbacks(names, initial={name: {} for name in names}) if names else {}
        request = {"op": "rebuild"}
        if names:
            sequence = self.stats()["sequence"]
            request["checkpoints"] = {name: self._callback_checkpoint(name, states[name], sequence)
                                      for name in names}
        result = self._call(request)
        for name, state in states.items():
            self._views[name].states = state
            self._views[name].dirty = False
        return result
