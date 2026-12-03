"""Application-neutral append-only projection persistence."""
from __future__ import annotations

import json
import json.encoder as _json_encoder
import math
import os
from pathlib import Path

from .types import _ENCODE_CANONICAL_ASCII, _MAX_SAFE_INT, _canonical_json, _copy

_ENCODE_STR_ASCII = _json_encoder.encode_basestring_ascii


def json_bytes(value):
    try:
        return _canonical_json(value, ensure_ascii=True).encode('utf-8')
    except (ValueError, TypeError, RecursionError) as exc:
        raise ValueError(f'Expected finite JSON: {exc}') from exc


def _canonical_json_byte_len(value) -> int:
    """Return ``len(json_bytes(value))`` without allocating a bytes buffer."""
    try:
        # ensure_ascii=True guarantees strictly ASCII output so len(str) == len(utf-8 bytes).
        return len(_ENCODE_CANONICAL_ASCII(value))
    except (ValueError, TypeError, RecursionError) as exc:
        raise ValueError(f'Expected finite JSON: {exc}') from exc


def _copy_and_measure_contribution(contribution):
    """Validate, deep-copy, and compute exact canonical ASCII byte length in one pass."""
    if type(contribution) is dict and len(contribution) == 2:
        val = contribution.get("value", _MISSING_SENTINEL)
        pos = contribution.get("position", _MISSING_SENTINEL)
        if val is not _MISSING_SENTINEL and pos is not _MISSING_SENTINEL:
            vt = type(val)
            pt = type(pos)
            if (pt is list or pt is tuple) and len(pos) == 2:
                p0, p1 = pos[0], pos[1]
                if (
                    type(p0) is int
                    and -_MAX_SAFE_INT <= p0 <= _MAX_SAFE_INT
                    and type(p1) is str
                    and p1.isascii()
                ):
                    if vt is float:
                        if math.isfinite(val):
                            size = 25 + len(str(p0)) + len(_ENCODE_STR_ASCII(p1)) + len(repr(val))
                            return {"value": val, "position": [p0, p1]}, size
                    elif vt is int:
                        if -_MAX_SAFE_INT <= val <= _MAX_SAFE_INT:
                            size = 25 + len(str(p0)) + len(_ENCODE_STR_ASCII(p1)) + len(str(val))
                            return {"value": val, "position": [p0, p1]}, size
                    elif val is None:
                        size = 29 + len(str(p0)) + len(_ENCODE_STR_ASCII(p1))
                        return {"value": None, "position": [p0, p1]}, size
    copied = _copy(contribution)
    return copied, _canonical_json_byte_len(copied)


_MISSING_SENTINEL = object()


def _reject_json_constant(value):
    raise ValueError(f'Nonfinite JSON constant: {value}')


def _parse_finite_float(text):
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f'Expected finite JSON: {text}')
    return value


_FINITE_DECODER = json.JSONDecoder(
    parse_constant=_reject_json_constant,
    parse_float=_parse_finite_float,
)
_FINITE_SCAN_ONCE = _FINITE_DECODER.scan_once


def _decode_finite_str(text: str):
    if text:
        first = text[0]
        if first == '{' or first == '[':
            try:
                obj, end = _FINITE_SCAN_ONCE(text, 0)
            except StopIteration:
                pass
            else:
                if end == len(text):
                    return obj
        elif first == '\ufeff':
            return json.loads(text, parse_constant=_reject_json_constant, parse_float=_parse_finite_float)
    return _FINITE_DECODER.decode(text)


def load_json(raw):
    t = type(raw)
    if t is bytes or t is bytearray:
        # Fast path for standard ASCII-headed UTF-8 JSON (skips detect_encoding & JSONDecoder.__init__).
        if raw and 0 < raw[0] < 0x80 and (len(raw) < 2 or raw[1] != 0):
            return _decode_finite_str(raw.decode('utf-8'))
        return json.loads(raw, parse_constant=_reject_json_constant, parse_float=_parse_finite_float)
    if t is str:
        return _decode_finite_str(raw)
    return json.loads(raw, parse_constant=_reject_json_constant, parse_float=_parse_finite_float)


def read_bounded_json(path, *, max_bytes=65536, open_file=None):
    path = Path(path)
    with (open_file(path) if open_file else path.open('rb')) as handle:
        raw = handle.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise ValueError('Projection metadata exceeds byte budget')
    return load_json(raw)


def recover_jsonl_tail(handle, *, validate, max_frame_bytes=65536):
    """Recover the last complete document; truncate only an unfinished tail.

    At most two frame budgets are read, independent of total log size. Complete
    corrupt documents fail validation before any truncation. The application
    validator returns the recovered document.
    """
    handle.seek(0, os.SEEK_END)
    size = handle.tell()
    begin = max(0, size - 2 * max_frame_bytes)
    handle.seek(begin)
    tail = handle.read()
    end = tail.rfind(b'\n')
    if end < 0:
        if size > max_frame_bytes:
            raise ValueError('Projection incomplete tail exceeds byte budget')
        handle.truncate(0)
        result = None
    else:
        start = tail.rfind(b'\n', 0, end) + 1
        if begin and not start:
            raise ValueError('Projection final frame exceeds byte budget')
        if len(tail[start:end]) + 1 > max_frame_bytes or len(tail) - end - 1 > max_frame_bytes:
            raise ValueError('Projection tail exceeds byte budget')
        result = validate(load_json(tail[start:end]))
        handle.truncate(begin + end + 1)
    handle.seek(0, os.SEEK_END)
    return result


def append_jsonl_frame(handle, row, *, max_frame_bytes=65536):
    """Append one complete projection document (progress and output together)."""
    encoded = json_bytes(row) + b'\n'
    if len(encoded) > max_frame_bytes:
        raise ValueError(f'Projection frame exceeds {max_frame_bytes} bytes')
    written = handle.write(encoded)
    if written != len(encoded):
        raise OSError('Incomplete projection write; close and reopen to repair its tail')
    handle.flush()


def chunk_documents(documents, *, max_count=64, max_bytes=65536):
    """Partition documents into chunks bounded by document count and serialized bytes."""
    chunk = []
    chunk_bytes = 0
    for doc in documents:
        doc_bytes = len(json_bytes(doc.payload))
        if chunk and (len(chunk) >= max_count or chunk_bytes + doc_bytes > max_bytes):
            yield chunk
            chunk = []
            chunk_bytes = 0
        chunk.append(doc)
        chunk_bytes += doc_bytes
    if chunk:
        yield chunk


def _key_cache_token(key):
    """Build a collision-free, type-tagged cache token for primitive/flat-sequence keys."""
    t = type(key)
    if t is list or t is tuple:
        if len(key) == 4:
            a, b, c, d = key
            if type(a) is str and type(b) is str and type(c) is str and type(d) is int:
                return ("a4", a, b, c, d)
        parts = []
        for item in key:
            it = type(item)
            if it is str:
                parts.append(item)
            elif it is int:
                parts.append((int, item))
            elif it is bool or item is None:
                parts.append((it, item))
            elif it is float and math.isfinite(item) and item != 0.0:
                parts.append((float, item))
            else:
                return None
        return ("a", tuple(parts))
    if t is str:
        return ("s", key)
    if t is int:
        return ("i", key)
    return None


async def materialize_jsonl_view(
    path,
    *,
    generation,
    view,
    read_page,
    target_cursor,
    target_position,
    document_position,
    cursor_position,
    max_groups=2048,
    timeout=180,
    batch_size=1024,
    max_batch_bytes=262144,
):
    """Resume a durable view from its committed projection document and cursor.

    ``read_page(cursor)`` returns documents, per-document cursors, and page
    metadata. Document payloads are application-owned; the cached payload wraps
    each as ``{'document': value, 'cursor': cursor}``. The View mapper receives
    this wrapper through Document.payload. Empty mapped documents still commit
    progress. Only the uncommitted suffix is read after reopening.

    The source log remains authoritative: both the requested snapshot and the
    saved source boundary are validated on every call, even without a suffix.
    Group and time budgets make explicit historical jobs bounded. This function
    does not create a mapper process or start a background task.
    """
    import asyncio
    import time
    from .database import Database, Document, GenerationMismatch, View, _copy

    if type(max_groups) is not int or not 1 <= max_groups <= 4095:
        raise ValueError("max_groups must be an integer in 1..4095")
    if type(batch_size) is not int or not 1 <= batch_size <= 1024:
        raise ValueError("batch_size must be an integer in 1..1024")
    if type(max_batch_bytes) is not int or not 1024 <= max_batch_bytes <= 262144:
        raise ValueError("max_batch_bytes must be an integer in 1024..262144")
    started = time.monotonic()
    known: set[str] = set()
    key_cache: dict[object, tuple[str, object]] = {}
    key_cache_limit = max_groups * 4
    timeout_msg = (
        "Historical reduction exceeded its time budget; "
        "retry with a larger explicit history budget or prepare a smaller projection"
    )

    async def read_groups(database):
        """Collect a bounded projection using ordinary snapshot continuations."""
        rows = []
        cursor = after = None
        while True:
            page = await asyncio.to_thread(database.query, view.name,
                                           limit=min(1024, max_groups + 1 - len(rows)),
                                           cursor=cursor, after=after)
            rows.extend(page.rows)
            if len(rows) > max_groups:
                raise ValueError(f"View exceeds {max_groups} groups; narrow the view")
            if page.complete:
                return tuple(rows)
            cursor, after = page.cursor, page.after

    await asyncio.to_thread(read_page, target_cursor, limit=1)
    reset_occurred = False
    try:
        database = await asyncio.to_thread(Database, path, generation=generation)
    except GenerationMismatch:
        database = await asyncio.to_thread(Database, path, generation=generation, reset=True)
        reset_occurred = True

    advanced = False
    cache_loaded_clean = False
    try:
        view_with_map = View(
            view.name,
            version=view.version,
            map=view.map,
            reducer=view.reducer,
            references=view.references,
        )
        await asyncio.to_thread(database.register, view_with_map, _external=True)
        # Progress and aggregate state have one descriptor. An external source
        # remains authoritative, so a changed descriptor must reread its prefix.
        stats = await asyncio.to_thread(database.stats)
        checkpoint = stats.get("checkpoints", {}).get("projection")
        if checkpoint is not None and not database._has_matching_external_descriptor(view.name):
            await asyncio.to_thread(database.close)
            database = await asyncio.to_thread(Database, path, generation=generation, reset=True)
            reset_occurred = True
            await asyncio.to_thread(database.register, view_with_map, _external=True)
            stats = await asyncio.to_thread(database.stats)
            checkpoint = stats.get("checkpoints", {}).get("projection")

        cache_info = stats.get("cache", {})
        cache_loaded_clean = (
            not reset_occurred
            and cache_info.get("status") == "loaded"
            and stats.get("replay_batches", 0) == 0
        )

        known.update(await asyncio.to_thread(database._external_view_keys, view.name))
        if len(known) > max_groups:
            raise ValueError(f"View exceeds {max_groups} groups; narrow the view")

        replay = None
        if checkpoint is not None:
            last = await asyncio.to_thread(database.get, str(checkpoint), source="projection")
            if last is None:
                raise ValueError("Projection checkpoint document disappeared; rebuild the view cache")
            replay = last.payload["cursor"]
        if (checkpoint or 0) > target_position:
            raise ValueError("Projection cache is ahead of the requested snapshot")
        if replay is not None:
            await asyncio.to_thread(read_page, replay, limit=1)

        target = cursor_position(target_cursor)
        pending_emissions: dict[str, tuple[object, list[object], int]] = {}
        has_prepare = getattr(view.reducer, "positioned", True) is False and hasattr(view.reducer, "prepare")
        view_map = view.map
        view_name = view.name
        reducer_prepare = view.reducer.prepare if has_prepare else None

        def _resolve_key(raw_key):
            token = _key_cache_token(raw_key)
            if token is not None:
                cached = key_cache.get(token)
                if cached is not None:
                    canon_key, cached_norm = cached
                    return canon_key, (cached_norm.copy() if type(cached_norm) is list else cached_norm)
                canon_key, normalized_key = database._canonical_key(raw_key)
                if len(key_cache) < key_cache_limit:
                    stored_norm = normalized_key.copy() if type(normalized_key) is list else normalized_key
                    key_cache[token] = (canon_key, stored_norm)
                return canon_key, normalized_key
            return database._canonical_key(raw_key)

        def _process_page(cur_replay, cur_checkpoint):
            if time.monotonic() - started > timeout:
                raise ValueError(timeout_msg)
            documents, cursors, _ = read_page(cur_replay)
            if not documents:
                raise ValueError("Historical projection watermark disappeared")
            if len(documents) != len(cursors):
                raise ValueError("read_page returned mismatched documents and cursors")
            whole_page_ok = cursor_position(cursors[-1]) <= target
            page_advanced = False
            docs_since_check = 0
            for document, end in zip(documents, cursors, strict=True):
                if not whole_page_ok and cursor_position(end) > target:
                    break
                position = document_position(document)
                if cur_checkpoint is not None and position <= cur_checkpoint:
                    from .types import SourceOrderError
                    raise SourceOrderError("New source positions must advance the retained checkpoint")
                docs_since_check += 1
                if docs_since_check >= 64:
                    docs_since_check = 0
                    if time.monotonic() - started > timeout:
                        raise ValueError(timeout_msg)
                doc = Document(
                    str(position),
                    {"document": document, "cursor": end},
                    position=position,
                    source="projection",
                )
                for ordinal, (raw_key, contribution) in enumerate(view_map(doc)):
                    canon_key, key = _resolve_key(raw_key)
                    if canon_key not in known:
                        if len(known) >= max_groups:
                            raise ValueError(f"View exceeds {max_groups} groups; narrow the view")
                        known.add(canon_key)
                    if has_prepare:
                        val = _copy(reducer_prepare(_copy(contribution), doc, ordinal))
                        val_bytes = _canonical_json_byte_len(val)
                    else:
                        val, val_bytes = _copy_and_measure_contribution(contribution)
                    entry = pending_emissions.get(canon_key)
                    if entry is not None and (
                        len(entry[1]) >= batch_size or entry[2] + val_bytes > max_batch_bytes
                    ):
                        if time.monotonic() - started > timeout:
                            raise ValueError(timeout_msg)
                        database._reduce_view_group(
                            view_name,
                            canon_key,
                            entry[0],
                            entry[1],
                            position,
                            _trusted=True,
                        )
                        del pending_emissions[canon_key]
                        entry = None
                    if entry is None:
                        orig_key = key
                        vals = [val]
                        group_bytes = val_bytes
                    else:
                        orig_key = entry[0]
                        vals = entry[1]
                        vals.append(val)
                        group_bytes = entry[2] + val_bytes
                    if len(vals) >= batch_size or group_bytes >= max_batch_bytes:
                        if time.monotonic() - started > timeout:
                            raise ValueError(timeout_msg)
                        database._reduce_view_group(
                            view_name,
                            canon_key,
                            orig_key,
                            vals,
                            position,
                            _trusted=True,
                        )
                        pending_emissions.pop(canon_key, None)
                    else:
                        pending_emissions[canon_key] = (orig_key, vals, group_bytes)
                cur_replay = end
                cur_checkpoint = position
                page_advanced = True
            if not page_advanced:
                raise ValueError("Historical snapshot is not a complete document boundary")
            return cur_replay, cur_checkpoint

        while cursor_position(replay) < target:
            replay, checkpoint = await asyncio.to_thread(_process_page, replay, checkpoint)
            advanced = True
            await asyncio.sleep(0)
        if (checkpoint or 0) != target_position:
            raise ValueError("Projection checkpoint differs from the requested snapshot")
        if advanced:
            await asyncio.to_thread(
                database._commit_projection_suffix,
                view.name,
                pending_emissions,
                checkpoint,
                replay,
                _trusted=True,
            )
        return await read_groups(database)
    finally:
        if cache_loaded_clean and not advanced and not reset_occurred:
            await asyncio.to_thread(database._close_without_checkpoint)
        else:
            await asyncio.to_thread(database.close)
