"""Bounded framework-independent realtime document subscriptions and SSE."""
import asyncio
import base64
from dataclasses import dataclass
import json

from .types import _canonical_json


def _json(value):
    return _canonical_json(value, ensure_ascii=True)


def _cursor_fields(cursor):
    if cursor is None:
        return {'offset': 0}
    if not isinstance(cursor, str) or len(cursor) > 4096:
        raise ValueError('Invalid stream cursor')
    try:
        raw = base64.b64decode(cursor.encode('ascii'), altchars=b'-_', validate=True)
        data = json.loads(raw.decode('utf-8'))
        offset = data['offset']
        if type(offset) is not int or offset < 0:
            raise ValueError('Invalid stream offset')
        return data
    except (ValueError, TypeError, KeyError, UnicodeError) as exc:
        raise ValueError('Invalid stream cursor') from exc


def cursor_offset(cursor):
    return _cursor_fields(cursor)['offset']


def sse(event, value):
    if not isinstance(event, str) or not event or any(ch in event for ch in ('\r', '\n', ':')):
        raise ValueError('Invalid SSE event name')
    # No SSE id: native EventSource acknowledgement is not an application commit.
    return ('event: ' + event + '\ndata: ' + _json(value) + '\n\n').encode()


class Subscriber:
    def __init__(self, stream_id, *, max_bytes=1048576, max_items=256):
        if type(max_bytes) is not int or max_bytes < 1 or type(max_items) is not int or max_items < 1:
            raise ValueError('Queue byte and item limits must be positive integers')
        self.stream_id = stream_id
        self.queue = asyncio.Queue(maxsize=max_items)
        self.size = 0
        self.max_bytes = max_bytes
        self._closed = False
        self._wakeup = asyncio.Event()

    @property
    def closed(self):
        return self._closed

    @closed.setter
    def closed(self, value):
        self._closed = bool(value)
        if self._closed:
            self._wakeup.set()

    def close(self):
        self.closed = True

    def accepts(self, stream_id):
        return self.stream_id == '*' or self.stream_id == stream_id

    def offer(self, event, data):
        if self._closed:
            return
        encoded = sse(event, data)
        if self.size + len(encoded) > self.max_bytes or self.queue.full():
            while not self.queue.empty():
                self.queue.get_nowait()
            encoded = sse('gap', {'reason': 'consumer_queue_exceeded', 'recover': 'reconnect_from_last_applied_cursor'})
            self.size = len(encoded)
            self.queue.put_nowait(encoded)
            self.closed = True
            return
        self.size += len(encoded)
        self.queue.put_nowait(encoded)
        self._wakeup.set()

    async def get(self):
        result = await self.queue.get()
        self.size -= len(result)
        if self.queue.empty() and not self._closed:
            self._wakeup.clear()
        return result

    async def _poll(self, timeout):
        while self.queue.empty():
            if self._closed:
                return None
            self._wakeup.clear()
            if not self.queue.empty() or self._closed:
                break
            await asyncio.wait_for(self._wakeup.wait(), timeout=timeout)
        if self.queue.empty():
            return None
        result = self.queue.get_nowait()
        self.size -= len(result)
        if self.queue.empty() and not self._closed:
            self._wakeup.clear()
        return result


@dataclass
class Stream:
    stream_id: str
    cursor: str | None = None
    sequence: int = 0
    caught_up: bool = False
    error: str | None = None
    generation: str | None = None
    projected_offset: int | None = None
    task: object = None


async def stream_events(read_page, subscriber, watermarks, *, stream_id, cursor=None,
                        metadata=lambda: {}, metadata_key="context", replay_limit=4096, heartbeat_seconds=15):
    """Replay through a snapshot watermark, then consume the registered queue.

    Register the subscriber and snapshot watermarks synchronously before calling
    this generator. Duplicate queued suffix documents are skipped at the same
    application cursor. Queue overflow and replay limits are explicit gap frames.
    The reader validates the original watermark before replay. JSONL file
    identities and boundary anchors on replay cursors must match the snapshot.
    The caller owns unregistration and application metadata construction.
    """
    try:
        watermarks = dict(watermarks)
        if cursor is not None and stream_id == '*':
            raise ValueError('A replay cursor requires one explicit stream')
        if cursor is not None:
            if stream_id not in watermarks:
                raise ValueError('Cannot replay a missing stream')
            watermark = watermarks[stream_id]
            snapshot = _cursor_fields(watermark)
            target = snapshot['offset']
            bound_file = snapshot.get('file')
            target_anchor = snapshot.get('anchor')
            replay = cursor
            offset = cursor_offset(replay)
            replay_count = 0
            if watermark is not None and watermark != replay and not subscriber.closed:
                # A cursor from before file creation may be unbound. Validate
                # the actual snapshot before it can be replaced by replay data.
                await asyncio.to_thread(read_page, stream_id, watermark, limit=1)
            while offset < target:
                if subscriber.closed:
                    while not subscriber.queue.empty():
                        yield await subscriber.get()
                    return
                frames, cursors, _ = await asyncio.to_thread(read_page, stream_id, replay)
                # Check the page through the snapshot boundary before exposing
                # any row. An in-place rewrite can preserve file identity.
                pending = []
                for frame, end in zip(frames, cursors, strict=True):
                    fields = _cursor_fields(end)
                    if not offset < fields['offset'] <= target:
                        raise ValueError('Replay cursor failed to advance to the snapshot boundary')
                    if bound_file is not None and fields.get('file') != bound_file:
                        raise ValueError('Replay file changed since the snapshot')
                    offset = fields['offset']
                    if offset == target and target_anchor is not None and fields.get('anchor') != target_anchor:
                        raise ValueError('Replay boundary changed since the snapshot')
                    pending.append((frame, end))
                    if offset == target or replay_count + len(pending) > replay_limit:
                        break
                if not pending:
                    raise ValueError('Replay watermark is no longer available')
                if offset < target and target_anchor is not None:
                    # The page did not include the anchor. Recheck it against
                    # the source after the read, before yielding this page.
                    await asyncio.to_thread(read_page, stream_id, watermark, limit=1)
                for frame, end in pending:
                    replay_count += 1
                    if replay_count > replay_limit:
                        yield sse('gap', {'reason': 'replay_budget_exceeded', 'recover': 'request_fresh_bootstrap', 'retry_after_seconds': 5})
                        return
                    replay = end
                    yield sse('frame', {'stream_id': stream_id, 'cursor': end, 'frame': frame})
                if subscriber.closed:
                    while not subscriber.queue.empty():
                        yield await subscriber.get()
                    return
            # Validate even an empty replay. Keep a client ahead of the indexer
            # at its acknowledged position while it waits for the shared tail.
            await asyncio.to_thread(read_page, stream_id, replay, limit=1)
            watermarks[stream_id] = replay
        if subscriber.closed:
            while not subscriber.queue.empty():
                yield await subscriber.get()
            return
        yield sse('ready', {'streams': watermarks, metadata_key: metadata()})
        while True:
            if subscriber.closed and subscriber.queue.empty():
                return
            try:
                encoded = await subscriber._poll(heartbeat_seconds)
            except asyncio.TimeoutError:
                if subscriber.closed and subscriber.queue.empty():
                    return
                yield sse('heartbeat', {metadata_key: metadata()})
                continue
            if encoded is None:
                return
            if encoded.startswith(b'event: frame\n'):
                value = json.loads(encoded.split(b'data: ', 1)[1])
                marker = watermarks.get(value['stream_id'])
                if marker is not None and cursor_offset(value['cursor']) <= cursor_offset(marker):
                    continue
                watermarks[value['stream_id']] = value['cursor']
            yield encoded
    except (ValueError, OSError, KeyError) as exc:
        yield sse('reset_required', {'reason': str(exc)})
