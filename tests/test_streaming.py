"""Realtime queue backpressure and snapshot/live replay coverage."""
import asyncio
import base64
import hashlib
import json
import time

import pytest

from foldlitedb.streaming import Subscriber, sse, stream_events
from foldlitedb.streams import read_jsonl_page


def cursor(offset):
    return base64.urlsafe_b64encode(json.dumps({'offset': offset}).encode()).decode()


def test_overflow_delivers_gap_and_discards_unapplied_frames():
    async def run():
        subscriber = Subscriber('documents', max_bytes=150)
        subscriber.offer('frame', {'value': 'x' * 200})
        frame = await subscriber.get()
        assert subscriber.closed and subscriber.size == 0
        assert frame.startswith(b'event: gap\n')
        assert b'reconnect_from_last_applied_cursor' in frame
    asyncio.run(run())


@pytest.mark.parametrize("budget", [{"max_items": 1}, {"max_bytes": 150}])
def test_live_overflow_while_paused_at_a_yield_delivers_one_gap(budget):
    async def run():
        subscriber = Subscriber('documents', **budget)
        events = stream_events(None, subscriber, {'documents': cursor(0)}, stream_id='documents')
        assert (await anext(events)).startswith(b'event: ready\n')

        def offer(n):
            subscriber.offer('frame', {'stream_id': 'documents', 'cursor': cursor(n), 'frame': n})

        offer(1)
        assert (await anext(events)).startswith(b'event: frame\n')
        offer(2)
        offer(3)
        assert subscriber.closed
        assert (await anext(events)).startswith(b'event: gap\n')
        with pytest.raises(StopAsyncIteration):
            await anext(events)
        assert subscriber.queue.empty() and subscriber.size == 0

    asyncio.run(run())


@pytest.mark.parametrize("original,replacement,page_size", [
    (b'1\n', b'3\n', 1),
    (b'1\n', b'2345\n', 1),
    (b'1\n2\n', b'3\n4\n', 2),
    (b'1\n2\n', b'3\n4\n', 1),
])
@pytest.mark.parametrize("change", ["replace_before", "replace_during", "rewrite_during"])
def test_replay_rejects_replaced_snapshot_before_emitting(tmp_path, original, replacement, page_size, change):
    path = tmp_path / 'events.jsonl'
    other = tmp_path / 'replacement.jsonl'
    other.write_bytes(replacement)

    def encode(state):
        return base64.urlsafe_b64encode(json.dumps(state).encode()).decode()

    def read(saved, limit):
        return read_jsonl_page(
            path, json.loads(base64.urlsafe_b64decode(saved)), limit=limit,
            consume=lambda raw, saved: (json.loads(raw), {}), encode=encode, include_cursors=True,
        )

    initial = encode({'offset': 0, 'file': None, 'anchor': hashlib.sha256(b'').hexdigest()})
    client = read(initial, 1)['cursor']
    path.write_bytes(original)
    watermark = read(client, 2)['cursor']
    if change == 'replace_before':
        other.replace(path)
    calls = []

    def page(stream, saved, limit=page_size):
        calls.append(saved)
        assert len(calls) <= 3
        if saved == client:
            if change == 'replace_during':
                other.replace(path)
            elif change == 'rewrite_during':
                path.write_bytes(replacement)
        result = read(saved, limit)
        return result['documents'], result['document_cursors'], result

    async def run():
        events = stream_events(page, Subscriber('s'), {'s': watermark}, stream_id='s', cursor=client,
                               replay_limit=1)
        assert (await anext(events)).startswith(b'event: reset_required\n')
        with pytest.raises(StopAsyncIteration):
            await anext(events)

    asyncio.run(run())
    assert calls[0] == watermark


@pytest.mark.parametrize("end", [0, 1, 4])
def test_replay_rejects_non_advancing_or_unreachable_boundary(end):
    calls = []

    def page(stream, saved, limit=256):
        calls.append(saved)
        assert len(calls) <= 2
        if saved == cursor(3):
            return [], [], {}
        return [end], [cursor(end)], {}

    async def run():
        events = stream_events(page, Subscriber('s'), {'s': cursor(3)}, stream_id='s', cursor=cursor(1))
        assert (await anext(events)).startswith(b'event: reset_required\n')
        with pytest.raises(StopAsyncIteration):
            await anext(events)

    asyncio.run(run())


def test_replay_stops_at_snapshot_mid_page_and_keeps_ahead_client_cursor():
    def page(stream, saved, limit=256):
        return [2, 3], [cursor(2), cursor(3)], {}

    async def run():
        events = stream_events(page, Subscriber('s'), {'s': cursor(2)}, stream_id='s', cursor=cursor(1))
        assert b'"frame":2' in await anext(events)
        assert (await anext(events)).startswith(b'event: ready\n')
        await events.aclose()

        events = stream_events(page, Subscriber('s'), {'s': cursor(2)}, stream_id='s', cursor=cursor(3))
        ready = await anext(events)
        assert ready.startswith(b'event: ready\n') and cursor(3).encode() in ready
        await events.aclose()

    asyncio.run(run())


def test_replay_limit_mid_page_preserves_applied_prefix_and_delivers_gap():
    def page(stream, saved, limit=256):
        return [2, 3, 4], [cursor(2), cursor(3), cursor(4)], {}

    async def run():
        events = stream_events(page, Subscriber('s'), {'s': cursor(4)}, stream_id='s', cursor=cursor(1),
                               replay_limit=1)
        assert b'"frame":2' in await anext(events)
        assert b'replay_budget_exceeded' in await anext(events)
        with pytest.raises(StopAsyncIteration):
            await anext(events)

    asyncio.run(run())


def test_replay_then_live_skips_queued_duplicate():
    async def run():
        subscriber = Subscriber('documents')
        subscriber.offer('frame', {'stream_id': 'documents', 'cursor': cursor(2), 'frame': {'n': 2}})
        subscriber.offer('frame', {'stream_id': 'documents', 'cursor': cursor(3), 'frame': {'n': 3}})
        def page(stream, saved, limit=256):
            n = json.loads(base64.urlsafe_b64decode(saved))['offset']
            return ([{'n': 2}], [cursor(2)], {}) if n == 1 else ([], [], {})
        generator = stream_events(page, subscriber, {'documents': cursor(2)},
                                  stream_id='documents', cursor=cursor(1))
        replay = await anext(generator)
        assert b'"n":2' in replay
        assert (await anext(generator)).startswith(b'event: ready\n')
        live = await anext(generator)
        assert b'"n":3' in live
        await generator.aclose()
    asyncio.run(run())


def test_overflow_during_replay_delivers_gap_without_ready_and_preserves_caller_watermarks():
    async def run():
        subscriber = Subscriber('documents', max_bytes=150)
        caller_watermarks = {'documents': cursor(3)}

        def page(stream, saved, limit=256):
            n = json.loads(base64.urlsafe_b64decode(saved))['offset']
            if n == 1:
                subscriber.offer('frame', {'value': 'x' * 200})
                return ([{'n': 2}], [cursor(2)], {})
            return ([{'n': 3}], [cursor(3)], {})

        events = [event async for event in stream_events(
            page, subscriber, caller_watermarks,
            stream_id='documents', cursor=cursor(1), heartbeat_seconds=0.01,
        )]
        assert len(events) == 2
        assert events[0].startswith(b'event: frame\n')
        assert events[1].startswith(b'event: gap\n')
        assert caller_watermarks == {'documents': cursor(3)}
    asyncio.run(run())


def test_sse_validates_event_name_and_subscriber_close_wakes_stream_immediately():
    for invalid_event in ['', 'frame\nevent: injected', 'frame\r', 'bad:name', None, 123]:
        with pytest.raises(ValueError, match='Invalid SSE event name'):
            sse(invalid_event, {'ok': True})

    async def run():
        subscriber = Subscriber('documents')
        generator = stream_events(
            lambda *_args, **_kw: ([], [], {}),
            subscriber,
            {'documents': cursor(1)},
            stream_id='documents',
            heartbeat_seconds=30,
        )
        first = await anext(generator)
        assert first.startswith(b'event: ready\n')

        started = time.monotonic()

        async def close_soon():
            await asyncio.sleep(0.02)
            subscriber.close()

        closer = asyncio.create_task(close_soon())
        remaining = [event async for event in generator]
        await closer
        assert remaining == []
        assert time.monotonic() - started < 1.0

    asyncio.run(run())
