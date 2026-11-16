"""Connector behavior against a local WebSocket server: no exchange traffic in CI."""

import asyncio
import random

import orjson
import pytest
from websockets.asyncio.server import serve

from feednorm.connector import run_venue

FAST = {"base_s": 0.01, "cap_s": 0.05, "healthy_reset_s": 300.0, "silence_timeout_s": 5.0}
SUB = [{"type": "subscribe", "channels": ["matches"]}]


class RecordingSink:
    def __init__(self):
        self.records = []

    def message(self, venue, recv_ts, raw):
        self.records.append(("msg", venue, recv_ts, raw))

    def event(self, venue, recv_ts, name, **fields):
        self.records.append(("event", venue, recv_ts, name, fields))

    def names(self):
        return [r[3] if r[0] == "event" else r[3] for r in self.records]


async def run_until(sink, url, cfg, done, timeout=5.0):
    task = asyncio.create_task(run_venue("test", url, SUB, cfg, sink, random.Random(0)))
    try:
        async with asyncio.timeout(timeout):
            while not done():
                await asyncio.sleep(0.01)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_reconnects_and_resubscribes_after_server_closes():
    subscribes = []
    connections = 0

    async def handler(ws):
        nonlocal connections
        connections += 1
        subscribes.append(orjson.loads(await ws.recv()))
        if connections == 1:
            for i in range(3):
                await ws.send(f'{{"n":{i}}}')
            await ws.close(code=1011, reason="test drop")
        else:
            await ws.send('{"n":"after"}')
            await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        sink = RecordingSink()
        await run_until(
            sink, f"ws://127.0.0.1:{port}", FAST, lambda: '{"n":"after"}' in sink.names()
        )

    assert subscribes == SUB * 2
    assert sink.names() == [
        "connected",
        '{"n":0}',
        '{"n":1}',
        '{"n":2}',
        "closed",
        "reconnect_wait",
        "connected",
        '{"n":"after"}',
    ]
    closed = next(r for r in sink.records if r[0] == "event" and r[3] == "closed")
    assert closed[4] == {"code": 1011, "reason": "test drop"}
    stamps = [r[2] for r in sink.records]
    assert stamps == sorted(stamps)


async def test_silent_connection_is_treated_as_dead():
    async def handler(ws):
        await ws.recv()
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        sink = RecordingSink()
        cfg = FAST | {"silence_timeout_s": 0.1}
        await run_until(
            sink, f"ws://127.0.0.1:{port}", cfg, lambda: "silence_timeout" in sink.names()
        )

    assert sink.names()[:2] == ["connected", "silence_timeout"]


async def test_failed_connects_escalate_backoff():
    async with serve(lambda ws: None, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
    # The server is gone, so the port refuses connections.
    sink = RecordingSink()
    waits = lambda: [r[4] for r in sink.records if r[0] == "event" and r[3] == "reconnect_wait"]  # noqa: E731
    await run_until(sink, f"ws://127.0.0.1:{port}", FAST, lambda: len(waits()) >= 3)

    assert "connect_failed" in sink.names()
    assert [w["attempt"] for w in waits()[:3]] == [1, 2, 3]
    assert all(w["delay_s"] <= FAST["cap_s"] for w in waits())


async def test_outbox_messages_are_sent_on_the_open_connection():
    received = []

    async def handler(ws):
        async for raw in ws:
            received.append(orjson.loads(raw))
            if len(received) == 1:
                await ws.send('{"n":"ready"}')

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        sink = RecordingSink()
        outbox = asyncio.Queue()
        task = asyncio.create_task(
            run_venue("test", f"ws://127.0.0.1:{port}", SUB, FAST, sink, random.Random(0), outbox)
        )
        async with asyncio.timeout(5):
            while '{"n":"ready"}' not in sink.names():
                await asyncio.sleep(0.01)
            outbox.put_nowait({"method": "resync"})
            while len(received) < 2:
                await asyncio.sleep(0.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert received == [SUB[0], {"method": "resync"}]
