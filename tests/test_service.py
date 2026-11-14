"""End to end: all three venue tasks against a local server, then SIGTERM. Everything received
must be on disk after shutdown, in order, ending with a shutdown event."""

import asyncio
import os
import signal

from websockets.asyncio.server import serve

from feednorm.config import load_config
from feednorm.metrics import read_latest_rows
from feednorm.rawlog import raw_files, read_raw
from feednorm.service import run_service


async def test_sigterm_flushes_raw_logs_and_final_stats(tmp_path, monkeypatch):
    monkeypatch.delenv("HC_PING_URL", raising=False)
    sent = asyncio.Event()

    async def handler(ws):
        await ws.recv()  # subscribe
        for i in range(5):
            await ws.send(f'{{"n":{i}}}')
        sent.set()
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        cfg = load_config()
        for venue in cfg["venues"].values():
            venue["url"] = f"ws://127.0.0.1:{port}"
        # Long flush interval: rows must reach disk because of shutdown, not the timer.
        cfg["metrics"] |= {"ntp_server": "", "flush_interval_s": 3600, "stats_interval_s": 3600}

        service = asyncio.create_task(run_service(cfg, tmp_path))
        await asyncio.wait_for(sent.wait(), 5)
        await asyncio.sleep(0.2)  # let all three connections deliver
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(service, 5)

    for venue in cfg["venues"]:
        records = [r for p in raw_files(tmp_path, venue) for r in read_raw(p)]
        assert records[0]["event"] == "connected"
        assert [r["raw"] for r in records if "raw" in r] == [f'{{"n":{i}}}' for i in range(5)]
        assert records[-1]["event"] == "shutdown"
    rows = {r["venue"]: r for r in read_latest_rows(tmp_path)}
    assert set(rows) == set(cfg["venues"])
    assert all(r["total_msgs"] == 5 for r in rows.values())
