"""End to end: all three venue tasks against local servers replaying captured fixture messages,
then SIGTERM. Everything received must be on disk after shutdown: the raw log ending with a
shutdown event, Parquet rows for every venue, and a final stats row."""

import asyncio
import os
import signal

import duckdb
from captured import recorded
from websockets.asyncio.server import serve

from feednorm.config import load_config
from feednorm.metrics import read_latest_rows
from feednorm.rawlog import raw_files, read_raw
from feednorm.service import run_service

N = 80


async def test_sigterm_flushes_raw_logs_parquet_and_final_stats(tmp_path, monkeypatch):
    monkeypatch.delenv("HC_PING_URL", raising=False)
    sent = {v: asyncio.Event() for v in ("coinbase", "kraken", "binanceus")}
    texts = {v: [raw for _, raw, _ in recorded(v)][:N] for v in sent}

    async def handler(ws):
        venue = ws.request.path.strip("/")
        await ws.recv()  # first subscribe; Kraken sends more, which the server ignores
        for raw in texts[venue]:
            await ws.send(raw)
        sent[venue].set()
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        cfg = load_config()
        for name, venue in cfg["venues"].items():
            venue["url"] = f"ws://127.0.0.1:{port}/{name}"
        # Long timers: everything must reach disk because of shutdown, not a timer.
        cfg["metrics"] |= {"ntp_server": "", "flush_interval_s": 3600, "stats_interval_s": 3600}

        service = asyncio.create_task(run_service(cfg, tmp_path))
        for e in sent.values():
            await asyncio.wait_for(e.wait(), 5)
        await asyncio.sleep(0.3)  # let the last frames arrive
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(service, 10)

    for venue in cfg["venues"]:
        records = [r for p in raw_files(tmp_path, venue) for r in read_raw(p)]
        assert records[0]["event"] == "connected"
        assert [r["raw"] for r in records if "raw" in r] == texts[venue]
        assert records[-1]["event"] == "shutdown"

    assert list(tmp_path.rglob(".*.tmp")) == []
    counts = dict(
        duckdb.sql(
            f"select venue, count(*) from read_parquet('{tmp_path}/bbo/**/*.parquet',"
            " hive_partitioning=false) group by 1"
        ).fetchall()
    )
    assert set(counts) == set(cfg["venues"])
    anomalies = duckdb.sql(
        f"select venue, type, json_extract_string(detail, '$.reason') from read_parquet("
        f"'{tmp_path}/anomalies/**/*.parquet', hive_partitioning=false)"
    ).fetchall()
    assert sorted(a for a in anomalies if a[1] == "disconnect") == [
        (v, "disconnect", "shutdown") for v in sorted(cfg["venues"])
    ]

    rows = {r["venue"]: r for r in read_latest_rows(tmp_path)}
    assert set(rows) == set(cfg["venues"])
    assert all(r["total_msgs"] == N for r in rows.values())
    assert (
        rows["kraken"]["checksum"]["mismatch"] == 0
        if "mismatch" in rows["kraken"]["checksum"]
        else True
    )
    assert all(r["queue_drops"] == 0 for r in rows.values())
