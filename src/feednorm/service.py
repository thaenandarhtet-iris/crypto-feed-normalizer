"""`feednorm run`: one connector task per venue. Each message goes to the raw log first, then
through the pipeline (parse, Kraken book, quality checks) into a bounded queue that the Parquet
writer drains. Timers flush the raw log, write stats rows, close finished Parquet hours, refresh
the NTP offset and ping the health check. SIGINT/SIGTERM drain and flush everything before exit.
"""

import asyncio
import logging
import os
import signal
import time
from pathlib import Path

from feednorm.connector import run_venue
from feednorm.health import health_problems, ping, ping_url_from_env
from feednorm.metrics import Stats, StatsLog, disk_used_pct, git_sha, lag_summary, ntp_offset_ms
from feednorm.pipeline import Pipeline
from feednorm.rawlog import RawLog
from feednorm.venues import VENUES
from feednorm.writer import HOUR_NS, ParquetSink, QueuedWriter

log = logging.getLogger(__name__)


class LiveSink:
    """What the connectors call. Raw log first, so a message is kept even if a later stage
    fails on it; then counters; then the pipeline. All of it is in-memory or a buffered zstd
    write, so the read loop never waits on the network or a Parquet flush."""

    def __init__(self, rawlogs: dict[str, RawLog], stats: Stats, pipeline: Pipeline):
        self.rawlogs = rawlogs
        self.stats = stats
        self.pipeline = pipeline

    def message(self, venue: str, recv_ts: int, raw: str | bytes) -> None:
        self.rawlogs[venue].message(recv_ts, raw)
        self.stats.on_message(venue, recv_ts, len(raw))
        self.pipeline.message(venue, recv_ts, raw)

    def event(self, venue: str, recv_ts: int, name: str, **fields) -> None:
        self.rawlogs[venue].event(recv_ts, name, **fields)
        self.stats.on_event(venue, name)
        self.pipeline.event(venue, recv_ts, name, **fields)


async def every(interval_s: float, fn) -> None:
    while True:
        await asyncio.sleep(interval_s)
        await fn()


async def run_service(cfg: dict, data_root: Path) -> None:
    data_root.mkdir(parents=True, exist_ok=True)
    m = cfg["metrics"]
    venues = list(cfg["venues"])
    flush_ns = int(m["flush_interval_s"] * 1e9)
    rawlogs = {v: RawLog(data_root, v, flush_interval_ns=flush_ns) for v in venues}
    stats = Stats(venues, git_sha(), time.time_ns())
    stats_log = StatsLog(data_root)
    writer = QueuedWriter(
        ParquetSink(data_root, cfg["writer"]["batch_rows"]), cfg["writer"]["queue_size"]
    )
    outboxes = {v: asyncio.Queue() for v in venues}

    def resync(venue: str, symbol: str) -> None:
        log.warning("%s: book checksum mismatch on %s, resubscribing", venue, symbol)
        for msg in VENUES[venue].resync_messages(cfg["venues"][venue], symbol):
            outboxes[venue].put_nowait(msg)

    pipeline = Pipeline(cfg, writer.emit, on_resync=resync, collect_lag=True)
    sink = LiveSink(rawlogs, stats, pipeline)
    ping_url = ping_url_from_env(os.environ.get("HC_PING_URL"))
    log.info("starting pipeline for %s, git %s, data in %s", venues, stats.git_sha, data_root)

    def extra() -> dict[str, dict]:
        out = {}
        for v in venues:
            c = pipeline.counts[v]
            out[v] = {
                "lag_ms": lag_summary(pipeline.drain_lag(v)),
                "queue_depth": writer.queue.qsize(),
                "queue_drops": writer.drops[v],
                "records": dict(c.records),
                "anomalies": dict(c.anomalies),
                "checksum": dict(c.checksum),
            }
        return out

    async def flush():
        now = time.time_ns()
        for r in rawlogs.values():
            r.maybe_flush(now)

    async def emit_stats():
        rows = stats.rows(time.time_ns(), disk_used_pct(data_root), extra())
        stats_log.write(rows)
        summary = ", ".join(f"{r['venue']} {r['msgs_per_s']:.0f}/s" for r in rows)
        log.info("stats: %s; ntp offset %s ms", summary, stats.ntp_offset_ms)

    async def refresh_ntp():
        # An empty server name turns the check off (tests, offline runs).
        if m["ntp_server"]:
            stats.ntp_offset_ms = await ntp_offset_ms(m["ntp_server"])

    async def close_hours():
        # Hours a quiet venue has moved past still get their files closed and visible.
        await writer.close_before(time.time_ns() // HOUR_NS)

    async def health():
        problems = health_problems(
            stats.ages(time.time_ns()),
            disk_used_pct(data_root),
            m["health_max_msg_age_s"],
            m["disk_alert_pct"],
        )
        if problems:
            log.warning("unhealthy: %s", problems)
        if ping_url:
            await ping(ping_url, problems)

    await refresh_ntp()
    tasks = []
    for name in venues:
        venue_cfg = cfg["venues"][name]
        subs = VENUES[name].subscribe_messages(venue_cfg, cfg["symbols"])
        reconnect = cfg["reconnect"] | {
            "silence_timeout_s": venue_cfg.get(
                "silence_timeout_s", cfg["reconnect"]["silence_timeout_s"]
            )
        }
        tasks.append(
            asyncio.create_task(
                run_venue(name, venue_cfg["url"], subs, reconnect, sink, outbox=outboxes[name])
            )
        )
    writer_task = asyncio.create_task(writer.run())
    tasks += [
        asyncio.create_task(every(60, close_hours)),
        asyncio.create_task(every(m["flush_interval_s"], flush)),
        asyncio.create_task(every(m["stats_interval_s"], emit_stats)),
        asyncio.create_task(every(m["ntp_interval_s"], refresh_ntp)),
        asyncio.create_task(every(m["healthcheck_interval_s"], health)),
    ]

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    stopper = asyncio.create_task(stop.wait())
    # A crashed timer task must not leave the run half-alive; stop on the first failure too.
    done, _ = await asyncio.wait(
        [stopper, writer_task, *tasks], return_when=asyncio.FIRST_COMPLETED
    )
    failed = [t for t in done if t is not stopper and not t.cancelled() and t.exception()]

    log.info("shutting down")
    for t in [*tasks, stopper]:
        t.cancel()
    await asyncio.gather(*tasks, stopper, return_exceptions=True)
    now = time.time_ns()
    for v in venues:
        # Through the sink, so the pipeline records the stop as a disconnect too.
        sink.event(v, now, "shutdown")
        rawlogs[v].close()
    if not writer_task.done():
        await writer.drain_and_close(writer_task)
    stats_log.write(stats.rows(now, disk_used_pct(data_root), extra()))
    stats_log.close()
    if failed:
        raise failed[0].exception()
