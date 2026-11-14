"""`feednorm run`: one connector task per venue feeding the raw log, plus timers for flushing,
stats, NTP offset and the health ping. SIGINT/SIGTERM flush everything before exit.

This is the capture-only stage (Phase 1.5). Phase 3 adds parse, quality checks and the Parquet
writer behind the same sink.
"""

import asyncio
import logging
import os
import signal
import time
from pathlib import Path

from feednorm.connector import run_venue
from feednorm.health import health_problems, ping
from feednorm.metrics import Stats, StatsLog, disk_used_pct, git_sha, ntp_offset_ms
from feednorm.rawlog import RawLog
from feednorm.venues import VENUES

log = logging.getLogger(__name__)


class CaptureSink:
    """Raw log plus counters. Called from the connector's read loop, so it does no network
    I/O and nothing slower than a zstd write."""

    def __init__(self, rawlogs: dict[str, RawLog], stats: Stats):
        self.rawlogs = rawlogs
        self.stats = stats

    def message(self, venue: str, recv_ts: int, raw: str | bytes) -> None:
        self.rawlogs[venue].message(recv_ts, raw)
        self.stats.on_message(venue, recv_ts, len(raw))

    def event(self, venue: str, recv_ts: int, name: str, **fields) -> None:
        self.rawlogs[venue].event(recv_ts, name, **fields)
        self.stats.on_event(venue, name)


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
    sink = CaptureSink(rawlogs, stats)
    ping_url = os.environ.get("HC_PING_URL")
    if not ping_url:
        log.warning("HC_PING_URL not set; health pings disabled")
    log.info("starting capture for %s, git %s, data in %s", venues, stats.git_sha, data_root)

    async def flush():
        now = time.time_ns()
        for r in rawlogs.values():
            r.maybe_flush(now)

    async def emit_stats():
        rows = stats.rows(time.time_ns(), disk_used_pct(data_root))
        stats_log.write(rows)
        summary = ", ".join(f"{r['venue']} {r['msgs_per_s']:.0f}/s" for r in rows)
        log.info("stats: %s; ntp offset %s ms", summary, stats.ntp_offset_ms)

    async def refresh_ntp():
        # An empty server name turns the check off (tests, offline runs).
        if m["ntp_server"]:
            stats.ntp_offset_ms = await ntp_offset_ms(m["ntp_server"])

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
        tasks.append(asyncio.create_task(run_venue(name, venue_cfg["url"], subs, reconnect, sink)))
    tasks += [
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
    done, _ = await asyncio.wait([stopper, *tasks], return_when=asyncio.FIRST_COMPLETED)
    failed = [t for t in done if t is not stopper and not t.cancelled() and t.exception()]

    log.info("shutting down")
    for t in [*tasks, stopper]:
        t.cancel()
    await asyncio.gather(*tasks, stopper, return_exceptions=True)
    now = time.time_ns()
    for r in rawlogs.values():
        r.event(now, "shutdown")
        r.close()
    stats_log.write(stats.rows(now, disk_used_pct(data_root)))
    stats_log.close()
    if failed:
        raise failed[0].exception()
