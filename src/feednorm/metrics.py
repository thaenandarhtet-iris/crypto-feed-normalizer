"""Per-venue counters, periodic stats rows, clock offset and disk usage.

Stats rows are JSON lines under stats/date=<YYYY-MM-DD>/<start_ts>.jsonl, one row per venue per
interval. Each row carries the git SHA, so any live result can be matched to the code that made it.
"""

import asyncio
import logging
import os
import shutil
import subprocess
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import ntplib
import orjson

log = logging.getLogger(__name__)

# Events that end a connection; "connected" after the first one is a reconnect.
DISCONNECT_EVENTS = {"closed", "silence_timeout", "connect_timeout", "connect_failed"}


@dataclass
class VenueCounters:
    messages: int = 0
    bytes: int = 0
    last_recv_ts: int | None = None
    connects: int = 0
    disconnects: int = 0
    interval_messages: int = 0
    interval_bytes: int = 0


@dataclass
class Stats:
    venues: list[str]
    git_sha: str
    start_ts: int
    counters: dict[str, VenueCounters] = field(default_factory=dict)
    ntp_offset_ms: float | None = None

    def __post_init__(self):
        self.counters = {v: VenueCounters() for v in self.venues}
        self.last_rows_ts = self.start_ts

    def on_message(self, venue: str, recv_ts: int, size: int) -> None:
        # size is len() of the socket text; venue JSON is ASCII, so that is the byte count.
        c = self.counters[venue]
        c.messages += 1
        c.interval_messages += 1
        c.bytes += size
        c.interval_bytes += size
        c.last_recv_ts = recv_ts

    def on_event(self, venue: str, name: str) -> None:
        c = self.counters[venue]
        if name == "connected":
            c.connects += 1
        elif name in DISCONNECT_EVENTS:
            c.disconnects += 1

    def ages(self, now_ts: int) -> dict[str, float | None]:
        """Seconds since each venue's last message; None if it has sent nothing yet."""
        return {
            v: (now_ts - c.last_recv_ts) / 1e9 if c.last_recv_ts else None
            for v, c in self.counters.items()
        }

    def rows(
        self, now_ts: int, disk_used_pct: float, extra: dict[str, dict] | None = None
    ) -> list[dict]:
        """One row per venue for the interval since the previous call; resets interval counters.
        The interval is measured, so a partial last interval at shutdown is labeled correctly.
        `extra` adds per-venue fields from the pipeline and writer."""
        interval_s = (now_ts - self.last_rows_ts) / 1e9
        self.last_rows_ts = now_ts
        ages = self.ages(now_ts)
        out = []
        for venue, c in self.counters.items():
            out.append(
                {
                    "ts": now_ts,
                    "git_sha": self.git_sha,
                    "venue": venue,
                    "interval_s": interval_s,
                    "msgs": c.interval_messages,
                    "msgs_per_s": c.interval_messages / interval_s if interval_s > 0 else 0.0,
                    "bytes": c.interval_bytes,
                    "total_msgs": c.messages,
                    "last_msg_age_s": ages[venue],
                    "reconnects": max(c.connects - 1, 0),
                    "disconnects": c.disconnects,
                    "ntp_offset_ms": self.ntp_offset_ms,
                    "disk_used_pct": disk_used_pct,
                }
                | (extra or {}).get(venue, {})
            )
            c.interval_messages = 0
            c.interval_bytes = 0
        return out


def lag_summary(lag_ns: dict[str, list[int]]) -> dict[str, dict]:
    """Observed lag percentiles in ms per stream for one interval. Nearest-rank on the sorted
    samples, so every reported value is a lag that was actually seen."""
    out = {}
    for stream, values in lag_ns.items():
        if not values:
            continue
        values = sorted(values)
        n = len(values)
        out[stream] = {"n": n} | {
            f"p{q}": round(values[min(n - 1, -(-q * n // 100) - 1)] / 1e6, 3) for q in (50, 95, 99)
        }
    return out


class StatsLog:
    def __init__(self, root: Path):
        self.root = root
        self.file = None
        self.date = None

    def write(self, rows: list[dict]) -> None:
        if not rows:
            return
        date = f"{datetime.fromtimestamp(rows[0]['ts'] / 1e9, tz=UTC):%Y-%m-%d}"
        if date != self.date:
            self.close()
            d = self.root / "stats" / f"date={date}"
            d.mkdir(parents=True, exist_ok=True)
            self.file = (d / f"{rows[0]['ts']}.jsonl").open("ab")
            self.date = date
        self.file.write(b"".join(orjson.dumps(r) + b"\n" for r in rows))
        self.file.flush()

    def close(self) -> None:
        if self.file:
            self.file.close()
            self.file = None


def read_latest_rows(root: Path) -> list[dict]:
    """Latest row per venue from the newest stats file, for `feednorm status` and health."""
    files = sorted((root / "stats").glob("date=*/*.jsonl"), key=lambda p: (p.parent.name, p.name))
    latest = {}
    for path in files[-2:]:
        for line in path.open("rb"):
            row = orjson.loads(line)
            latest[row["venue"]] = row
    return list(latest.values())


def disk_used_pct(path: Path) -> float:
    usage = shutil.disk_usage(path)
    return 100.0 * usage.used / usage.total


def git_sha() -> str:
    if sha := os.environ.get("FEEDNORM_GIT_SHA"):
        return sha
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, check=True
        )
    except (FileNotFoundError, subprocess.CalledProcessError):
        return "unknown"
    return out.stdout.strip()


async def ntp_offset_ms(server: str) -> float | None:
    """Local clock minus server clock, in ms. Positive means the local clock runs ahead, which
    inflates observed lag by the same amount."""
    try:
        resp = await asyncio.to_thread(ntplib.NTPClient().request, server, version=3, timeout=5)
    except (ntplib.NTPException, OSError) as e:
        log.warning("NTP query to %s failed: %s", server, e)
        return None
    # ntplib's offset is server minus local.
    return round(-resp.offset * 1000, 3)
