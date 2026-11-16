"""Parquet output: one file per table, venue, symbol and UTC hour, written in row groups.

Layout: <root>/<table>/venue=<v>/symbol=<s>/date=<YYYY-MM-DD>/hour=<HH>/<first_ts>.parquet
(anomalies have no symbol level). Rows go to a hidden `.tmp` file in row groups of
`batch_rows`, and the file is renamed into place with os.replace() when its hour closes or the
service stops, so a reader never sees a partial file. A crash leaves only a `.tmp` that readers
ignore; the raw log still has every message, and a replay rebuilds that hour.

One file per hour instead of one per 5 s batch: with ~40 partitions per flush, 5 s batches
would make about 30,000 small files an hour. See docs/decisions.md.

`QueuedWriter` puts a bounded queue in front for the live service, so a slow disk never blocks
the socket reads. A full queue drops the row, counts it and reports a `queue_drop` anomaly; it
never drops silently.
"""

import asyncio
import logging
import os
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from feednorm.models import ANOMALY_SCHEMA, BBO_SCHEMA, BOOK_SCHEMA, TRADE_SCHEMA
from feednorm.quality import anomaly

log = logging.getLogger(__name__)

HOUR_NS = 3600 * 1_000_000_000

# table -> (schema, timestamp field used for partitioning, partitioned by symbol)
TABLES = {
    "trades": (TRADE_SCHEMA, "recv_ts", True),
    "bbo": (BBO_SCHEMA, "recv_ts", True),
    "book": (BOOK_SCHEMA, "recv_ts", True),
    "anomalies": (ANOMALY_SCHEMA, "detected_ts", False),
}


class _Part:
    def __init__(self, final: Path, schema: pa.Schema):
        final.parent.mkdir(parents=True, exist_ok=True)
        self.final = final
        self.tmp = final.with_name(f".{final.name}.tmp")
        self.schema = schema
        self.writer = pq.ParquetWriter(self.tmp, schema, compression="zstd")
        self.buffer: list = []
        self.rows = 0

    def write_buffer(self) -> None:
        if not self.buffer:
            return
        cols = {name: [getattr(r, name) for r in self.buffer] for name in self.schema.names}
        self.writer.write_table(pa.Table.from_pydict(cols, schema=self.schema))
        self.rows += len(self.buffer)
        self.buffer = []

    def close(self) -> None:
        self.write_buffer()
        self.writer.close()
        os.replace(self.tmp, self.final)


class ParquetSink:
    def __init__(self, root: Path, batch_rows: int = 5000):
        self.root = root
        self.batch_rows = batch_rows
        self.parts: dict[tuple, _Part] = {}
        self.latest_hour: dict[tuple[str, str], int] = {}
        self.rows_written: Counter = Counter()

    def add(self, table: str, rec) -> None:
        schema, ts_field, by_symbol = TABLES[table]
        hour = getattr(rec, ts_field) // HOUR_NS
        symbol = rec.symbol if by_symbol else None
        key = (table, rec.venue, symbol, hour)
        part = self.parts.get(key)
        if part is None:
            part = self.parts[key] = _Part(self._path(key, getattr(rec, ts_field)), schema)
            # A venue's times only move forward, so its older hours for this table are done.
            vt = (table, rec.venue)
            if hour > self.latest_hour.get(vt, hour - 1):
                self.latest_hour[vt] = hour
                self._close(lambda k: k[0] == table and k[1] == rec.venue and k[3] < hour)
        part.buffer.append(rec)
        if len(part.buffer) >= self.batch_rows:
            part.write_buffer()

    def add_many(self, items: list[tuple[str, object]]) -> None:
        for table, rec in items:
            self.add(table, rec)

    def close_before(self, hour: int) -> None:
        """Close every file for hours before this one (hours since the epoch). The live service
        calls this on a timer so a venue that goes quiet still gets its hour closed."""
        self._close(lambda k: k[3] < hour)

    def close(self) -> None:
        self._close(lambda k: True)

    def _close(self, pred) -> None:
        for key in [k for k in self.parts if pred(k)]:
            part = self.parts.pop(key)
            part.close()
            self.rows_written[key[0]] += part.rows

    def _path(self, key: tuple, first_ts: int) -> Path:
        table, venue, symbol, hour = key
        dt = datetime.fromtimestamp(hour * 3600, tz=UTC)
        d = self.root / table / f"venue={venue}"
        if symbol is not None:
            d = d / f"symbol={symbol}"
        return d / f"date={dt:%Y-%m-%d}" / f"hour={dt:%H}" / f"{first_ts}.parquet"


class QueuedWriter:
    def __init__(self, sink: ParquetSink, maxsize: int):
        self.sink = sink
        self.queue: asyncio.Queue = asyncio.Queue(maxsize)
        self.lock = asyncio.Lock()
        self.drops: Counter = Counter()  # venue -> rows dropped, ever
        # venue -> [first_ts, last_ts, rows, Counter(table)] for drops not yet reported
        self.pending: dict[str, list] = {}

    def emit(self, table: str, rec) -> None:
        """Called from the read loop; never waits."""
        venue = rec.venue
        ts = getattr(rec, TABLES[table][1])
        if self.pending and self.queue.qsize() < self.queue.maxsize - len(self.pending):
            self._report_drops()
        try:
            self.queue.put_nowait((table, rec))
        except asyncio.QueueFull:
            self.drops[venue] += 1
            p = self.pending.setdefault(venue, [ts, ts, 0, Counter()])
            p[1] = ts
            p[2] += 1
            p[3][table] += 1

    def _report_drops(self) -> None:
        for venue, (first, last, rows, tables) in self.pending.items():
            log.error("%s: queue full, dropped %d rows", venue, rows)
            detail = {"rows": rows, "tables": dict(tables)}
            self.queue.put_nowait(
                (
                    "anomalies",
                    anomaly(last, venue, None, "connection", "queue_drop", detail, first, last),
                )
            )
        self.pending.clear()

    async def run(self) -> None:
        while True:
            batch = [await self.queue.get()]
            while len(batch) < 20_000:
                try:
                    batch.append(self.queue.get_nowait())
                except asyncio.QueueEmpty:
                    break
            async with self.lock:
                await asyncio.to_thread(self.sink.add_many, batch)
            for _ in batch:
                self.queue.task_done()

    async def close_before(self, hour: int) -> None:
        async with self.lock:
            await asyncio.to_thread(self.sink.close_before, hour)

    async def drain_and_close(self, run_task: asyncio.Task) -> None:
        """Shutdown: write everything still queued, report any unreported drops, close files."""
        if self.pending:
            # Room is guaranteed once the queue is drained, so report after waiting.
            await self.queue.join()
            self._report_drops()
        await self.queue.join()
        run_task.cancel()
        await asyncio.gather(run_task, return_exceptions=True)
        async with self.lock:
            await asyncio.to_thread(self.sink.close)
