"""Parquet writer: content round trip, hourly files, atomic visibility and queue overflow."""

import asyncio
import dataclasses
import json

import duckdb
import pyarrow.parquet as pq
from captured import recorded

from feednorm.models import Trade
from feednorm.venues import kraken
from feednorm.writer import HOUR_NS, ParquetSink, QueuedWriter


def trades(n: int, start_ts: int = 1_794_645_000 * 10**9, step: int = 10**9) -> list[Trade]:
    return [
        Trade(
            "binanceus",
            "BTC-USD",
            start_ts + i * step - 5,
            start_ts + i * step,
            str(100 + i),
            67000.0 + i,
            f"{67000 + i}.00",
            0.5,
            "buy",
            None,
        )
        for i in range(n)
    ]


def query(sql: str) -> list[tuple]:
    return duckdb.sql(sql).fetchall()


def parquet(root, table: str) -> str:
    return f"read_parquet('{root}/{table}/**/*.parquet', hive_partitioning=false)"


def visible(root):
    return sorted(root.rglob("*.parquet"))


def test_round_trip_keeps_every_field(tmp_path):
    sink = ParquetSink(tmp_path, batch_rows=7)
    rows = trades(20)
    for t in rows:
        sink.add("trades", t)
    sink.close()
    (path,) = visible(tmp_path)
    assert "trades/venue=binanceus/symbol=BTC-USD/date=" in str(path)
    table = pq.read_table(path)
    assert table.num_rows == 20
    assert pq.ParquetFile(path).metadata.num_row_groups == 3  # 7 + 7 + 6
    assert [Trade(**r) for r in table.to_pylist()] == rows


def test_book_levels_round_trip(tmp_path):
    sink = ParquetSink(tmp_path)
    books = [
        r
        for ts, _, m in recorded("kraken")
        for r in kraken.parse(m, ts)
        if type(r).__name__ == "BookUpdate"
    ]
    for b in books:
        sink.add("book", b)
    sink.close()
    got = query(
        f"select symbol, snapshot, len(bids), checksum from {parquet(tmp_path, 'book')}"
        " order by recv_ts, symbol"
    )
    want = sorted(
        ((b.recv_ts, b.symbol), (b.symbol, b.snapshot, len(b.bids), b.checksum)) for b in books
    )
    assert got == [w for _, w in want]


def test_hour_change_closes_the_previous_hour(tmp_path):
    sink = ParquetSink(tmp_path)
    start = 1_794_645_000 * 10**9 // HOUR_NS * HOUR_NS
    for t in trades(3, start_ts=start + HOUR_NS - 2 * 10**9):  # 2 in one hour, 1 in the next
        sink.add("trades", t)
    first_hour = visible(tmp_path)
    assert len(first_hour) == 1 and pq.read_table(first_hour[0]).num_rows == 2
    sink.close()
    assert len(visible(tmp_path)) == 2


def test_unclosed_file_is_never_visible(tmp_path):
    sink = ParquetSink(tmp_path, batch_rows=5)
    for t in trades(12):
        sink.add("trades", t)
    # Row groups are on disk, but a crash now leaves only the hidden .tmp file.
    assert visible(tmp_path) == []
    (tmp,) = tmp_path.rglob(".*.tmp")
    assert tmp.stat().st_size > 0
    assert query(f"select count(*) from glob('{tmp_path}/**/*.parquet')") == [(0,)]


async def test_full_queue_counts_drops_and_reports_them(tmp_path):
    sink = ParquetSink(tmp_path)
    w = QueuedWriter(sink, maxsize=5)
    rows = trades(12)
    for t in rows[:8]:
        w.emit("trades", t)  # writer not running yet: 3 of these drop
    assert w.drops["binanceus"] == 3
    task = asyncio.create_task(w.run())
    await w.queue.join()
    for t in rows[8:]:
        w.emit("trades", t)
    await w.drain_and_close(task)
    written = query(f"select trade_id from {parquet(tmp_path, 'trades')} order by trade_id")
    assert [r[0] for r in written] == [t.trade_id for t in rows[:5] + rows[8:]]
    (a,) = pq.read_table(next(tmp_path.glob("anomalies/**/*.parquet"))).to_pylist()
    assert a["type"] == "queue_drop" and json.loads(a["detail"]) == {
        "rows": 3,
        "tables": {"trades": 3},
    }
    assert (a["start_ts"], a["end_ts"]) == (rows[5].recv_ts, rows[7].recv_ts)


async def test_drops_reported_at_shutdown_even_without_later_rows(tmp_path):
    w = QueuedWriter(ParquetSink(tmp_path), maxsize=2)
    for t in trades(4):
        w.emit("trades", t)
    await w.drain_and_close(asyncio.create_task(w.run()))
    (a,) = pq.read_table(next(tmp_path.glob("anomalies/**/*.parquet"))).to_pylist()
    assert json.loads(a["detail"])["rows"] == 2


def test_symbol_column_and_partition_agree_in_duckdb(tmp_path):
    sink = ParquetSink(tmp_path)
    for t in trades(3) + [dataclasses.replace(t, symbol="ETH-USD") for t in trades(2)]:
        sink.add("trades", t)
    sink.close()
    # Default hive detection: the symbol= directory and the symbol column must not conflict.
    got = query(
        f"select symbol, count(*) from read_parquet('{tmp_path}/trades/**/*.parquet')"
        " group by 1 order by 1"
    )
    assert got == [("BTC-USD", 3), ("ETH-USD", 2)]
