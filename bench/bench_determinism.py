"""Live output versus replay output, partition by partition.

Usage: uv run python bench/bench_determinism.py LIVE_ROOT REPLAY_ROOT [--day YYYY-MM-DD]

With --day, only that UTC day's partitions are compared. The replay must still start at the
live process start before it, because the Kraken books and quality state are rebuilt from there.

Each (table, venue, symbol, hour) partition is compared by row count and by a content hash of
its rows in a stable order (sorted by row hash, so file layout and write order don't matter).
Only time from the live pipeline's process start is compared: replay also turns raw data from
earlier processes (or the capture-only stage) into rows that the live run never produced.
`queue_drop` is excluded, since it is the one anomaly that only the live run can produce.
"""

import argparse
from datetime import UTC, datetime
from pathlib import Path

import duckdb
from common import save

from feednorm.rawlog import raw_files, read_raw
from feednorm.writer import TABLES


def process_start(raw_root: Path, venue: str, first_live_ts: int) -> int:
    """recv_ts of the `connected` event (attempt 0) that started the live process."""
    start = None
    for path in raw_files(raw_root, venue):
        for rec in read_raw(path):
            if rec["recv_ts"] > first_live_ts:
                return start
            if rec.get("event") == "connected" and rec.get("attempt") == 0:
                start = rec["recv_ts"]
    return start


def partition_hashes(
    root: Path, table: str, since: dict[str, int], day: str | None = None
) -> dict[tuple, tuple]:
    _, ts, by_symbol = TABLES[table]
    # Reading only the day's directories keeps a week of live data (700M rows) out of memory.
    pattern = f"date={day}/hour=*/*.parquet" if day else "*.parquet"
    files = f"{root}/{table}/**/{pattern}"
    if not list(Path(root, table).rglob(pattern)):
        return {}
    symbol = "symbol" if by_symbol else "''"
    since_case = " ".join(f"when '{v}' then {t}" for v, t in since.items())
    extra = "and type != 'queue_drop'" if table == "anomalies" else ""
    rows = duckdb.sql(f"""
        select venue, {symbol} AS sym, {ts} // 3600000000000 AS hour, count(*) AS n,
               md5(string_agg(h::varchar, ',' order by h)) AS digest
        from (select *, hash(t) AS h
              from read_parquet('{files}', hive_partitioning=false) t)
        where {ts} >= case venue {since_case} else 0 end {extra}
        group by all""").fetchall()
    return {(table, v, s, h): (n, d) for v, s, h, n, d in rows}


def main(live: Path, replay: Path, day: str | None = None) -> None:
    since = {}
    for venue in ("coinbase", "kraken", "binanceus"):
        first = duckdb.sql(
            f"select min(recv_ts) from read_parquet('{live}/*/venue={venue}/**/*.parquet',"
            " hive_partitioning=false, union_by_name=true)"
        ).fetchall()[0][0]
        if first is not None:
            since[venue] = process_start(live, venue, first)
    # Hashed once per table: on a full day each pass reads tens of millions of rows.
    live_parts = {t: partition_hashes(live, t, since, day) for t in TABLES}
    live_hours = {k[3] for parts in live_parts.values() for k in parts}
    if day:
        first = int(datetime.fromisoformat(day).replace(tzinfo=UTC).timestamp()) // 3600
        live_hours &= set(range(first, first + 24))
    report = {"tables": {}, "mismatches": []}
    for table in TABLES:
        a = {k: v for k, v in live_parts[table].items() if k[3] in live_hours}
        b = partition_hashes(replay, table, since, day)
        b = {k: v for k, v in b.items() if k[3] in live_hours}
        keys = sorted(set(a) | set(b), key=str)
        bad = [k for k in keys if a.get(k) != b.get(k)]
        report["tables"][table] = {
            "partitions": len(keys),
            "rows_live": sum(v[0] for v in a.values()),
            "rows_replay": sum(v[0] for v in b.values()),
            "mismatched_partitions": len(bad),
        }
        report["mismatches"] += [
            {"partition": list(k), "live": a.get(k), "replay": b.get(k)} for k in bad[:20]
        ]
    total = sum(t["rows_live"] for t in report["tables"].values())
    report |= {
        "live_root": str(live),
        "replay_root": str(replay),
        "compared_from_ns": since,
        "hours": sorted(live_hours),
        "day": day,
        "rows_compared": total,
        "identical": not report["mismatches"],
    }
    path = save("determinism", report)
    for table, t in report["tables"].items():
        print(
            f"{table:9} partitions {t['partitions']:3}  live {t['rows_live']:>10,}  "
            f"replay {t['rows_replay']:>10,}  mismatched {t['mismatched_partitions']}"
        )
    print(f"identical: {report['identical']} ({total:,} rows) -> {path}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("live", type=Path)
    ap.add_argument("replay", type=Path)
    ap.add_argument("--day", help="Compare only this UTC day, YYYY-MM-DD")
    args = ap.parse_args()
    main(args.live, args.replay, args.day)
