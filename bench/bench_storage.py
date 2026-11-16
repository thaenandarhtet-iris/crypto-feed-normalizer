"""Bytes per message: raw JSON text, the zstd raw log, and Parquet per table.

Usage: uv run python bench/bench_storage.py DATA_ROOT [PARQUET_ROOT]

DATA_ROOT holds raw/; PARQUET_ROOT (default DATA_ROOT) holds the tables made from the same raw
files, such as a replay of them, so both sides cover exactly the same messages.
"""

import sys
from pathlib import Path

import duckdb
from common import save

from feednorm.rawlog import raw_files, read_raw
from feednorm.venues import VENUES
from feednorm.writer import TABLES


def main(data_root: Path, parquet_root: Path) -> None:
    messages = json_bytes = zstd_bytes = 0
    by_venue = {}
    for venue in VENUES:
        files = raw_files(data_root, venue)
        n = b = 0
        for path in files:
            for rec in read_raw(path):
                if "raw" in rec:
                    n += 1
                    b += len(rec["raw"])
        z = sum(p.stat().st_size for p in files)
        by_venue[venue] = {
            "messages": n,
            "json_bytes": b,
            "zstd_bytes": z,
            "json_bytes_per_msg": round(b / n, 1) if n else None,
            "zstd_bytes_per_msg": round(z / n, 1) if n else None,
        }
        messages += n
        json_bytes += b
        zstd_bytes += z
    tables = {}
    for table in TABLES:
        files = list(Path(parquet_root, table).rglob("*.parquet"))
        if not files:
            continue
        rows = duckdb.sql(
            f"select count(*) from read_parquet('{parquet_root}/{table}/**/*.parquet',"
            " hive_partitioning=false)"
        ).fetchall()[0][0]
        size = sum(p.stat().st_size for p in files)
        tables[table] = {
            "rows": rows,
            "bytes": size,
            "files": len(files),
            "bytes_per_row": round(size / rows, 1),
        }
    parquet_bytes = sum(t["bytes"] for t in tables.values())
    result = {
        "data_root": str(data_root),
        "parquet_root": str(parquet_root),
        "messages": messages,
        "bytes_per_message": {
            "raw_json": round(json_bytes / messages, 1),
            "zstd_raw_log": round(zstd_bytes / messages, 1),
            "parquet_all_tables": round(parquet_bytes / messages, 1),
        },
        "totals_mb": {
            "raw_json": round(json_bytes / 1e6, 1),
            "zstd_raw_log": round(zstd_bytes / 1e6, 1),
            "parquet_all_tables": round(parquet_bytes / 1e6, 1),
        },
        "ratio_json_to_parquet": round(json_bytes / parquet_bytes, 2),
        "ratio_json_to_zstd": round(json_bytes / zstd_bytes, 2),
        "by_venue": by_venue,
        "tables": tables,
    }
    path = save("storage", result)
    bpm = result["bytes_per_message"]
    print(
        f"{messages:,} messages: raw JSON {bpm['raw_json']} B/msg, zstd raw log "
        f"{bpm['zstd_raw_log']} B/msg, Parquet (all tables) {bpm['parquet_all_tables']} B/msg"
    )
    print(
        f"Parquet is {result['ratio_json_to_parquet']}x smaller than raw JSON; "
        f"zstd raw log {result['ratio_json_to_zstd']}x"
    )
    for t, v in tables.items():
        print(
            f"  {t:9} {v['rows']:>10,} rows {v['bytes'] / 1e6:7.1f} MB "
            f"{v['bytes_per_row']:6.1f} B/row in {v['files']} files"
        )
    print(path)


if __name__ == "__main__":
    root = Path(sys.argv[1])
    main(root, Path(sys.argv[2]) if len(sys.argv) > 2 else root)
