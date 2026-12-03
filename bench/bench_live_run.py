"""Summary of the live run, from the data root pulled off the VM.

Usage: uv run python bench/bench_live_run.py DATA_ROOT [--until 2026-11-23T05:03:35]

--until ends the run at a fixed UTC time, so a planned window is reported even when the
service kept running past it.

The run is everything the full pipeline produced: it starts at the first stats row that has
pipeline fields (the capture-only stage before it wrote raw logs but no tables) and ends at the
last stats row. Counts of socket messages, drops and checksums come from the stats rows; row
counts, lag and anomalies come from the Parquet tables, so the two sources check each other.
"""

import argparse
import sys
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import orjson
from common import save

# Not readable from the pulled data, and machine() would describe the laptop.
HOST = "Azure Standard_B2as_v2 (2 vCPU, 8 GiB), West US 2, Docker"
MIN_HOURS = 48
DAY_NS = 86_400 * 1_000_000_000


def iso(ts: int) -> str:
    return datetime.fromtimestamp(ts / 1e9, tz=UTC).isoformat(timespec="seconds")


def stats_rows(root: Path) -> list[dict]:
    rows = []
    for path in sorted((root / "stats").glob("date=*/*.jsonl")):
        rows += [orjson.loads(line) for line in path.open("rb")]
    # Rows without `records` are from the capture-only stage.
    return sorted((r for r in rows if "records" in r), key=lambda r: r["ts"])


def processes(rows: list[dict]) -> list[list[dict]]:
    """One venue's rows split by process: total_msgs only goes down when a new one starts."""
    out: list[list[dict]] = []
    for r in rows:
        if not out or r["total_msgs"] < out[-1][-1]["total_msgs"]:
            out.append([])
        out[-1].append(r)
    return out


def from_stats(rows: list[dict]) -> dict:
    venues = {}
    per_ts: Counter = Counter()
    for venue in sorted({r["venue"] for r in rows}):
        mine = [r for r in rows if r["venue"] == venue]
        procs = processes(mine)
        checksum: Counter = Counter()
        for p in procs:
            checksum.update(p[-1].get("checksum", {}))
        for r in mine:
            per_ts[r["ts"]] += r["msgs_per_s"]
        venues[venue] = {
            "messages": sum(r["msgs"] for r in mine),
            "bytes": sum(r["bytes"] for r in mine),
            "peak_minute_msgs_per_s": round(max(r["msgs_per_s"] for r in mine), 1),
            "processes": len(procs),
            "queue_drops": sum(p[-1]["queue_drops"] for p in procs),
            "max_queue_depth": max(r["queue_depth"] for r in mine),
            "checksum": dict(checksum),
        }
    offsets = sorted(r["ntp_offset_ms"] for r in rows if r["ntp_offset_ms"] is not None)
    return {
        "venues": venues,
        "peak_minute_msgs_per_s": round(max(per_ts.values()), 1),
        "ntp_offset_ms": {
            "min": offsets[0],
            "median": offsets[len(offsets) // 2],
            "max": offsets[-1],
            "samples": len(set(offsets)),
        }
        if offsets
        else None,
        "git_shas": sorted({r["git_sha"] for r in rows}),
        "max_disk_used_pct": round(max(r["disk_used_pct"] for r in rows), 1),
    }


def from_tables(root: Path, start: int, end: int) -> dict:
    def pq(table: str) -> str:
        return f"read_parquet('{root}/{table}/**/*.parquet', hive_partitioning=false)"

    rows = {}
    lag = defaultdict(dict)
    for table, stream in (("trades", "trade"), ("bbo", "bbo"), ("book", "book")):
        # quantile_disc is nearest-rank: every value reported is a lag that was observed.
        found = duckdb.sql(f"""
            select venue, count(*) AS n, count(exchange_ts) AS timed,
                   quantile_disc(recv_ts - exchange_ts, [0.5, 0.95, 0.99]) AS q
            from {pq(table)} where recv_ts between {start} and {end}
            group by venue order by venue""").fetchall()
        for venue, n, timed, q in found:
            rows.setdefault(venue, {})[table] = n
            if timed:
                lag[venue][stream] = {"n": timed} | {
                    name: round(v / 1e6, 1)
                    for name, v in zip(("p50", "p95", "p99"), q, strict=True)
                }
    result = {"rows": rows, "lag_ms": dict(lag)}

    days = (end - start) / DAY_NS
    result["anomalies"] = {}
    result["disconnects"] = {}
    if not any(Path(root, "anomalies").rglob("*.parquet")):
        return result
    anomalies = duckdb.sql(f"""
        select venue, type, count(*) from {pq("anomalies")}
        where detected_ts between {start} and {end} group by all order by all""").fetchall()
    for venue, kind, n in anomalies:
        result["anomalies"].setdefault(venue, {})[kind] = {"n": n, "per_24h": round(n / days, 2)}

    # A restart is a disconnect with no end (reason "shutdown"); it ends at the next process's
    # first message, which is the venue's next row in any table.
    gaps = duckdb.sql(f"""
        with d as (
            select venue, start_ts, end_ts, json_extract_string(detail, '$.reason') AS reason
            from {pq("anomalies")}
            where type = 'disconnect' and detected_ts between {start} and {end}),
        next_row as (
            select d.venue, d.start_ts, min(t.recv_ts) AS resumed
            from d join (select venue, recv_ts from {pq("trades")}
                         union all select venue, recv_ts from {pq("bbo")}) t
              on t.venue = d.venue and t.recv_ts > d.start_ts
            where d.end_ts is null group by all)
        select d.venue, d.reason, (coalesce(d.end_ts, n.resumed) - d.start_ts) / 1e9 AS gap_s
        from d left join next_row n using (venue, start_ts) order by d.start_ts""").fetchall()
    for venue in sorted({g[0] for g in gaps}):
        unplanned = sorted(g[2] for g in gaps if g[0] == venue and g[1] != "shutdown")
        shutdowns = [g[2] for g in gaps if g[0] == venue and g[1] == "shutdown"]
        # No gap yet for a restart whose next hour was still open when the data was pulled.
        restarts = [g for g in shutdowns if g is not None]
        entry = {"unplanned": len(unplanned), "restarts": len(shutdowns)}
        if unplanned:
            n = len(unplanned)
            entry |= {
                "recovery_s_p50": round(unplanned[min(n - 1, -(-50 * n // 100) - 1)], 2),
                "recovery_s_p95": round(unplanned[min(n - 1, -(-95 * n // 100) - 1)], 2),
                "recovery_s_max": round(unplanned[-1], 2),
                "unplanned_gap_s": round(sum(unplanned), 2),
            }
        if restarts:
            entry["restart_gap_s"] = round(sum(restarts), 2)
        result["disconnects"][venue] = entry
    reported = duckdb.sql(f"""
        select coalesce(sum(json_extract(detail, '$.rows')::bigint), 0) from {pq("anomalies")}
        where type = 'queue_drop'""").fetchall()[0][0]
    result["queue_drop_rows_in_anomalies"] = reported
    return result


def main(root: Path, until: str | None = None) -> None:
    rows = stats_rows(root)
    if until:
        cutoff = int(datetime.fromisoformat(until).replace(tzinfo=UTC).timestamp() * 1e9)
        rows = [r for r in rows if r["ts"] <= cutoff]
    if not rows:
        sys.exit(f"no pipeline stats rows under {root}/stats")
    start = rows[0]["ts"] - int(rows[0]["interval_s"] * 1e9)
    end = rows[-1]["ts"]
    hours = (end - start) / 3.6e12
    stats = from_stats(rows)
    tables = from_tables(root, start, end)

    messages = sum(v["messages"] for v in stats["venues"].values())
    drops = sum(v["queue_drops"] for v in stats["venues"].values())
    for venue, v in stats["venues"].items():
        v["msgs_per_s"] = round(v["messages"] / (hours * 3600), 1)
        v |= {
            "rows": tables["rows"].get(venue, {}),
            "lag_ms": tables["lag_ms"].get(venue, {}),
            "anomalies": tables["anomalies"].get(venue, {}),
            "disconnects": tables["disconnects"].get(venue, {"unplanned": 0, "restarts": 0}),
        }
    result = {
        "host": HOST,
        "data_root": str(root),
        "start": iso(start),
        "end": iso(end),
        "hours": round(hours, 2),
        "days": round(hours / 24, 2),
        # SPEC: README numbers need a run of at least 48 hours; a shorter one is a draft.
        "complete": hours >= MIN_HOURS,
        "messages": messages,
        "msgs_per_s": round(messages / (hours * 3600), 1),
        "rows_normalized": sum(sum(v["rows"].values()) for v in stats["venues"].values()),
        "queue_drops": drops,
        # Drops the writer counted but the anomalies table doesn't show. Must be 0.
        "unreported_drops": drops - tables.get("queue_drop_rows_in_anomalies", 0),
    } | stats
    path = save("live_run", result)
    kraken = stats["venues"].get("kraken", {}).get("checksum", {})
    print(
        f"{result['hours']} h ({'complete' if result['complete'] else 'DRAFT, under 48 h'}), "
        f"{messages:,} messages at {result['msgs_per_s']}/s, "
        f"{result['rows_normalized']:,} rows, {drops} queue drops"
    )
    for venue, v in stats["venues"].items():
        print(f"  {venue}: {v['messages']:,} msgs, rows {v['rows']}, lag {v['lag_ms']}")
        print(f"    disconnects {v['disconnects']}, anomalies {v['anomalies']}")
    print(f"  kraken checksums: {kraken}; ntp offset ms: {stats['ntp_offset_ms']}")
    print(f"wrote {path}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("root", type=Path)
    ap.add_argument("--until", help="End of the run window, UTC, e.g. 2026-11-23T05:03:35")
    args = ap.parse_args()
    main(args.root, args.until)
