"""DuckDB sanity summary of a run's Parquet output and stats rows.

Usage: uv run python scripts/run_summary.py data/local-run
"""

import sys
from pathlib import Path

import duckdb


def main(root: str) -> None:
    def pq(table: str) -> str:
        return f"read_parquet('{root}/{table}/**/*.parquet', hive_partitioning=false)"

    def show(title: str, sql: str) -> None:
        print(f"\n{title}")
        duckdb.sql(sql).show(max_width=200)

    spans = " union all ".join(
        f"select '{t}' AS tbl, venue, count(*) AS n_rows, count(distinct symbol) AS symbols,"
        f" round((max(recv_ts) - min(recv_ts)) / 60e9, 1) AS span_min from {pq(t)} group by all"
        for t in ("trades", "bbo", "book")
    )
    show("Rows and time span per table and venue", spans + " order by tbl, venue")
    show("Observed lag (recv_ts - exchange_ts), ms", f"""
        select venue, 'trade' stream, count(*) n,
               round(quantile_cont((recv_ts - exchange_ts) / 1e6, 0.5), 1) p50,
               round(quantile_cont((recv_ts - exchange_ts) / 1e6, 0.95), 1) p95,
               round(quantile_cont((recv_ts - exchange_ts) / 1e6, 0.99), 1) p99
        from {pq('trades')} group by venue
        union all
        select venue, 'bbo', count(*), round(quantile_cont((recv_ts - exchange_ts) / 1e6, 0.5), 1),
               round(quantile_cont((recv_ts - exchange_ts) / 1e6, 0.95), 1),
               round(quantile_cont((recv_ts - exchange_ts) / 1e6, 0.99), 1)
        from {pq('bbo')} where exchange_ts is not null group by venue
        order by venue, stream""")
    show("Trade-ID continuity per venue (from the Parquet rows alone)", f"""
        with t as (
            select venue, symbol, trade_id::bigint AS id,
                   lag(trade_id::bigint) over (
                       partition by venue, symbol order by recv_ts, trade_id::bigint) AS prev
            from {pq('trades')})
        select venue, count(*) - count(distinct (symbol, id)) duplicate_ids,
               sum(case when id - prev > 1 then id - prev - 1 else 0 end) missing_ids
        from t group by venue order by venue""")
    show("Crossed or locked BBO rows", f"""
        select venue, count(*) filter (where bid_px > ask_px) crossed,
               count(*) filter (where bid_px = ask_px) locked, count(*) total
        from {pq('bbo')} group by venue order by venue""")
    if not any(Path(root, "anomalies").rglob("*.parquet")):
        print("\nAnomalies\nnone recorded")
    else:
        show("Anomalies", f"""
            select venue, type, severity, count(*) AS n from {pq('anomalies')}
            group by all order by venue, n desc""")
    show("Cross-venue BTC-USD mid, 1-minute medians, spread between venues (bps)", f"""
        with m as (
            select venue, time_bucket(interval 1 minute, make_timestamp(recv_ts // 1000)) AS bucket,
                   median((bid_px + ask_px) / 2) AS mid
            from {pq('bbo')} where symbol = 'BTC-USD' group by all)
        select count(distinct bucket) AS n_minutes,
               round(median((max_mid - min_mid) / min_mid * 1e4), 2) median_bps,
               round(max((max_mid - min_mid) / min_mid * 1e4), 2) max_bps
        from (select bucket, max(mid) AS max_mid, min(mid) AS min_mid, count(*) AS venues
              from m group by bucket having count(*) = 3)""")
    show("Stats rows: last row per venue", f"""
        select venue, total_msgs, queue_drops, reconnects, checksum, round(ntp_offset_ms, 1) ntp_ms
        from read_json_auto('{root}/stats/**/*.jsonl')
        qualify row_number() over (partition by venue order by ts desc) = 1 order by venue""")
    show("Bytes on disk per table", f"""
        select split_part(filename, '/', {root.count('/') + 2}) tbl, count(*) files,
               round(sum(size) / 1e6, 1) mb
        from (select filename, size from read_blob('{root}/**/*.parquet')
              union all select filename, size from read_blob('{root}/raw/**/*.zst'))
        group by 1 order by 1""")


if __name__ == "__main__":
    main(sys.argv[1].rstrip("/"))
