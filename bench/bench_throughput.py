"""Replay throughput on captured raw data, with a per-stage breakdown and orjson vs json.

Usage: uv run python bench/bench_throughput.py RAW_ROOT [--minutes 15] [--runs 5]

Messages from the first MINUTES of the raw data (every venue) are loaded into memory first, so
each stage is timed on its own and disk reads don't blur the numbers. Every stage is the median
of RUNS runs. Stages:
  read     zstd decompress and decode the raw-log records (from the files)
  decode   orjson.loads of each venue message
  parse    venue parse() on already-decoded messages
  pipeline decode + parse + Kraken book + quality checks, rows discarded
  full     pipeline + Parquet writer to a temp directory, files closed
book_quality = pipeline - decode - parse; write = full - pipeline.
"""

import argparse
import json
import statistics
import tempfile
import time
from pathlib import Path

import orjson
from common import save

from feednorm.config import load_config
from feednorm.pipeline import Pipeline
from feednorm.rawlog import raw_files, read_raw
from feednorm.venues import VENUES
from feednorm.writer import ParquetSink


def load(raw_root: Path, minutes: float) -> tuple[list[tuple], float]:
    """(venue, kind, recv_ts, payload) in recorded order per venue, and read seconds.

    Each venue starts at its first process start (a `connected` event with attempt 0), so
    the sample has the subscribe snapshots and every Kraken book update is checksum-verified,
    as in a live run; data from before that would skip the book work entirely."""
    items = []
    start = time.perf_counter()
    for venue in VENUES:
        first = None
        for path in raw_files(raw_root, venue):
            for rec in read_raw(path):
                if first is None:
                    if rec.get("event") == "connected" and rec.get("attempt") == 0:
                        first = rec["recv_ts"]
                    else:
                        continue
                if rec["recv_ts"] > first + minutes * 60e9:
                    break
                if "raw" in rec:
                    items.append((venue, "msg", rec["recv_ts"], rec["raw"]))
                else:
                    fields = {k: v for k, v in rec.items() if k not in ("recv_ts", "event")}
                    items.append((venue, "event", rec["recv_ts"], (rec["event"], fields)))
    return items, time.perf_counter() - start


def timed(fn, runs: int) -> float:
    fn()  # warm-up, not counted
    times = []
    for _ in range(runs):
        start = time.perf_counter()
        fn()
        times.append(time.perf_counter() - start)
    return statistics.median(times)


def main(raw_root: Path, minutes: float, runs: int) -> None:
    cfg = load_config()
    items, read_s = load(raw_root, minutes)
    msgs = [(v, ts, raw) for v, kind, ts, raw in items if kind == "msg"]
    n = len(msgs)
    raw_bytes = sum(len(raw) for _, _, raw in msgs)
    decoded = [(v, ts, orjson.loads(raw)) for v, ts, raw in msgs]
    print(f"{n:,} messages, {raw_bytes / 1e6:.0f} MB of JSON, {runs} runs per stage")

    def feed(pipeline: Pipeline) -> None:
        for venue, kind, ts, payload in items:
            if kind == "msg":
                pipeline.message(venue, ts, payload)
            else:
                pipeline.event(venue, ts, payload[0], **payload[1])

    def full() -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sink = ParquetSink(Path(tmp), cfg["writer"]["batch_rows"])
            feed(Pipeline(cfg, sink.add))
            sink.close()

    # Stage loops drop each result, like the pipeline does; keeping millions of objects alive
    # in a list adds allocation and GC cost that the real pipeline never pays.
    def decode_orjson() -> None:
        for _, _, raw in msgs:
            orjson.loads(raw)

    def decode_json() -> None:
        for _, _, raw in msgs:
            json.loads(raw)

    def parse() -> None:
        for venue, ts, m in decoded:
            VENUES[venue].parse(m, ts)

    stage = {
        "decode_orjson": timed(decode_orjson, runs),
        "decode_json": timed(decode_json, runs),
        "parse": timed(parse, runs),
        "pipeline": timed(lambda: feed(Pipeline(cfg, lambda t, r: None)), runs),
        "full": timed(full, runs),
    }
    breakdown = {
        "read": read_s,
        "decode": stage["decode_orjson"],
        "parse": stage["parse"],
        "book_quality": stage["pipeline"] - stage["decode_orjson"] - stage["parse"],
        "write": stage["full"] - stage["pipeline"],
    }
    per_venue = {v: sum(1 for m in msgs if m[0] == v) for v in VENUES}
    result = {
        "raw_root": str(raw_root),
        "minutes": minutes,
        "runs": runs,
        "messages": n,
        "messages_by_venue": per_venue,
        "json_mb": round(raw_bytes / 1e6, 1),
        "seconds": {k: round(v, 3) for k, v in stage.items()},
        "breakdown_seconds": {k: round(v, 3) for k, v in breakdown.items()},
        "breakdown_us_per_msg": {k: round(v / n * 1e6, 2) for k, v in breakdown.items()},
        "msgs_per_s_full": round(n / stage["full"]),
        "msgs_per_s_full_with_read": round(n / (stage["full"] + read_s)),
        "orjson_speedup_vs_json": round(stage["decode_json"] / stage["decode_orjson"], 2),
    }
    path = save("throughput", result)
    print(
        f"full pipeline: {result['msgs_per_s_full']:,} msgs/s "
        f"({result['msgs_per_s_full_with_read']:,} including reading the raw files)"
    )
    for k, v in result["breakdown_us_per_msg"].items():
        print(f"  {k:13} {v:6.2f} us/msg")
    print(f"orjson {result['orjson_speedup_vs_json']}x faster than json -> {path}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("raw_root", type=Path)
    ap.add_argument("--minutes", type=float, default=15)
    ap.add_argument("--runs", type=int, default=5)
    a = ap.parse_args()
    main(a.raw_root, a.minutes, a.runs)
