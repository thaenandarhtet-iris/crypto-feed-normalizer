"""kill -9 the replay at random points and check what a reader sees afterwards.

Usage: uv run python bench/bench_crash.py RAW_ROOT [--runs 20] [--seed 3]

One uninterrupted replay of RAW_ROOT is the reference. Then the replay is started RUNS times
and killed with SIGKILL after a random delay within the reference run time. After each kill:
  - every visible .parquet file must open and read completely (corrupt files: target 0);
  - every visible partition must equal the reference partition exactly, by row count and a
    content hash (partial files: target 0);
  - rows missing compared with the reference are counted; they are the hours still open at
    the kill, which a replay of the raw log rebuilds;
  - leftover hidden .tmp files are counted (readers ignore them).
"""

import argparse
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
from common import save

REPLAY = [sys.executable, "-c", "from feednorm.cli import app; app()", "replay"]


def partitions(root: Path) -> dict[str, tuple[int, str]]:
    """partition directory (relative) -> (rows, content digest) over its visible files."""
    out = {}
    dirs = {p.parent for p in root.rglob("*.parquet")}
    for d in dirs:
        rows, digest = duckdb.sql(
            f"select count(*), md5(string_agg(h::varchar, ',' order by h)) from "
            f"(select hash(t) AS h from read_parquet('{d}/*.parquet', hive_partitioning=false) t)"
        ).fetchall()[0]
        out[str(d.relative_to(root))] = (rows, digest)
    return out


def corrupt_files(root: Path) -> list[str]:
    bad = []
    for p in root.rglob("*.parquet"):
        try:
            meta = pq.read_metadata(p)
            if pq.read_table(p).num_rows != meta.num_rows:
                bad.append(str(p))
        except (OSError, ValueError) as e:  # pyarrow raises ArrowInvalid, a ValueError
            bad.append(f"{p}: {e}")
    return bad


def main(raw_root: Path, runs: int, seed: int) -> None:
    rng = random.Random(seed)
    work = Path(tempfile.mkdtemp(prefix="feednorm-crash-", dir="data"))
    try:
        ref = work / "reference"
        start = time.perf_counter()
        subprocess.run(
            [*REPLAY, "--raw", str(raw_root), "--out", str(ref)], check=True, capture_output=True
        )
        ref_seconds = time.perf_counter() - start
        reference = partitions(ref)
        ref_rows = sum(r for r, _ in reference.values())
        print(f"reference: {ref_rows:,} rows in {len(reference)} partitions, {ref_seconds:.0f} s")
        trials = []
        for n in range(runs):
            out = work / f"kill-{n}"
            delay = rng.uniform(1.0, ref_seconds)
            proc = subprocess.Popen(
                [*REPLAY, "--raw", str(raw_root), "--out", str(out)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            time.sleep(delay)
            finished = proc.poll() is not None
            if not finished:
                os.kill(proc.pid, signal.SIGKILL)
            proc.wait()
            seen = partitions(out) if out.exists() else {}
            wrong = [k for k, v in seen.items() if reference.get(k) != v]
            visible_rows = sum(r for r, _ in seen.values())
            trial = {
                "kill_after_s": round(delay, 2),
                "finished_before_kill": finished,
                "visible_partitions": len(seen),
                "visible_rows": visible_rows,
                "rows_missing": ref_rows - visible_rows,
                "partitions_not_matching_reference": len(wrong),
                "corrupt_files": len(corrupt_files(out)) if out.exists() else 0,
                "tmp_files_left": len(list(out.rglob(".*.tmp"))) if out.exists() else 0,
            }
            trials.append(trial)
            print(
                f"kill {n:2} at {delay:5.1f} s: {len(seen):3} partitions visible, "
                f"{trial['rows_missing']:>9,} rows missing, {len(wrong)} mismatched, "
                f"{trial['corrupt_files']} corrupt, {trial['tmp_files_left']} .tmp"
            )
            shutil.rmtree(out, ignore_errors=True)
        killed = [t for t in trials if not t["finished_before_kill"]]
        result = {
            "raw_root": str(raw_root),
            "runs": runs,
            "killed": len(killed),
            "seed": seed,
            "reference_rows": ref_rows,
            "reference_partitions": len(reference),
            "reference_seconds": round(ref_seconds, 1),
            "corrupt_files": sum(t["corrupt_files"] for t in trials),
            "partial_or_wrong_partitions": sum(
                t["partitions_not_matching_reference"] for t in trials
            ),
            "max_rows_missing": max(t["rows_missing"] for t in trials),
            "trials": trials,
        }
        path = save("crash", result)
        print(
            f"{len(killed)} kills: {result['corrupt_files']} corrupt files, "
            f"{result['partial_or_wrong_partitions']} partial or wrong partitions, "
            f"max {result['max_rows_missing']:,} rows missing -> {path}"
        )
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("raw_root", type=Path)
    ap.add_argument("--runs", type=int, default=20)
    ap.add_argument("--seed", type=int, default=3)
    a = ap.parse_args()
    main(a.raw_root, a.runs, a.seed)
