"""Run every venue's parse() over captured raw files and count what comes out.

Usage: uv run python scripts/parse_check.py data/live

Reports records by type, Control kinds, unknown message types and parse errors per venue, plus
parse throughput. Used to check the parsers against far more traffic than the fixtures hold.
"""

import sys
import time
from collections import Counter
from pathlib import Path

import orjson

from feednorm.rawlog import raw_files, read_raw
from feednorm.venues import VENUES


def main(root: Path) -> None:
    for venue, mod in VENUES.items():
        records, controls, unknown, errors = Counter(), Counter(), Counter(), Counter()
        n = 0
        elapsed = 0.0
        for path in raw_files(root, venue):
            for rec in read_raw(path):
                if "raw" not in rec:
                    continue
                n += 1
                msg = orjson.loads(rec["raw"])
                start = time.perf_counter()
                try:
                    out = mod.parse(msg, rec["recv_ts"])
                except (KeyError, ValueError, TypeError) as e:
                    errors[f"{type(e).__name__}: {e}"] += 1
                    continue
                finally:
                    elapsed += time.perf_counter() - start
                for r in out:
                    name = type(r).__name__
                    records[name] += 1
                    if name == "Control":
                        controls[r.kind] += 1
                        if r.kind == "unknown":
                            unknown[r.detail["type"]] += 1
        rate = n / elapsed if elapsed else 0
        print(f"{venue}: {n:,} messages, parse {rate:,.0f} msgs/s (parse only, one core)")
        print(f"  records {dict(records)}")
        print(f"  control {dict(controls)}")
        print(f"  unknown {dict(unknown) or 'none'}")
        print(f"  errors  {dict(errors) or 'none'}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
