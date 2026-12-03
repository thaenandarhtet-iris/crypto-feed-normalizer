"""Render bench/results/*.json into README.md between the BENCH markers, and print the resume
bullets built from the same numbers.

Usage: uv run python bench/render_readme.py

Nothing in the README table is typed by hand. A live run shorter than 48 hours is rendered as a
labeled draft, so a half-finished run can never pass for the final result.
"""

import sys
from pathlib import Path

import orjson
from common import RESULTS

README = Path(__file__).parent.parent / "README.md"
START, END = "<!-- BENCH:START -->", "<!-- BENCH:END -->"
VENUES = {"coinbase": "Coinbase", "kraken": "Kraken", "binanceus": "Binance.US"}


def load(name: str) -> dict | None:
    path = RESULTS / f"{name}.json"
    return orjson.loads(path.read_bytes()) if path.exists() else None


def table(header: list[str], rows: list[list]) -> list[str]:
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    return out + ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]


def lag(v: dict, stream: str) -> str:
    s = v["lag_ms"].get(stream)
    return f"{s['p50']:g} / {s['p95']:g} / {s['p99']:g}" if s else "-"


def live_section(live: dict) -> list[str]:
    status = "" if live["complete"] else " (DRAFT: run still in progress, under 48 h)"
    kraken = live["venues"]["kraken"]["checksum"]
    out = [
        f"### Live run{status}",
        "",
        f"{live['start'][:16]} to {live['end'][:16]} UTC, {live['hours']:g} h ({live['days']:g}"
        f" days) on {live['host']}; code at git {', '.join(live['git_shas'])}.",
        "",
    ]
    out += table(
        ["Metric", "Result"],
        [
            ["Messages received", f"{live['messages']:,}"],
            ["Rows normalized (trades, BBO, book)", f"{live['rows_normalized']:,}"],
            [
                "Sustained / peak-minute rate",
                f"{live['msgs_per_s']:,.0f} / {live['peak_minute_msgs_per_s']:,.0f} msgs/s",
            ],
            [
                "Rows dropped by the writer queue",
                f"{live['queue_drops']} ({live['unreported_drops']} unreported)",
            ],
            [
                "Planned restarts (deploys), each recorded as a disconnect",
                max(v["disconnects"]["restarts"] for v in live["venues"].values()),
            ],
            [
                "Kraken book updates checked against the exchange CRC32",
                f"{kraken.get('ok', 0):,} matched, {kraken.get('mismatch', 0)} mismatched",
            ],
            [
                "VM clock offset vs NTP (error bar on lag)",
                f"{live['ntp_offset_ms']['min']:g} to {live['ntp_offset_ms']['max']:g} ms",
            ],
        ],
    )
    out += [""]
    rows = []
    for key, name in VENUES.items():
        v = live["venues"][key]
        d = v["disconnects"]
        recovery = (
            f"{d['recovery_s_p50']:g} / {d['recovery_s_p95']:g} s" if d.get("unplanned") else "-"
        )
        anomalies = ", ".join(
            f"{k} {a['per_24h']:g}" for k, a in sorted(v["anomalies"].items()) if k != "disconnect"
        )
        rows.append(
            [
                name,
                f"{v['messages']:,}",
                f"{v['msgs_per_s']:g}",
                lag(v, "trade"),
                f"{d['unplanned']} ({recovery})",
                anomalies or "none",
            ]
        )
    out += table(
        [
            "Venue",
            "Messages",
            "Msgs/s",
            "Observed trade lag p50 / p95 / p99, ms",
            "Unplanned disconnects (recovery p50 / p95)",
            "Other anomalies per 24 h",
        ],
        rows,
    )
    return out


def local_section(r: dict) -> list[str]:
    det, thr, sto, flt, crash = (
        r["determinism"],
        r["throughput"],
        r["storage"],
        r["fault_injection"],
        r["crash"],
    )
    rows = [
        [
            "Replay determinism",
            f"{'identical' if det['identical'] else 'MISMATCH'}: {det['rows_compared']:,} rows in"
            f" {sum(t['partitions'] for t in det['tables'].values()):,} partitions,"
            f" {len(det['hours'])} h of live output"
            # The header names the throughput run's commit; say so when this one differs.
            + (f" ({det['day']}, git {det['git']})" if det["git"] != thr["git"] else ""),
        ],
        [
            "Replay throughput, full pipeline with Parquet writes",
            f"{thr['msgs_per_s_full']:,} msgs/s (median of {thr['runs']})",
        ],
        [
            "Per message: read / decode / parse / book and quality / write",
            " / ".join(
                f"{thr['breakdown_us_per_msg'][k]:g}"
                for k in ("read", "decode", "parse", "book_quality", "write")
            )
            + " us",
        ],
        ["orjson vs stdlib json decode", f"{thr['orjson_speedup_vs_json']:g}x faster"],
        [
            "Bytes per message: raw JSON / zstd raw log / Parquet",
            " / ".join(
                f"{sto['bytes_per_message'][k]:g}"
                for k in ("raw_json", "zstd_raw_log", "parquet_all_tables")
            )
            + f" ({sto['ratio_json_to_parquet']:g}x smaller as Parquet)",
        ],
        [
            "Fault injection",
            f"{flt['caught']} of {flt['injected']} caught across {flt['fault_types']} types,"
            f" {flt['false_positives']} false positives, {flt['messages']:,} real messages",
        ],
        [
            "kill -9 during replay",
            f"{crash['killed']} kills, {crash['corrupt_files']} corrupt files,"
            f" {crash['partial_or_wrong_partitions']} partial partitions",
        ],
    ]
    return [
        f"### Replay and benchmarks ({thr['machine']['cpu']}, git {thr['git']})",
        "",
        *table(["Benchmark", "Result"], rows),
    ]


def bullets(r: dict) -> list[str]:
    live, det, thr, sto, flt, crash = (
        r["live_run"],
        r["determinism"],
        r["throughput"],
        r["storage"],
        r["fault_injection"],
        r["crash"],
    )
    p99 = max(v["lag_ms"]["trade"]["p99"] for v in live["venues"].values())
    peak = live["peak_minute_msgs_per_s"]
    checked = live["venues"]["kraken"]["checksum"].get("ok", 0)
    return [
        f"Built an asyncio pipeline normalizing {live['rows_normalized'] / 1e6:.0f}M trades, quotes"
        f" and L2 updates from 3 crypto exchanges over a {live['days']:.0f}-day live run with"
        f" {live['unreported_drops']} silent drops and {p99:.0f} ms p99 observed lag",
        f"Caught {flt['recall']:.0%} of {flt['injected']} injected feed faults across"
        f" {flt['fault_types']} anomaly types with {flt['false_positives']} false positives;"
        f" validated {checked / 1e6:.0f}M Kraken book updates against exchange CRC32 checksums",
        f"Replayed {det['rows_compared'] / 1e6:.1f}M rows identical to live output at"
        f" {thr['msgs_per_s_full'] / 1e3:.0f}k msgs/s ({thr['msgs_per_s_full'] / peak:.0f}x live"
        f" peak); Parquet cut storage {sto['ratio_json_to_parquet']:g}x vs raw JSON;"
        f" {crash['corrupt_files']} corrupt files across {crash['killed']} kill -9 tests",
    ]


def main() -> None:
    names = ("live_run", "determinism", "throughput", "storage", "fault_injection", "crash")
    r = {n: load(n) for n in names}
    missing = [n for n in names if n != "live_run" and r[n] is None]
    if missing:
        sys.exit(f"missing bench/results for: {', '.join(missing)}")
    block = live_section(r["live_run"]) + [""] if r["live_run"] else []
    block += local_section(r)
    block += ["", "Generated by `bench/render_readme.py` from `bench/results/*.json`."]
    text = README.read_text()
    if START not in text or END not in text:
        sys.exit(f"README.md needs {START} and {END}")
    head, rest = text.split(START, 1)
    README.write_text(head + START + "\n" + "\n".join(block) + "\n" + END + rest.split(END, 1)[1])
    print(f"rendered {README}")
    if r["live_run"]:
        draft = "" if r["live_run"]["complete"] else " (DRAFT: live run under 48 h)"
        print(f"\nResume bullets{draft}:")
        for b in bullets(r):
            print(f"- [{len(b)} chars] {b}")


if __name__ == "__main__":
    main()
