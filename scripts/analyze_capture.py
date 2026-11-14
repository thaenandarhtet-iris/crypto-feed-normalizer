"""Measure the venue behaviors that drive the gap-detection and timestamp design, from a raw
capture made by scripts/capture.py. Prints a markdown report.

    uv run python scripts/analyze_capture.py data/phase1/capture
"""

import json
import statistics
import sys
import zlib
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path


def read(path: Path, exact_numbers: bool = False):
    """Yield (recv_ts, message) for data lines; connection event lines are skipped."""
    parse_float = Decimal if exact_numbers else float
    for line in path.open():
        rec = json.loads(line)
        if "raw" in rec:
            yield rec["recv_ts"], json.loads(rec["raw"], parse_float=parse_float)


def events(path: Path) -> Counter:
    return Counter(json.loads(line).get("event") for line in path.open() if '"event"' in line)


def iso_ns(ts: str) -> int:
    # RFC3339 with up to 9 fractional digits; datetime only keeps 6, so split the fraction off.
    head, _, frac = ts.rstrip("Z").partition(".")
    whole = datetime.fromisoformat(head + "+00:00")
    return int(whole.timestamp()) * 10**9 + int(frac.ljust(9, "0")[:9] or 0)


def frac_digits(ts: str) -> int:
    return len(ts.rstrip("Z").partition(".")[2])


def diffs(values: list[int]) -> Counter:
    out = Counter()
    for a, b in zip(values, values[1:], strict=False):
        d = b - a
        out["+1" if d == 1 else ("<=0" if d <= 0 else ">1")] += 1
    return out


def pct(values: list[float], q: float) -> float:
    return statistics.quantiles(values, n=100, method="inclusive")[int(q) - 1] if values else 0.0


def lag_line(name: str, lags_ns: list[int]) -> str:
    ms = [x / 1e6 for x in lags_ns]
    if not ms:
        return f"| {name} | 0 | | | | |"
    return (
        f"| {name} | {len(ms)} | {pct(ms, 50):.1f} | {pct(ms, 95):.1f} | {pct(ms, 99):.1f} "
        f"| {min(ms):.1f} |"
    )


def regressions(ts: list[int]) -> int:
    return sum(1 for a, b in zip(ts, ts[1:], strict=False) if b < a)


def coinbase(path: Path):
    trade_ids = defaultdict(list)
    match_seq = defaultdict(list)
    all_seq = defaultdict(list)
    ex_ts = defaultdict(list)
    hb_times = defaultdict(list)
    hb_vs_seen = Counter()
    types = Counter()
    precision = Counter()
    lags = defaultdict(list)
    sides = Counter()
    for recv_ts, m in read(path):
        t = m.get("type")
        types[t] += 1
        pid = m.get("product_id")
        if "time" in m:
            precision[(t, frac_digits(m["time"]))] += 1
        if t in ("match", "last_match"):
            trade_ids[pid].append(m["trade_id"])
            match_seq[pid].append(m["sequence"])
            sides[m["side"]] += 1
            if t == "match":
                ts = iso_ns(m["time"])
                ex_ts[("match", pid)].append(ts)
                lags["match"].append(recv_ts - ts)
        if t == "ticker":
            ts = iso_ns(m["time"])
            ex_ts[("ticker", pid)].append(ts)
            lags["ticker"].append(recv_ts - ts)
        if t in ("match", "ticker"):
            all_seq[pid].append(m["sequence"])
        if t == "heartbeat":
            hb_times[pid].append(recv_ts)
            seen = trade_ids[pid][-1] if trade_ids[pid] else None
            if seen is not None:
                d = m["last_trade_id"] - seen
                hb_vs_seen["equal" if d == 0 else ("hb ahead" if d > 0 else "hb behind")] += 1

    print("## Coinbase Exchange\n")
    print(f"Message types: {dict(types)}\n")
    print(f"Timestamp fractional digits by type: {dict(precision)}\n")
    print("| product | trade_id +1 | trade_id >1 | trade_id <=0 | match seq >1 |")
    print("|---|---|---|---|---|")
    for pid in sorted(trade_ids):
        td = diffs(trade_ids[pid])
        sd = diffs(match_seq[pid])
        print(f"| {pid} | {td['+1']} | {td['>1']} | {td['<=0']} | {sd['>1']} |")
    print()
    seq_d = Counter()
    for pid in all_seq:
        seq_d.update(diffs(all_seq[pid]))
    print(f"Sequence diffs across matches+ticker per product: {dict(seq_d)}\n")
    gaps = [
        (b - a) / 1e9
        for ts in hb_times.values()
        for a, b in zip(ts, ts[1:], strict=False)
    ]
    if gaps:
        print(f"Heartbeat interval s: median {statistics.median(gaps):.3f}, max {max(gaps):.3f}\n")
    print(f"Heartbeat last_trade_id vs last match received before it: {dict(hb_vs_seen)}\n")
    print(f"Maker side counts in matches: {dict(sides)}\n")
    reg = Counter()
    for (kind, _), v in ex_ts.items():
        reg[kind] += regressions(v)
    print(f"exchange_ts regressions by channel: {dict(reg)}\n")
    return lags


def kraken_checksum(asks, bids, fmt) -> int:
    def level(price, qty):
        return (fmt(price, "p").replace(".", "").lstrip("0")) + (
            fmt(qty, "q").replace(".", "").lstrip("0")
        )

    top_asks = sorted(asks.items())[:10]
    top_bids = sorted(bids.items(), reverse=True)[:10]
    s = "".join(level(p, q) for p, q in top_asks) + "".join(level(p, q) for p, q in top_bids)
    return zlib.crc32(s.encode()) & 0xFFFFFFFF


def kraken(path: Path):
    trade_ids = defaultdict(list)
    ex_ts = defaultdict(list)
    types = Counter()
    precision = Counter()
    lags = defaultdict(list)
    hb_times = []
    instruments = {}
    books = {}
    check = Counter()
    trailing_zero_numbers = 0
    numbers_seen = 0
    ticker_ts_present = Counter()
    for recv_ts, m in read(path, exact_numbers=True):
        ch = m.get("channel") or m.get("method")
        types[(ch, m.get("type"))] += 1
        if ch == "heartbeat":
            hb_times.append(recv_ts)
        if ch == "instrument":
            for pair in m["data"].get("pairs", []):
                instruments[pair["symbol"]] = pair
        if ch == "trade":
            for d in m["data"]:
                trade_ids[d["symbol"]].append(d["trade_id"])
                ts = iso_ns(d["timestamp"])
                precision[("trade", frac_digits(d["timestamp"]))] += 1
                ex_ts[("trade", d["symbol"])].append(ts)
                lags["trade"].append(recv_ts - ts)
        if ch == "ticker":
            for d in m["data"]:
                has_ts = "timestamp" in d
                ticker_ts_present[has_ts] += 1
                if has_ts:
                    ts = iso_ns(d["timestamp"])
                    precision[("ticker", frac_digits(d["timestamp"]))] += 1
                    ex_ts[("ticker", d["symbol"])].append(ts)
                    if m["type"] == "update":
                        lags["ticker"].append(recv_ts - ts)
        if ch == "book":
            for d in m["data"]:
                sym = d["symbol"]
                if m["type"] == "snapshot":
                    books[sym] = ({}, {})
                asks, bids = books[sym]
                for side, levels in ((asks, d["asks"]), (bids, d["bids"])):
                    for lv in levels:
                        numbers_seen += 2
                        for x in (str(lv["price"]), str(lv["qty"])):
                            trailing_zero_numbers += "." in x and x.endswith("0")
                        if lv["qty"] == 0:
                            side.pop(lv["price"], None)
                        else:
                            side[lv["price"]] = lv["qty"]
                for side, rev in ((asks, False), (bids, True)):
                    for p in sorted(side, reverse=rev)[10:]:
                        del side[p]
                ts = iso_ns(d["timestamp"])
                precision[("book", frac_digits(d["timestamp"]))] += 1
                ex_ts[("book", sym)].append(ts)
                if m["type"] == "update":
                    lags["book"].append(recv_ts - ts)
                inst = instruments.get(sym)

                def str_fmt(x, _kind):
                    return str(x)

                def precision_fmt(x, kind, inst=inst):
                    places = inst["price_precision"] if kind == "p" else inst["qty_precision"]
                    return f"{x:.{places}f}"

                check[("str(Decimal)", kraken_checksum(asks, bids, str_fmt) == d["checksum"])] += 1
                if inst:
                    ok = kraken_checksum(asks, bids, precision_fmt) == d["checksum"]
                    check[("fixed-point", ok)] += 1

    print("## Kraken v2\n")
    print(f"Message types: { {f'{k[0]}/{k[1]}': v for k, v in types.items()} }\n")
    print(f"Timestamp fractional digits: {dict(precision)}\n")
    print(f"Ticker messages with timestamp field: {dict(ticker_ts_present)}\n")
    print("| pair | trade_id +1 | trade_id >1 | trade_id <=0 |")
    print("|---|---|---|---|")
    for sym in sorted(trade_ids):
        td = diffs(trade_ids[sym])
        print(f"| {sym} | {td['+1']} | {td['>1']} | {td['<=0']} |")
    print()
    if hb_times:
        gaps = [(b - a) / 1e9 for a, b in zip(hb_times, hb_times[1:], strict=False)]
        print(f"Heartbeats: {len(hb_times)}, max interval {max(gaps, default=0):.3f} s\n")
    print(f"Book checksum results (formatter, match): {dict(check)}\n")
    print(f"Book numbers with trailing zeros in raw JSON: {trailing_zero_numbers}/{numbers_seen}\n")
    for sym in ("BTC/USD", "ETH/USD", "SOL/USD"):
        if sym in instruments:
            i = instruments[sym]
            precision_pair = f"{i['price_precision']}/{i['qty_precision']}"
            print(f"Instrument {sym}: price/qty precision {precision_pair}")
    print()
    reg = Counter()
    for (kind, _), v in ex_ts.items():
        reg[kind] += regressions(v)
    print(f"exchange_ts regressions by channel: {dict(reg)}\n")
    back_ms = [
        (a - b) / 1e6
        for (kind, _), v in ex_ts.items()
        if kind == "ticker"
        for a, b in zip(v, v[1:], strict=False)
        if b < a
    ]
    if back_ms:
        print(
            f"Ticker regression size ms: p50 {pct(back_ms, 50):.1f}, p99 {pct(back_ms, 99):.1f}, "
            f"max {max(back_ms):.1f}\n"
        )
    return lags


def binanceus(path: Path):
    trade_ids = defaultdict(list)
    update_ids = defaultdict(list)
    ex_ts = defaultdict(list)
    lags = defaultdict(list)
    types = Counter()
    trade_fields = set()
    bbo_fields = set()
    maker_flags = Counter()
    for recv_ts, m in read(path):
        stream = m.get("stream", "")
        kind = stream.split("@")[-1] if stream else "control"
        types[kind] += 1
        d = m.get("data", {})
        if kind == "trade":
            trade_fields |= set(d)
            trade_ids[d["s"]].append(d["t"])
            ex_ts[("trade", d["s"])].append(d["T"])
            lags["trade (T)"].append(recv_ts - d["T"] * 10**6)
            lags["trade (E)"].append(recv_ts - d["E"] * 10**6)
            maker_flags[d["m"]] += 1
        if kind == "bookTicker":
            bbo_fields |= set(d)
            update_ids[d["s"]].append(d["u"])

    print("## Binance.US\n")
    print(f"Message kinds: {dict(types)}\n")
    print(f"Trade fields: {sorted(trade_fields)}; bookTicker fields: {sorted(bbo_fields)}\n")
    print(f"Trade buyer-is-maker flag counts: {dict(maker_flags)}\n")
    print("| symbol | trade t +1 | t >1 | t <=0 | bookTicker u +1 | u >1 | u <=0 |")
    print("|---|---|---|---|---|---|---|")
    for s in sorted(set(trade_ids) | set(update_ids)):
        td, ud = diffs(trade_ids[s]), diffs(update_ids[s])
        cells = [td["+1"], td[">1"], td["<=0"], ud["+1"], ud[">1"], ud["<=0"]]
        print(f"| {s} | " + " | ".join(str(c) for c in cells) + " |")
    print()
    reg = sum(regressions(v) for v in ex_ts.values())
    print(f"Trade time regressions: {reg}\n")
    return lags


def main(capture_dir: Path):
    for name, fn in (("coinbase", coinbase), ("kraken", kraken), ("binanceus", binanceus)):
        path = capture_dir / f"{name}.jsonl"
        lines = sum(1 for _ in path.open())
        all_lines = path.open().readlines()
        first, last = (json.loads(x)["recv_ts"] for x in (all_lines[0], all_lines[-1]))
        minutes = (last - first) / 6e10
        print(f"# {name}: {lines} lines over {minutes:.1f} min ({lines / minutes / 60:.1f} msgs/s)")
        print(f"Connection events: {dict(events(path))}\n")
        lags = fn(path)
        print("Observed lag (recv_ts - exchange_ts), local laptop clock, ms:\n")
        print("| stream | n | p50 | p95 | p99 | min |")
        print("|---|---|---|---|---|---|")
        for stream, values in lags.items():
            print(lag_line(stream, values))
        print()


if __name__ == "__main__":
    main(Path(sys.argv[1]))
