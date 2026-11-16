"""Fault-injection recall: inject known faults into real raw data and count how many the quality
checks catch, and what else they flag.

Usage: uv run python bench/bench_fault_injection.py RAW_ROOT [--minutes 30] [--k 30] [--seed 7]

The stream is MINUTES of recorded messages from the first process start in RAW_ROOT. A clean
replay gives the baseline (real anomalies in the data). Then, for each fault type, K faults are
injected at seeded random points and the stream is replayed again. An injection counts as
caught only if the expected anomaly fires for that exact message (same venue and symbol, and the
right trade ID, timestamp or time window). A false positive is any anomaly in an injected run
that is in neither the baseline nor matched to an injection.

Kraken book corruption is capped at one per pair: a replay can't ask Kraken for a fresh
snapshot, so a pair's book stays invalid after its first mismatch (live, it resubscribes).
"""

import argparse
import random
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import orjson
from bench_throughput import load
from common import save

from feednorm.config import load_config
from feednorm.pipeline import Pipeline
from feednorm.venues import VENUES, binanceus, kraken

SEC = 1_000_000_000


def run(cfg: dict, items: list[tuple]) -> list:
    out = []
    p = Pipeline(cfg, lambda t, r: out.append(r) if t == "anomalies" else None)
    for venue, kind, ts, payload in items:
        if kind == "msg":
            p.message(venue, ts, payload)
        else:
            p.event(venue, ts, payload[0], **payload[1])
    return out


def key(a) -> tuple:
    return (a.detected_ts, a.venue, a.symbol, a.type, a.detail, a.start_ts, a.end_ts)


class Stream:
    """Decoded view of the items, for choosing injection points."""

    def __init__(self, items: list[tuple]):
        self.items = items
        self.msgs = {}
        for i, (venue, kind, ts, raw) in enumerate(items):
            if kind == "msg":
                self.msgs[i] = (venue, ts, orjson.loads(raw))

    def exchange_ts(self, i: int) -> int:
        venue, ts, m = self.msgs[i]
        return VENUES[venue].parse(m, ts)[0].exchange_ts

    def trades(self):
        """(index, venue, symbol, trade_ids) for single-trade messages."""
        for i, (venue, _, m) in self.msgs.items():
            if venue == "coinbase" and m.get("type") == "match":
                yield i, venue, m["product_id"], [m["trade_id"]]
            elif venue == "kraken" and m.get("channel") == "trade" and len(m["data"]) == 1:
                d = m["data"][0]
                yield i, venue, kraken.canonical_symbol(d["symbol"]), [d["trade_id"]]
            elif venue == "binanceus" and m.get("stream", "").endswith("@trade"):
                d = m["data"]
                yield i, venue, binanceus.canonical_symbol(d["s"]), [d["t"]]


def spaced(rng, candidates: list[tuple], k: int, gap_ns: int, items) -> list[tuple]:
    """k random candidates, no two on the same venue and symbol within gap_ns of each other."""
    rng.shuffle(candidates)
    chosen, last = [], {}
    for c in candidates:
        i, venue, symbol = c[0], c[1], c[2]
        ts = items[i][2]
        if any(abs(ts - t) < gap_ns for t in last.get((venue, symbol), [])):
            continue
        chosen.append(c)
        last.setdefault((venue, symbol), []).append(ts)
        if len(chosen) == k:
            break
    return chosen


def replace(items, i, msg) -> None:
    venue, kind, ts, _ = items[i]
    items[i] = (venue, kind, ts, orjson.dumps(msg).decode())


def later_trade(s: Stream, i: int, venue: str, symbol: str) -> bool:
    return any(j > i and v == venue and sym == symbol for j, v, sym, _ in s.trades())


def inject(fault: str, s: Stream, rng, k: int):
    """Returns (modified items, injections); an injection is a dict the matcher checks."""
    items = list(s.items)
    out = []
    if fault == "dropped_trade":
        cands = list(s.trades())
        # Skip each symbol's first trade: with no earlier ID there is nothing to be a gap after.
        firsts = {(v, sym): i for i, v, sym, _ in reversed(cands)}
        cands = [c for c in cands if firsts[(c[1], c[2])] != c[0]]
        for i, venue, symbol, ids in spaced(rng, cands, k, 5 * SEC, items):
            out.append({"i": i, "venue": venue, "symbol": symbol, "ids": ids})
        for inj in sorted(out, key=lambda x: -x["i"]):
            del items[inj["i"]]
        out = [o for o in out if later_trade(s, o["i"], o["venue"], o["symbol"])]
    elif fault == "crossed_quote":
        cands = []
        for i, (v, _, m) in s.msgs.items():
            if v == "coinbase" and m.get("type") == "ticker":
                cands.append((i, v, m["product_id"]))
            elif v == "binanceus" and m.get("stream", "").endswith("@bookTicker"):
                cands.append((i, v, binanceus.canonical_symbol(m["data"]["s"])))
        for i, venue, symbol in spaced(rng, cands, k, 5 * SEC, items):
            m = orjson.loads(items[i][3])
            if venue == "coinbase":
                m["best_bid"] = repr(float(m["best_ask"]) * 1.001)
            else:
                m["data"]["b"] = repr(float(m["data"]["a"]) * 1.001)
            replace(items, i, m)
            out.append({"i": i, "venue": venue, "symbol": symbol, "ts": items[i][2]})
    elif fault in ("timestamp_regression", "outlier_print", "near_miss_print"):
        cands = list(s.trades())
        # Each trade's previous trade on the same venue and symbol, by exchange time.
        prev_ts, last = {}, {}
        for i, v, sym, _ in cands:
            if (v, sym) in last:
                prev_ts[i] = last[(v, sym)]
            last[(v, sym)] = s.exchange_ts(i)
        cands = [c for c in cands if c[0] in prev_ts]
        for i, venue, symbol, ids in spaced(rng, cands, k, 5 * SEC, items):
            m = orjson.loads(items[i][3])
            if fault == "timestamp_regression":
                # 1 s before the previous trade: always a real regression, however quiet the
                # pair is. A fixed shift back isn't one when trades are further apart than it.
                new_ts = prev_ts[i] - SEC
                if venue == "coinbase":
                    m["time"] = _iso(new_ts)
                elif venue == "kraken":
                    m["data"][0]["timestamp"] = _iso(new_ts)
                else:
                    m["data"]["T"] = new_ts // 1_000_000
            else:
                # 5% is a real outlier; 0.5% is half the 1% threshold and must not fire.
                f = 1.05 if fault == "outlier_print" else 1.005
                if venue == "coinbase":
                    m["price"] = f"{float(m['price']) * f:.10g}"
                elif venue == "kraken":
                    m["data"][0]["price"] = float(f"{m['data'][0]['price'] * f:.10g}")
                else:
                    m["data"]["p"] = f"{float(m['data']['p']) * f:.10g}"
            replace(items, i, m)
            out.append({"i": i, "venue": venue, "symbol": symbol, "ts": items[i][2], "ids": ids})
    elif fault == "stale_quote":
        window = 400 * SEC
        quotes = {}
        for i, (v, ts, m) in s.msgs.items():
            if v == "binanceus" and m.get("stream", "").endswith("@bookTicker"):
                quotes.setdefault(binanceus.canonical_symbol(m["data"]["s"]), []).append((i, ts))
        drop = set()
        symbols = list(quotes)
        rng.shuffle(symbols)
        for symbol in symbols:
            q = quotes[symbol]
            # A window with quotes before and after it, so the gap starts and ends in the data.
            starts = [ts for _, ts in q if q[0][1] < ts < q[-1][1] - window - 60 * SEC]
            if not starts:
                continue
            t0 = rng.choice(starts)
            removed = [i for i, ts in q if t0 <= ts < t0 + window]
            drop.update(removed)
            out.append(
                {
                    "venue": "binanceus",
                    "symbol": symbol,
                    "from": t0,
                    "to": t0 + window,
                    "removed": len(removed),
                }
            )
            if len(out) == k:
                break
        items = [it for j, it in enumerate(items) if j not in drop]
    elif fault == "corrupted_book_level":
        seen = set()
        cands = []
        for i, (v, _, m) in s.msgs.items():
            if v == "kraken" and m.get("channel") == "book" and m["type"] == "update":
                d = m["data"][0]
                if len(m["data"]) == 1 and (d["bids"] or d["asks"]):
                    cands.append((i, v, kraken.canonical_symbol(d["symbol"])))
        rng.shuffle(cands)
        for i, venue, symbol in cands:
            if symbol in seen:
                continue
            seen.add(symbol)
            m = orjson.loads(items[i][3])
            d = m["data"][0]
            side = "bids" if d["bids"] else "asks"
            level = d[side][0]
            level["qty"] = round(level["qty"] + (0.5 if level["qty"] == 0 else level["qty"]), 8)
            replace(items, i, m)
            out.append({"i": i, "venue": venue, "symbol": symbol, "ts": items[i][2]})
            if len(out) == k:
                break
    return items, out


def _iso(ns: int) -> str:
    dt = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=ns // 1000)
    return f"{dt:%Y-%m-%dT%H:%M:%S.%f}Z"


# Controls: perturbations below a check's threshold. Nothing should fire, so every new anomaly
# in these runs is a false positive.
CONTROLS = {"near_miss_print"}

EXPECTED = {
    "dropped_trade": "trade_id_gap",
    "crossed_quote": "crossed_book",
    "timestamp_regression": "out_of_order",
    "outlier_print": "outlier_trade",
    "stale_quote": "stale_quote",
    "corrupted_book_level": "book_checksum_mismatch",
    "near_miss_print": None,
}


def matches(fault: str, inj: dict, a) -> bool:
    if fault in CONTROLS:
        return False
    if a.type != EXPECTED[fault] or a.venue != inj["venue"] or a.symbol != inj["symbol"]:
        return False
    d = orjson.loads(a.detail)
    if fault == "dropped_trade":
        return any(d["missing_from"] <= int(t) <= d["missing_to"] for t in inj["ids"])
    if fault == "crossed_quote":
        return a.start_ts == inj["ts"]
    if fault == "timestamp_regression":
        return a.detected_ts == inj["ts"] and d["field"] == "exchange_ts"
    if fault == "outlier_print":
        return d["trade_id"] in {str(t) for t in inj["ids"]}
    if fault == "stale_quote":
        return a.start_ts <= inj["from"] and (a.end_ts or 0) >= inj["to"]
    return a.detected_ts == inj["ts"]


def main(raw_root, minutes: float, k: int, seed: int) -> None:
    cfg = load_config()
    items, _ = load(raw_root, minutes)
    stream = Stream(items)
    baseline = run(cfg, items)
    base_keys = Counter(key(a) for a in baseline)
    results = {}
    for fault in EXPECTED:
        rng = random.Random(f"{seed}-{fault}")
        injected_items, injections = inject(fault, stream, rng, k)
        anomalies = run(cfg, injected_items)
        remaining = base_keys.copy()
        new = []
        for a in anomalies:
            if remaining[key(a)] > 0:
                remaining[key(a)] -= 1
            else:
                new.append(a)
        caught = 0
        used = set()
        for inj in injections:
            hit = next(
                (n for n, a in enumerate(new) if n not in used and matches(fault, inj, a)), None
            )
            if hit is not None:
                used.add(hit)
                caught += 1
        false_pos = [a for n, a in enumerate(new) if n not in used]
        by_venue = Counter(inj["venue"] for inj in injections)
        control = fault in CONTROLS
        results[fault] = {
            "control": control,
            "expected_anomaly": EXPECTED[fault],
            "injected": len(injections),
            "injected_by_venue": dict(by_venue),
            "caught": None if control else caught,
            "recall": round(caught / len(injections), 4) if injections and not control else None,
            "false_positives": len(false_pos),
            "false_positive_types": dict(Counter(a.type for a in false_pos)),
            "baseline_anomalies_missing": sum(remaining.values()),
        }
        r = results[fault]
        print(
            f"{fault:22} injected {r['injected']:3} caught {r['caught']!s:>4} "
            f"recall {r['recall']}  false positives {r['false_positives']} "
            f"{r['false_positive_types'] or ''}"
        )
    faults = [r for r in results.values() if not r["control"]]
    injected = sum(r["injected"] for r in faults)
    caught = sum(r["caught"] for r in faults)
    fps = sum(r["false_positives"] for r in results.values())
    summary = {
        "raw_root": str(raw_root),
        "minutes": minutes,
        "messages": len(stream.msgs),
        "seed": seed,
        "k_per_type": k,
        "fault_types": len(EXPECTED) - len(CONTROLS),
        "control_perturbations": sum(results[c]["injected"] for c in CONTROLS),
        "injected": injected,
        "caught": caught,
        "recall": round(caught / injected, 4),
        "false_positives": fps,
        "baseline_anomalies": dict(Counter(a.type for a in baseline)),
        "faults": results,
    }
    path = save("fault_injection", summary)
    print(
        f"total: caught {caught} of {injected} ({summary['recall']:.1%}), "
        f"{fps} false positives; baseline {summary['baseline_anomalies']} -> {path}"
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("raw_root", type=Path)
    ap.add_argument("--minutes", type=float, default=30)
    ap.add_argument("--k", type=int, default=30)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    main(a.raw_root, a.minutes, a.k, a.seed)
