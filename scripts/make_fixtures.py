"""Cut small, contiguous test fixtures out of a raw capture.

Each fixture keeps capture lines in recorded order and unchanged, so stateful tests (gaps, book
rebuild, checksums) run on real unbroken streams. The one exception is the Kraken instrument
snapshot, which lists every pair on the venue; it is trimmed to the fixture's pairs.

    uv run python scripts/make_fixtures.py data/phase1/capture data/phase1/errors tests/fixtures
"""

import json
import sys
from pathlib import Path

WINDOW_NS = {"coinbase": 15 * 10**9, "kraken": 6 * 10**9, "binanceus": 60 * 10**9}
SYMBOLS = {
    "coinbase": {"BTC-USD", "ETH-USD", "SOL-USD"},
    "kraken": {"BTC/USD", "ETH/USD", "SOL/USD"},
    "binanceus": {"BTCUSD", "ETHUSD", "SOLUSD"},
}


def symbols_in(venue: str, msg: dict) -> set[str] | None:
    """Symbols a data message is about, or None for control messages (always kept)."""
    if venue == "coinbase":
        return {msg["product_id"]} if "product_id" in msg else None
    if venue == "kraken":
        data = msg.get("data")
        if msg.get("channel") in ("trade", "ticker", "book") and data:
            return {d["symbol"] for d in data}
        return None
    data = msg.get("data")
    return {data["s"]} if isinstance(data, dict) and "s" in data else None


def trim_kraken_instrument(msg: dict) -> dict:
    keep = SYMBOLS["kraken"]
    msg["data"]["pairs"] = [p for p in msg["data"]["pairs"] if p["symbol"] in keep]
    msg["data"]["assets"] = [
        a for a in msg["data"]["assets"] if a["id"] in {s.split("/")[0] for s in keep} | {"USD"}
    ]
    return msg


def cut(venue: str, capture: Path, errors: Path, out: Path) -> int:
    lines = capture.open().readlines()
    start = json.loads(lines[0])["recv_ts"]
    kept = []
    for line in lines:
        rec = json.loads(line)
        in_window = rec["recv_ts"] - start <= WINDOW_NS[venue]
        if "raw" not in rec:
            if in_window:
                kept.append(line)
            continue
        msg = json.loads(rec["raw"])
        if venue == "kraken" and msg.get("channel") == "instrument":
            rec["raw"] = json.dumps(trim_kraken_instrument(msg), separators=(",", ":"))
            kept.append(json.dumps(rec) + "\n")
            continue
        syms = symbols_in(venue, msg)
        # Binance.US trades are rare: keep every trade for the fixture symbols, not just the window.
        rare_trade = venue == "binanceus" and msg.get("stream", "").endswith("@trade")
        if (in_window or rare_trade) and (syms is None or syms & SYMBOLS[venue]):
            kept.append(line)
    kept.extend(errors.open().readlines())
    out.write_text("".join(kept))
    return len(kept)


def main(capture_dir: Path, errors_dir: Path, out_dir: Path):
    out_dir.mkdir(parents=True, exist_ok=True)
    for venue in WINDOW_NS:
        out = out_dir / f"{venue}.jsonl"
        n = cut(venue, capture_dir / f"{venue}.jsonl", errors_dir / f"{venue}.jsonl", out)
        print(f"{out}: {n} lines, {out.stat().st_size / 1024:.0f} KiB")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]))
