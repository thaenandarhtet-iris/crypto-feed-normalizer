"""Live data-quality checks. They only ever add anomaly rows; no check drops or edits data.

Each check is a small pure function. `VenueQuality` holds the state they need, keyed by symbol,
for one venue. Nothing here reads the clock: every time comes from the records, so a replay of
the raw log produces the same anomalies as the live run.

Phase 1 findings decide what applies where (docs/decisions.md):
- trade IDs are consecutive per symbol on all three venues, so they drive gap detection;
- no venue has a consecutive sequence number on the channels used, so there is no seq_gap
  check (the Kraken book checksum is the integrity check for book data);
- Binance.US bookTicker has no timestamp, so its ordering check uses the update ID `u`;
- Coinbase's ticker fires only on trades, so its BBO isn't checked for staleness (config).
"""

import orjson

from feednorm.models import BBO, Anomaly, Trade

SEVERITY = {
    "trade_id_gap": "warn",
    "stale_quote": "info",
    "crossed_book": "warn",
    "locked_book": "info",
    "out_of_order": "warn",
    "outlier_trade": "warn",
    "clock_skew": "warn",
    "disconnect": "warn",
    "unknown_message_type": "info",
    "queue_drop": "error",
    "book_checksum_mismatch": "error",
    "parse_error": "error",
    "venue_error": "error",
}


def anomaly(
    detected_ts: int,
    venue: str,
    symbol: str | None,
    stream: str,
    kind: str,
    detail: dict,
    start_ts: int,
    end_ts: int | None,
) -> Anomaly:
    # Sorted keys keep the detail text identical between live and replay.
    text = orjson.dumps(detail, option=orjson.OPT_SORT_KEYS).decode()
    return Anomaly(detected_ts, venue, symbol, stream, kind, SEVERITY[kind], text, start_ts, end_ts)


def trade_id_gap(last_id: int | None, trade_id: int) -> tuple[int, int] | None:
    """The missing ID range, if this trade skips any. Repeats and regressions are not gaps."""
    if last_id is not None and trade_id > last_id + 1:
        return last_id + 1, trade_id - 1
    return None


def book_state(bid_px: float, ask_px: float) -> str | None:
    if bid_px > ask_px:
        return "crossed_book"
    if bid_px == ask_px:
        return "locked_book"
    return None


def regressed(prev: int | None, current: int | None) -> bool:
    return prev is not None and current is not None and current < prev


def outlier_deviation(price: float, mid: float | None, threshold: float) -> float | None:
    """Relative distance from the venue's own mid, if it exceeds the threshold."""
    if not mid:
        return None
    dev = abs(price - mid) / mid
    return dev if dev > threshold else None


def clock_skewed(recv_ts: int, exchange_ts: int | None, limit_ns: int) -> bool:
    """True when a message seems to arrive before it was sent by more than the limit (negative)."""
    return exchange_ts is not None and recv_ts - exchange_ts < limit_ns


def stale_gap(prev_recv_ts: int | None, recv_ts: int, threshold_ns: int) -> bool:
    return prev_recv_ts is not None and recv_ts - prev_recv_ts > threshold_ns


class VenueQuality:
    """Per-symbol state for one venue. `reset()` runs on every disconnect, so the missed stretch
    is reported once as a disconnect, not again as gaps, regressions or stale quotes."""

    def __init__(self, venue: str, qcfg: dict):
        self.venue = venue
        self.outlier_pct = qcfg["outlier_pct"]
        self.skew_ns = int(qcfg["clock_skew_ms"] * 1_000_000)
        stale = qcfg["stale_quote_s"].get(venue)
        self.check_stale = stale is not None
        stale = stale or {"default": 0.0}
        self.stale_default_ns = int(stale["default"] * 1e9)
        self.stale_ns = {k: int(v * 1e9) for k, v in stale.items() if k != "default"}
        self.reset()

    def reset(self) -> None:
        self.last_trade_id: dict[str, int] = {}
        self.last_ts: dict[tuple[str, str], int] = {}  # (stream, symbol) -> exchange_ts
        self.last_seq: dict[str, int] = {}
        self.last_bbo_recv: dict[str, int] = {}
        self.mid: dict[str, float] = {}
        # symbol -> (state, start_ts, updates) for an open crossed or locked stretch
        self.book_episode: dict[str, tuple[str, int, int]] = {}

    def close(self, recv_ts: int, last_msg_ts: int | None) -> list[Anomaly]:
        """End of a connection: report stretches still open, with no end time, then reset.
        Staleness is measured up to the venue's last message, not the disconnect, so a feed
        that went silent is reported once as a disconnect rather than as every symbol stale."""
        out = [
            self._episode(recv_ts, sym, state, start, n, None)
            for sym, (state, start, n) in self.book_episode.items()
        ]
        if self.check_stale and last_msg_ts is not None:
            for sym, last in self.last_bbo_recv.items():
                if stale_gap(last, last_msg_ts, self._stale_ns(sym)):
                    out.append(self._stale(recv_ts, sym, last, None))
        self.reset()
        return out

    def _stale_ns(self, symbol: str) -> int:
        return self.stale_ns.get(symbol, self.stale_default_ns)

    def _stale(self, detected: int, sym: str, start: int, end: int | None) -> Anomaly:
        detail = {"threshold_s": self._stale_ns(sym) / 1e9}
        if end is not None:
            detail["gap_s"] = (end - start) / 1e9
        return anomaly(detected, self.venue, sym, "bbo", "stale_quote", detail, start, end)

    def _episode(self, detected, sym, state, start, updates, end) -> Anomaly:
        detail = {"updates": updates}
        return anomaly(detected, self.venue, sym, "bbo", state, detail, start, end)

    def _common(self, stream: str, rec: Trade | BBO) -> list[Anomaly]:
        out = []
        key = (stream, rec.symbol)
        if regressed(self.last_ts.get(key), rec.exchange_ts):
            detail = {"field": "exchange_ts", "prev": self.last_ts[key], "current": rec.exchange_ts}
            out.append(
                anomaly(
                    rec.recv_ts,
                    self.venue,
                    rec.symbol,
                    stream,
                    "out_of_order",
                    detail,
                    rec.recv_ts,
                    None,
                )
            )
        if rec.exchange_ts is not None:
            # Keep the high-water mark so one late message is one anomaly, not two.
            self.last_ts[key] = max(rec.exchange_ts, self.last_ts.get(key, rec.exchange_ts))
        if clock_skewed(rec.recv_ts, rec.exchange_ts, self.skew_ns):
            detail = {"lag_ms": (rec.recv_ts - rec.exchange_ts) / 1e6}
            out.append(
                anomaly(
                    rec.recv_ts,
                    self.venue,
                    rec.symbol,
                    stream,
                    "clock_skew",
                    detail,
                    rec.exchange_ts,
                    rec.recv_ts,
                )
            )
        return out

    def on_trade(self, t: Trade) -> list[Anomaly]:
        out = self._common("trade", t)
        out += self._trade_id(t.recv_ts, t.symbol, int(t.trade_id), "trade")
        dev = outlier_deviation(t.price, self.mid.get(t.symbol), self.outlier_pct)
        if dev is not None:
            detail = {
                "price": t.price,
                "mid": self.mid[t.symbol],
                "deviation": round(dev, 6),
                "trade_id": t.trade_id,
            }
            out.append(
                anomaly(
                    t.recv_ts,
                    self.venue,
                    t.symbol,
                    "trade",
                    "outlier_trade",
                    detail,
                    t.exchange_ts,
                    None,
                )
            )
        return out

    def on_last_trade_id(self, recv_ts: int, symbol: str, trade_id: int, source: str) -> list:
        """Coinbase heartbeat or last_match: the latest trade ID the venue says exists. A
        heartbeat ahead of the last trade seen means trades were missed on a quiet product."""
        return self._trade_id(recv_ts, symbol, trade_id, source)

    def _trade_id(self, recv_ts: int, symbol: str, trade_id: int, source: str) -> list[Anomaly]:
        last = self.last_trade_id.get(symbol)
        if source != "trade":
            # A heartbeat repeats the last trade's ID; only an ID past it is evidence of a gap.
            gap = (last + 1, trade_id) if last is not None and trade_id > last else None
        else:
            gap = trade_id_gap(last, trade_id)
        if last is None or trade_id > last:
            self.last_trade_id[symbol] = trade_id
        if gap is None:
            return []
        lo, hi = gap
        detail = {"missing_from": lo, "missing_to": hi, "missing": hi - lo + 1, "seen_in": source}
        return [
            anomaly(recv_ts, self.venue, symbol, "trade", "trade_id_gap", detail, recv_ts, None)
        ]

    def on_bbo(self, b: BBO) -> list[Anomaly]:
        out = self._common("bbo", b)
        if regressed(self.last_seq.get(b.symbol), b.venue_seq):
            detail = {"field": "venue_seq", "prev": self.last_seq[b.symbol], "current": b.venue_seq}
            out.append(
                anomaly(
                    b.recv_ts, self.venue, b.symbol, "bbo", "out_of_order", detail, b.recv_ts, None
                )
            )
        if b.venue_seq is not None:
            self.last_seq[b.symbol] = max(b.venue_seq, self.last_seq.get(b.symbol, b.venue_seq))
        if self.check_stale:
            prev = self.last_bbo_recv.get(b.symbol)
            if stale_gap(prev, b.recv_ts, self._stale_ns(b.symbol)):
                out.append(self._stale(b.recv_ts, b.symbol, prev, b.recv_ts))
        self.last_bbo_recv[b.symbol] = b.recv_ts

        state = book_state(b.bid_px, b.ask_px)
        open_ep = self.book_episode.get(b.symbol)
        if open_ep and open_ep[0] != state:
            out.append(
                self._episode(b.recv_ts, b.symbol, open_ep[0], open_ep[1], open_ep[2], b.recv_ts)
            )
            del self.book_episode[b.symbol]
            open_ep = None
        if state:
            start, n = (open_ep[1], open_ep[2]) if open_ep else (b.recv_ts, 0)
            self.book_episode[b.symbol] = (state, start, n + 1)
        else:
            # Only uncrossed, unlocked quotes define the mid for the outlier check.
            self.mid[b.symbol] = (b.bid_px + b.ask_px) / 2
        return out
