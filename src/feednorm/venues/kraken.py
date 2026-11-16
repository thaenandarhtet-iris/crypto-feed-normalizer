"""Kraken WebSocket API v2 public channels.

Kraken sends prices and sizes as JSON numbers, not strings, so they arrive as floats. A float
holds any decimal of up to 15 significant digits exactly enough that `repr` gives the same
number back, which is what `price_raw` records here; trailing zeros are the only thing lost.
"""

from feednorm.models import BookUpdate, Control, Trade, rfc3339_ns

VENUE = "kraken"


def venue_symbol(symbol: str) -> str:
    base, quote = symbol.split("-")
    return f"{base}/{quote}"


def subscribe_messages(venue_cfg: dict, symbols: list[str]) -> list[dict]:
    pairs = [venue_symbol(s) for s in symbols]
    return [
        # Sent first because book checksums need pair precisions; arrival order is not guaranteed,
        # so the book must still hold checksum checks until the instrument snapshot is in.
        {"method": "subscribe", "params": {"channel": venue_cfg["instrument_channel"]}},
        {
            "method": "subscribe",
            "params": {"channel": venue_cfg["trades_channel"], "symbol": pairs},
        },
        {
            "method": "subscribe",
            "params": {
                "channel": venue_cfg["bbo_channel"],
                "symbol": pairs,
                "depth": venue_cfg["book_depth"],
            },
        },
    ]


def resync_messages(venue_cfg: dict, symbol: str) -> list[dict]:
    """Unsubscribe and resubscribe one pair's book; Kraken answers with a fresh snapshot."""
    params = {
        "channel": venue_cfg["bbo_channel"],
        "symbol": [venue_symbol(symbol)],
        "depth": venue_cfg["book_depth"],
    }
    return [{"method": "unsubscribe", "params": params}, {"method": "subscribe", "params": params}]


def canonical_symbol(pair: str) -> str:
    return pair.replace("/", "-")


def _levels(levels: list[dict]) -> tuple[tuple[float, float], ...]:
    return tuple((lv["price"], lv["qty"]) for lv in levels)


def _trades(m: dict, recv_ts: int) -> list[Trade]:
    return [
        Trade(
            venue=VENUE,
            symbol=canonical_symbol(t["symbol"]),
            exchange_ts=rfc3339_ns(t["timestamp"]),
            recv_ts=recv_ts,
            trade_id=str(t["trade_id"]),
            price=float(t["price"]),
            price_raw=repr(float(t["price"])),
            size=float(t["qty"]),
            aggressor_side=t["side"],  # Kraken reports the taker's side
            venue_seq=None,
        )
        for t in m["data"]
    ]


def _book(m: dict, recv_ts: int) -> list[BookUpdate]:
    return [
        BookUpdate(
            venue=VENUE,
            symbol=canonical_symbol(b["symbol"]),
            exchange_ts=rfc3339_ns(b["timestamp"]),
            recv_ts=recv_ts,
            snapshot=m["type"] == "snapshot",
            bids=_levels(b["bids"]),
            asks=_levels(b["asks"]),
            checksum=b["checksum"],
        )
        for b in m["data"]
    ]


def _instrument(m: dict, recv_ts: int) -> Control:
    # The book checksum is computed on prices and sizes printed at these precisions. A snapshot
    # lists every pair; an update lists only the pairs that changed (or only assets), so the
    # consumer merges updates into what it has.
    precisions = {
        canonical_symbol(p["symbol"]): (p["price_precision"], p["qty_precision"])
        for p in m["data"].get("pairs", [])
    }
    return Control(
        VENUE,
        recv_ts,
        "instrument",
        None,
        {"snapshot": m["type"] == "snapshot", "precisions": precisions},
    )


def parse(m: dict, recv_ts: int) -> list[Trade | BookUpdate | Control]:
    """Pure: the same message and recv_ts always give the same records."""
    channel = m.get("channel")
    if channel == "trade" and m.get("type") == "update":
        return _trades(m, recv_ts)
    if channel == "book":
        return _book(m, recv_ts)
    if channel == "heartbeat":
        return [Control(VENUE, recv_ts, "heartbeat")]
    if channel == "status":
        return [Control(VENUE, recv_ts, "status", None, {"data": m["data"]})]
    if channel == "instrument":
        return [_instrument(m, recv_ts)]
    if m.get("method") in ("subscribe", "unsubscribe"):
        if m.get("success"):
            result = m.get("result", {})
            return [
                Control(
                    VENUE,
                    recv_ts,
                    "subscribed" if m["method"] == "subscribe" else "unsubscribed",
                    _symbol_or_none(result.get("symbol")),
                    {"channel": result.get("channel")},
                )
            ]
        return [
            Control(
                VENUE, recv_ts, "error", _symbol_or_none(m.get("symbol")), {"error": m.get("error")}
            )
        ]
    return [
        Control(
            VENUE,
            recv_ts,
            "unknown",
            None,
            {"type": f"{channel}/{m.get('type') or m.get('method')}"},
        )
    ]


def _symbol_or_none(pair: str | None) -> str | None:
    return canonical_symbol(pair) if pair else None
