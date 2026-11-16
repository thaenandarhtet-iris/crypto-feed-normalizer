"""Coinbase Exchange public WebSocket feed."""

from feednorm.models import BBO, Control, Trade, rfc3339_ns

VENUE = "coinbase"


def venue_symbol(symbol: str) -> str:
    return symbol


def subscribe_messages(venue_cfg: dict, symbols: list[str]) -> list[dict]:
    # The heartbeat channel carries last_trade_id per product every second, which lets the
    # trade gap check confirm continuity even when a product is quiet.
    return [
        {
            "type": "subscribe",
            "product_ids": [venue_symbol(s) for s in symbols],
            "channels": [venue_cfg["trades_channel"], venue_cfg["bbo_channel"], "heartbeat"],
        }
    ]


def _match(m: dict, recv_ts: int) -> Trade:
    # Coinbase reports the maker's side; the aggressor took the other side of the book.
    return Trade(
        venue=VENUE,
        symbol=m["product_id"],
        exchange_ts=rfc3339_ns(m["time"]),
        recv_ts=recv_ts,
        trade_id=str(m["trade_id"]),
        price=float(m["price"]),
        price_raw=m["price"],
        size=float(m["size"]),
        aggressor_side="buy" if m["side"] == "sell" else "sell",
        venue_seq=m["sequence"],
    )


def _ticker(m: dict, recv_ts: int) -> BBO:
    return BBO(
        venue=VENUE,
        symbol=m["product_id"],
        exchange_ts=rfc3339_ns(m["time"]),
        recv_ts=recv_ts,
        bid_px=float(m["best_bid"]),
        bid_sz=float(m["best_bid_size"]),
        ask_px=float(m["best_ask"]),
        ask_sz=float(m["best_ask_size"]),
        venue_seq=m["sequence"],
    )


def parse(m: dict, recv_ts: int) -> list[Trade | BBO | Control]:
    """Pure: the same message and recv_ts always give the same records."""
    kind = m.get("type")
    if kind == "match":
        return [_match(m, recv_ts)]
    if kind == "ticker":
        return [_ticker(m, recv_ts)]
    if kind == "heartbeat":
        return [
            Control(
                VENUE,
                recv_ts,
                "heartbeat",
                m["product_id"],
                {"last_trade_id": m["last_trade_id"], "exchange_ts": rfc3339_ns(m["time"])},
            )
        ]
    if kind == "last_match":
        # Sent once per product on every subscribe. It repeats a trade that may already have been
        # recorded before a reconnect, so it seeds the trade-ID check instead of becoming a row.
        return [
            Control(VENUE, recv_ts, "last_trade", m["product_id"], {"last_trade_id": m["trade_id"]})
        ]
    if kind == "subscriptions":
        return [Control(VENUE, recv_ts, "subscribed", None, {"channels": m["channels"]})]
    if kind == "error":
        return [
            Control(
                VENUE,
                recv_ts,
                "error",
                None,
                {"message": m.get("message"), "reason": m.get("reason")},
            )
        ]
    return [Control(VENUE, recv_ts, "unknown", m.get("product_id"), {"type": kind})]
