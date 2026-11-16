"""Binance.US public market data streams (not Binance.com, which is geo-blocked from the US)."""

from feednorm.models import BBO, Control, Trade

VENUE = "binanceus"
# Longest first, so BTCUSDT is not read as BTC/USDT minus a T.
_QUOTES = ("USDT", "USDC", "USD")


def venue_symbol(symbol: str) -> str:
    return symbol.replace("-", "").lower()


def subscribe_messages(venue_cfg: dict, symbols: list[str]) -> list[dict]:
    streams = [
        f"{venue_symbol(s)}@{channel}"
        for s in symbols
        for channel in (venue_cfg["trades_channel"], venue_cfg["bbo_channel"])
    ]
    return [{"method": "SUBSCRIBE", "params": streams, "id": 1}]


def canonical_symbol(s: str) -> str:
    """`BTCUSD` to `BTC-USD`. Binance concatenates base and quote with no separator."""
    s = s.upper()
    for quote in _QUOTES:
        if s.endswith(quote) and len(s) > len(quote):
            return f"{s[: -len(quote)]}-{quote}"
    raise ValueError(f"no known quote currency in {s!r}")


def _trade(d: dict, recv_ts: int) -> Trade:
    return Trade(
        venue=VENUE,
        symbol=canonical_symbol(d["s"]),
        exchange_ts=d["T"] * 1_000_000,  # trade time, epoch milliseconds
        recv_ts=recv_ts,
        trade_id=str(d["t"]),
        price=float(d["p"]),
        price_raw=d["p"],
        size=float(d["q"]),
        # m is "buyer is the maker", so the seller was the aggressor.
        aggressor_side="sell" if d["m"] else "buy",
        venue_seq=None,
    )


def _book_ticker(d: dict, recv_ts: int) -> BBO:
    return BBO(
        venue=VENUE,
        symbol=canonical_symbol(d["s"]),
        exchange_ts=None,  # bookTicker carries no timestamp; u orders updates instead
        recv_ts=recv_ts,
        bid_px=float(d["b"]),
        bid_sz=float(d["B"]),
        ask_px=float(d["a"]),
        ask_sz=float(d["A"]),
        venue_seq=d["u"],
    )


def parse(m: dict, recv_ts: int) -> list[Trade | BBO | Control]:
    """Pure: the same message and recv_ts always give the same records. Messages arrive wrapped
    as {"stream": "btcusd@trade", "data": {...}} on the combined endpoint."""
    if "stream" in m:
        stream = m["stream"].partition("@")[2]
        if stream == "trade":
            return [_trade(m["data"], recv_ts)]
        if stream == "bookTicker":
            return [_book_ticker(m["data"], recv_ts)]
        return [Control(VENUE, recv_ts, "unknown", None, {"type": stream})]
    if "error" in m:
        return [Control(VENUE, recv_ts, "error", None, {"error": m["error"], "id": m.get("id")})]
    if "result" in m:
        return [Control(VENUE, recv_ts, "subscribed", None, {"id": m.get("id")})]
    return [Control(VENUE, recv_ts, "unknown", None, {"type": ",".join(sorted(m))})]
