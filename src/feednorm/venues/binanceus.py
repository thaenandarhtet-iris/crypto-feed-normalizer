"""Binance.US public market data streams (not Binance.com, which is geo-blocked from the US)."""


def venue_symbol(symbol: str) -> str:
    return symbol.replace("-", "").lower()


def subscribe_messages(venue_cfg: dict, symbols: list[str]) -> list[dict]:
    streams = [
        f"{venue_symbol(s)}@{channel}"
        for s in symbols
        for channel in (venue_cfg["trades_channel"], venue_cfg["bbo_channel"])
    ]
    return [{"method": "SUBSCRIBE", "params": streams, "id": 1}]
