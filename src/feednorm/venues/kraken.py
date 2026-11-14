"""Kraken WebSocket API v2 public channels."""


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
