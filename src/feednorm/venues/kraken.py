"""Kraken WebSocket API v2 public channels."""


def venue_symbol(symbol: str) -> str:
    base, quote = symbol.split("-")
    return f"{base}/{quote}"


def subscribe_messages(venue_cfg: dict, symbols: list[str]) -> list[dict]:
    pairs = [venue_symbol(s) for s in symbols]
    return [
        {
            "method": "subscribe",
            "params": {"channel": venue_cfg["trades_channel"], "symbol": pairs},
        },
        {
            "method": "subscribe",
            "params": {
                "channel": venue_cfg["bbo_channel"],
                "symbol": pairs,
                "event_trigger": venue_cfg["ticker_event_trigger"],
            },
        },
        {
            "method": "subscribe",
            "params": {
                "channel": venue_cfg["book_channel"],
                "symbol": [venue_symbol(s) for s in venue_cfg["book_symbols"]],
                "depth": venue_cfg["book_depth"],
            },
        },
    ]
