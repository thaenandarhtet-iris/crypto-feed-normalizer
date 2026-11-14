"""Coinbase Exchange public WebSocket feed."""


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
