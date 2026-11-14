import re
import tomllib
from pathlib import Path

CONFIG = Path(__file__).parent.parent / "config" / "feeds.toml"


def load() -> dict:
    with CONFIG.open("rb") as f:
        return tomllib.load(f)


def test_symbols_are_canonical_base_quote():
    for symbol in load()["symbols"]:
        assert re.fullmatch(r"[A-Z0-9]+-[A-Z]+", symbol), symbol


def test_every_venue_has_endpoint_and_both_channels():
    venues = load()["venues"]
    assert set(venues) == {"coinbase", "kraken", "binanceus"}
    for name, venue in venues.items():
        assert venue["url"].startswith("wss://"), name
        assert venue["trades_channel"] and venue["bbo_channel"], name


def test_book_and_stale_symbols_are_subscribed_symbols():
    config = load()
    symbols = set(config["symbols"])
    assert set(config["venues"]["kraken"]["book_symbols"]) <= symbols
    stale = {k for k in config["quality"]["stale_quote_s"] if k != "default"}
    assert stale <= symbols
