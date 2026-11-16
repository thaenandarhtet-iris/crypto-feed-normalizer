import re

from feednorm.config import load_config
from feednorm.venues import VENUES


def test_symbols_are_canonical_base_quote():
    for symbol in load_config()["symbols"]:
        assert re.fullmatch(r"[A-Z0-9]+-[A-Z]+", symbol), symbol


def test_every_configured_venue_has_a_module_endpoint_and_both_channels():
    venues = load_config()["venues"]
    assert set(venues) == set(VENUES)
    for name, venue in venues.items():
        assert venue["url"].startswith("wss://"), name
        assert venue["trades_channel"] and venue["bbo_channel"], name


def test_stale_thresholds_are_for_subscribed_symbols():
    config = load_config()
    symbols = set(config["symbols"])
    for venue, table in config["quality"]["stale_quote_s"].items():
        assert venue in config["venues"]
        assert "default" in table
        assert {k for k in table if k != "default"} <= symbols
