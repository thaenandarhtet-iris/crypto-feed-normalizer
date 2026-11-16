"""Each venue's parse() against real captured messages from tests/fixtures."""

import re
from decimal import Decimal

import pytest
from captured import first, recorded

from feednorm.config import load_config
from feednorm.models import BBO, BookUpdate, Control, Trade
from feednorm.venues import VENUES, binanceus, coinbase, kraken


@pytest.mark.parametrize("venue", list(VENUES))
def test_every_fixture_message_parses_to_known_records(venue):
    symbols = set(load_config()["symbols"])
    records = [r for ts, _, m in recorded(venue) for r in VENUES[venue].parse(m, ts)]
    assert records
    assert not [r for r in records if isinstance(r, Control) and r.kind == "unknown"]
    for r in records:
        assert r.venue == venue
        if not isinstance(r, Control):
            assert r.symbol in symbols


@pytest.mark.parametrize("venue", list(VENUES))
def test_parse_is_deterministic(venue):
    msgs = recorded(venue)
    once = [VENUES[venue].parse(m, ts) for ts, _, m in msgs]
    twice = [VENUES[venue].parse(m, ts) for ts, _, m in msgs]
    assert once == twice


@pytest.mark.parametrize("venue", list(VENUES))
def test_unknown_message_types_are_reported_not_dropped(venue):
    (rec,) = VENUES[venue].parse({"type": "brand_new", "channel": "brand_new"}, 1)
    assert rec.kind == "unknown"
    assert rec.detail["type"]


def test_float_parse_equals_decimal_then_float_on_every_price_and_size():
    # Why parse() skips Decimal: float() of a decimal string is already correctly rounded.
    texts = []
    for _, raw, _ in recorded("coinbase") + recorded("binanceus"):
        texts += re.findall(r'"(?:price|size|best_\w+|p|q|b|B|a|A)":"([0-9.]+)"', raw)
    assert len(texts) > 1000
    assert all(float(t) == float(Decimal(t)) for t in texts)


# Coinbase


def test_coinbase_maker_sell_is_a_buy_aggressor():
    ts, m = first("coinbase", lambda m: m["type"] == "match" and m["side"] == "sell")
    (t,) = coinbase.parse(m, ts)
    assert isinstance(t, Trade)
    assert t.aggressor_side == "buy"
    ts, m = first("coinbase", lambda m: m["type"] == "match" and m["side"] == "buy")
    assert coinbase.parse(m, ts)[0].aggressor_side == "sell"


def test_coinbase_match_fields():
    ts, m = first("coinbase", lambda m: m.get("trade_id") == 1122690070 and m["type"] == "match")
    assert coinbase.parse(m, ts) == [
        Trade(
            "coinbase",
            "BTC-USD",
            1_794_645_397_789_132_000,
            ts,
            "1122690070",
            67007.65,
            "67007.65",
            0.00031459,
            "buy",
            139353588603,
        )
    ]


def test_coinbase_ticker_is_bbo_at_trade_time():
    ts, m = first("coinbase", lambda m: m["type"] == "ticker")
    (b,) = coinbase.parse(m, ts)
    assert isinstance(b, BBO)
    assert (b.bid_px, b.ask_px) == (float(m["best_bid"]), float(m["best_ask"]))
    assert b.venue_seq == m["sequence"]


def test_coinbase_heartbeat_and_last_match_carry_trade_ids_not_rows():
    ts, m = first("coinbase", lambda m: m["type"] == "heartbeat")
    (hb,) = coinbase.parse(m, ts)
    assert (hb.kind, hb.symbol, hb.detail["last_trade_id"]) == (
        "heartbeat",
        m["product_id"],
        m["last_trade_id"],
    )
    ts, m = first("coinbase", lambda m: m["type"] == "last_match")
    (lm,) = coinbase.parse(m, ts)
    assert (lm.kind, lm.detail["last_trade_id"]) == ("last_trade", m["trade_id"])


def test_coinbase_error_keeps_the_reason():
    ts, m = first("coinbase", lambda m: m["type"] == "error")
    (e,) = coinbase.parse(m, ts)
    assert e.kind == "error"
    assert "NOPE-USD" in e.detail["reason"]


# Kraken


def test_kraken_book_snapshot_has_ten_levels_a_side():
    ts, m = first("kraken", lambda m: m.get("channel") == "book" and m["type"] == "snapshot")
    (b,) = kraken.parse(m, ts)
    assert isinstance(b, BookUpdate)
    assert b.snapshot and len(b.bids) == len(b.asks) == 10
    assert b.checksum == m["data"][0]["checksum"]
    assert b.bids[0] == (m["data"][0]["bids"][0]["price"], m["data"][0]["bids"][0]["qty"])


def test_kraken_book_update_keeps_deletes():
    upd = [
        kraken.parse(m, ts)[0]
        for ts, _, m in recorded("kraken")
        if m.get("channel") == "book" and m["type"] == "update"
    ]
    assert all(not u.snapshot for u in upd)
    assert any(size == 0 for u in upd for _, size in u.bids + u.asks)


def test_kraken_trade_side_is_the_taker():
    ts, m = first("kraken", lambda m: m.get("channel") == "trade")
    trades = kraken.parse(m, ts)
    assert [t.aggressor_side for t in trades] == [d["side"] for d in m["data"]]
    assert trades[0].symbol == "ETH-USD"
    assert trades[0].venue_seq is None


def test_kraken_price_raw_is_the_same_number_as_the_json_text():
    pairs = []
    for ts, raw, m in recorded("kraken"):
        if m.get("channel") == "trade":
            texts = re.findall(r'"price":([0-9.eE+-]+)', raw)
            pairs += zip(texts, [t.price_raw for t in kraken.parse(m, ts)], strict=True)
    assert pairs
    assert all(Decimal(text) == Decimal(raw) for text, raw in pairs)


def test_kraken_instrument_gives_checksum_precisions():
    ts, m = first("kraken", lambda m: m.get("channel") == "instrument")
    (c,) = kraken.parse(m, ts)
    assert c.kind == "instrument" and c.detail["snapshot"]
    assert c.detail["precisions"]["BTC-USD"] == (1, 8)


def test_kraken_instrument_update_without_pairs():
    (c,) = kraken.parse({"channel": "instrument", "type": "update", "data": {"assets": []}}, 1)
    assert c.detail == {"snapshot": False, "precisions": {}}


def test_kraken_subscribe_acks_and_failures():
    ts, m = first("kraken", lambda m: m.get("method") == "subscribe" and m["success"])
    assert kraken.parse(m, ts)[0].kind == "subscribed"
    ts, m = first("kraken", lambda m: m.get("method") == "subscribe" and not m["success"])
    (e,) = kraken.parse(m, ts)
    assert (e.kind, e.symbol) == ("error", "NOPE-USD")


# Binance.US


def test_binanceus_buyer_maker_is_a_sell_aggressor():
    for flag, side in ((True, "sell"), (False, "buy")):
        ts, m = first(
            "binanceus",
            lambda m, f=flag: m.get("stream", "").endswith("@trade") and m["data"]["m"] is f,
        )
        assert binanceus.parse(m, ts)[0].aggressor_side == side


def test_binanceus_trade_fields():
    ts, m = first("binanceus", lambda m: m.get("stream", "").endswith("@trade"))
    (t,) = binanceus.parse(m, ts)
    d = m["data"]
    assert t.exchange_ts == d["T"] * 1_000_000
    assert (t.trade_id, t.price_raw, t.price) == (str(d["t"]), d["p"], float(d["p"]))


def test_binanceus_book_ticker_has_no_timestamp_but_keeps_u():
    ts, m = first("binanceus", lambda m: m.get("stream", "").endswith("@bookTicker"))
    (b,) = binanceus.parse(m, ts)
    assert b.exchange_ts is None
    assert b.venue_seq == m["data"]["u"]
    assert b.symbol == "BTC-USD"


def test_binanceus_ack_and_error():
    ts, m = first("binanceus", lambda m: "result" in m)
    assert binanceus.parse(m, ts)[0].kind == "subscribed"
    ts, m = first("binanceus", lambda m: "error" in m)
    (e,) = binanceus.parse(m, ts)
    assert (e.kind, e.detail["error"]["code"]) == ("error", 2)


def test_binanceus_symbols():
    assert binanceus.canonical_symbol("BTCUSDT") == "BTC-USDT"
    assert binanceus.canonical_symbol("dogeusd") == "DOGE-USD"
    with pytest.raises(ValueError):
        binanceus.canonical_symbol("BTCEUR")


def test_kraken_resync_is_unsubscribe_then_subscribe_for_one_pair():
    cfg = {"bbo_channel": "book", "book_depth": 10}
    unsub, sub = kraken.resync_messages(cfg, "ETH-USD")
    assert (unsub["method"], sub["method"]) == ("unsubscribe", "subscribe")
    assert (
        unsub["params"] == sub["params"] == {"channel": "book", "symbol": ["ETH/USD"], "depth": 10}
    )
    ack = {
        "method": "unsubscribe",
        "success": True,
        "result": {"channel": "book", "symbol": "ETH/USD", "depth": 10},
    }
    assert kraken.parse(ack, 1)[0].kind == "unsubscribed"
