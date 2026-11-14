from feednorm.config import load_config
from feednorm.venues import binanceus, coinbase, kraken

CFG = load_config()


def test_venue_symbol_formats():
    assert coinbase.venue_symbol("BTC-USD") == "BTC-USD"
    assert kraken.venue_symbol("DOGE-USD") == "DOGE/USD"
    assert binanceus.venue_symbol("BTC-USD") == "btcusd"


def test_coinbase_subscribes_trades_ticker_and_heartbeat_in_one_message():
    [msg] = coinbase.subscribe_messages(CFG["venues"]["coinbase"], ["BTC-USD", "ETH-USD"])
    assert msg["type"] == "subscribe"
    assert msg["product_ids"] == ["BTC-USD", "ETH-USD"]
    assert set(msg["channels"]) == {"matches", "ticker", "heartbeat"}


def test_kraken_book_only_for_book_symbols_and_ticker_on_bbo_changes():
    msgs = kraken.subscribe_messages(CFG["venues"]["kraken"], CFG["symbols"])
    by_channel = {m["params"]["channel"]: m["params"] for m in msgs}
    assert set(by_channel) == {"trade", "ticker", "book"}
    assert len(by_channel["trade"]["symbol"]) == len(CFG["symbols"])
    assert by_channel["ticker"]["event_trigger"] == "bbo"
    assert by_channel["book"]["symbol"] == ["BTC/USD", "ETH/USD", "SOL/USD"]
    assert by_channel["book"]["depth"] == 10


def test_binanceus_subscribes_trade_and_book_ticker_per_symbol():
    [msg] = binanceus.subscribe_messages(CFG["venues"]["binanceus"], ["BTC-USD"])
    assert msg["method"] == "SUBSCRIBE"
    assert msg["params"] == ["btcusd@trade", "btcusd@bookTicker"]
