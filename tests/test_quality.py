"""Quality checks: inject one fault into a real captured stream and check exactly that anomaly
fires with the right detail; the untouched streams must produce no anomalies."""

import json
from collections import Counter

import orjson
import pytest
from captured import FIXTURES

from feednorm.config import load_config
from feednorm.pipeline import Pipeline
from feednorm.quality import book_state, outlier_deviation, stale_gap, trade_id_gap

SEC = 1_000_000_000


def stream(venue: str) -> list[dict]:
    """Recorded items in order: {"recv_ts", "msg"} for messages, {"recv_ts", "event"} for events."""
    out = []
    for line in (FIXTURES / f"{venue}.jsonl").open("rb"):
        rec = orjson.loads(line)
        if "raw" in rec:
            out.append({"recv_ts": rec["recv_ts"], "msg": orjson.loads(rec["raw"])})
        else:
            out.append(rec)
    return out


def run(venue: str, items: list[dict], on_resync=None):
    rows: dict[str, list] = {}
    p = Pipeline(load_config(), lambda t, r: rows.setdefault(t, []).append(r), on_resync)
    for it in items:
        if "msg" in it:
            raw = it["msg"] if isinstance(it["msg"], str) else json.dumps(it["msg"])
            p.message(venue, it["recv_ts"], raw)
        else:
            fields = {k: v for k, v in it.items() if k not in ("recv_ts", "event")}
            p.event(venue, it["recv_ts"], it["event"], **fields)
    return [a for a in rows.get("anomalies", []) if a.type != "venue_error"], rows


def only(anomalies, kind):
    assert Counter(a.type for a in anomalies) == {kind: 1}, [a.type for a in anomalies]
    return anomalies[0], json.loads(anomalies[0].detail)


@pytest.mark.parametrize("venue", ["coinbase", "kraken", "binanceus"])
def test_clean_streams_produce_no_anomalies(venue):
    anomalies, rows = run(venue, stream(venue))
    assert anomalies == []
    assert rows["trades"] and rows["bbo"]


def matches(items, symbol):
    return [
        i
        for i, it in enumerate(items)
        if it.get("msg", {}).get("type") == "match" and it["msg"]["product_id"] == symbol
    ]


def test_missing_trade_id_is_a_gap_with_the_range():
    items = stream("coinbase")
    victim = matches(items, "BTC-USD")[5]
    missing = items[victim]["msg"]["trade_id"]
    del items[victim]
    a, detail = only(run("coinbase", items)[0], "trade_id_gap")
    assert (detail["missing_from"], detail["missing_to"], detail["missing"]) == (
        missing,
        missing,
        1,
    )
    assert (a.symbol, detail["seen_in"]) == ("BTC-USD", "trade")


def test_heartbeat_reveals_a_missed_last_trade():
    items = stream("coinbase")
    for i, it in enumerate(items):
        m = it.get("msg", {})
        if m.get("type") != "heartbeat":
            continue
        prior = [
            j
            for j in matches(items[:i], m["product_id"])
            if items[j]["msg"]["trade_id"] == m["last_trade_id"]
        ]
        if prior and len(matches(items[:i], m["product_id"])) > 1:
            del items[prior[0]]
            break
    a, detail = only(run("coinbase", items)[0], "trade_id_gap")
    assert detail["seen_in"] == "heartbeat"
    assert detail["missing"] == 1


def test_crossed_quote_is_one_episode_with_an_end():
    items = stream("binanceus")
    i = next(
        i for i, it in enumerate(items) if it.get("msg", {}).get("stream") == "btcusd@bookTicker"
    )
    d = items[i]["msg"]["data"]
    d["b"] = str(float(d["a"]) + 1)
    a, detail = only(run("binanceus", items)[0], "crossed_book")
    assert detail["updates"] == 1
    assert a.start_ts == items[i]["recv_ts"] and a.end_ts > a.start_ts


def test_locked_quote():
    items = stream("binanceus")
    i = next(
        i for i, it in enumerate(items) if it.get("msg", {}).get("stream") == "ethusd@bookTicker"
    )
    items[i]["msg"]["data"]["b"] = items[i]["msg"]["data"]["a"]
    only(run("binanceus", items)[0], "locked_book")


def test_timestamp_regression_is_out_of_order():
    items = stream("coinbase")
    first, second = matches(items, "BTC-USD")[3:5]
    items[second]["msg"]["time"] = "2026-11-14T08:00:00.000000Z"
    a, detail = only(run("coinbase", items)[0], "out_of_order")
    assert detail["field"] == "exchange_ts" and a.stream == "trade"


def test_binance_book_ticker_update_id_regression_is_out_of_order():
    items = stream("binanceus")
    idx = [
        i for i, it in enumerate(items) if it.get("msg", {}).get("stream") == "btcusd@bookTicker"
    ]
    items[idx[4]]["msg"]["data"]["u"] = items[idx[2]]["msg"]["data"]["u"] - 1
    a, detail = only(run("binanceus", items)[0], "out_of_order")
    assert detail["field"] == "venue_seq"


def test_five_percent_print_is_an_outlier():
    items = stream("binanceus")
    i = [i for i, it in enumerate(items) if it.get("msg", {}).get("stream") == "btcusd@trade"][1]
    d = items[i]["msg"]["data"]
    d["p"] = f"{float(d['p']) * 1.05:.2f}"
    a, detail = only(run("binanceus", items)[0], "outlier_trade")
    assert detail["deviation"] == pytest.approx(0.05, abs=0.002)
    assert detail["trade_id"] == str(d["t"])


def stretched(items, after_ns: int, by_ns: int) -> list[dict]:
    """Everything after `after_ns` arrives `by_ns` later: every quote goes quiet that long while
    the connection stays up (no disconnect events in between)."""
    t0 = items[0]["recv_ts"]
    for it in items:
        if it["recv_ts"] > t0 + after_ns:
            it["recv_ts"] += by_ns
    return items


def test_quote_gap_while_connected_is_stale_at_the_venue_threshold():
    anomalies = run("kraken", stretched(stream("kraken"), 2 * SEC, 20 * SEC))[0]
    stale = {a.symbol: json.loads(a.detail) for a in anomalies if a.type == "stale_quote"}
    assert set(stale) == {"BTC-USD", "ETH-USD", "SOL-USD"}
    assert all(d["threshold_s"] == 15.0 and 20 <= d["gap_s"] < 21 for d in stale.values())


def test_quiet_change_only_feed_under_its_threshold_is_not_stale():
    # Binance.US bookTicker only sends changes; 2 minutes of quiet is normal there.
    assert run("binanceus", stretched(stream("binanceus"), 2 * SEC, 120 * SEC))[0] == []


def test_coinbase_ticker_is_not_checked_for_staleness():
    assert run("coinbase", stretched(stream("coinbase"), 2 * SEC, 600 * SEC))[0] == []


def test_future_exchange_timestamp_is_clock_skew():
    items = stream("kraken")
    i = next(i for i, it in enumerate(items) if it.get("msg", {}).get("channel") == "trade")
    items[i]["msg"]["data"][0]["timestamp"] = "2026-11-14T09:00:00.000000Z"
    kinds = Counter(a.type for a in run("kraken", items)[0])
    assert kinds["clock_skew"] == 1


def test_reconnect_resets_state_so_missed_trades_are_one_disconnect():
    items = stream("coinbase")
    idx = matches(items, "BTC-USD")
    cut_from, cut_to = idx[3], idx[10]
    ts = items[cut_from]["recv_ts"]
    events = [
        {"recv_ts": ts, "event": "closed", "code": 1006, "reason": None},
        {"recv_ts": ts + 1, "event": "reconnect_wait", "attempt": 1, "delay_s": 1.0},
        {"recv_ts": ts + 2, "event": "connected", "url": "x", "attempt": 1},
    ]
    items = items[:cut_from] + events + items[cut_to:]
    a, detail = only(run("coinbase", items)[0], "disconnect")
    assert detail["reason"] == "closed"
    assert a.start_ts == items[cut_from - 1]["recv_ts"]
    assert a.end_ts == items[cut_from + 3]["recv_ts"]


def test_shutdown_records_an_open_disconnect():
    items = stream("binanceus")
    items.append({"recv_ts": items[-1]["recv_ts"] + 5, "event": "shutdown"})
    a, detail = only(run("binanceus", items)[0], "disconnect")
    assert detail["reason"] == "shutdown" and a.end_ts is None


def test_bad_json_is_a_parse_error_and_the_feed_continues():
    items = stream("binanceus")
    items.insert(5, {"recv_ts": items[5]["recv_ts"], "msg": "{not json"})
    anomalies, rows = run("binanceus", items)
    only(anomalies, "parse_error")
    clean = run("binanceus", stream("binanceus"))[1]
    assert len(rows["bbo"]) == len(clean["bbo"])


def test_unknown_type_is_reported_once():
    items = stream("kraken")
    for k in (3, 6):
        items.insert(k, {"recv_ts": items[k]["recv_ts"], "msg": {"channel": "new_thing"}})
    a, detail = only(run("kraken", items)[0], "unknown_message_type")
    assert detail["type"].startswith("new_thing")


def test_checksum_mismatch_reports_and_asks_for_resync():
    items = stream("kraken")
    i = next(
        i
        for i, it in enumerate(items)
        if it.get("msg", {}).get("channel") == "book"
        and it["msg"]["type"] == "update"
        and it["msg"]["data"][0]["symbol"] == "ETH/USD"
    )
    items[i]["msg"]["data"][0]["checksum"] += 1
    resyncs = []
    anomalies, rows = run("kraken", items, on_resync=lambda v, s: resyncs.append((v, s)))
    a, _ = only(anomalies, "book_checksum_mismatch")
    assert a.symbol == "ETH-USD"
    assert resyncs == [("kraken", "ETH-USD")]
    # No unverified ETH quotes after the failure: the fixture has no second ETH snapshot.
    assert max(b.recv_ts for b in rows["bbo"] if b.symbol == "ETH-USD") < a.detected_ts


def test_check_functions():
    assert trade_id_gap(None, 5) is None
    assert trade_id_gap(5, 6) is None
    assert trade_id_gap(5, 9) == (6, 8)
    assert trade_id_gap(5, 5) is None
    assert book_state(2.0, 1.0) == "crossed_book"
    assert book_state(1.0, 1.0) == "locked_book"
    assert book_state(1.0, 2.0) is None
    assert outlier_deviation(105.0, 100.0, 0.01) == pytest.approx(0.05)
    assert outlier_deviation(100.5, 100.0, 0.01) is None
    assert outlier_deviation(100.0, None, 0.01) is None
    assert stale_gap(None, 10, 1) is False
    assert stale_gap(0, 11 * SEC, 10 * SEC) is True
