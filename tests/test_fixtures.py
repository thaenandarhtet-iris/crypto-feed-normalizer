"""Guards the captured fixtures: Phase 2 parser tests and Phase 3 quality tests depend on these
message kinds being present, and CI depends on the fixtures staying small."""

import json
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


def messages(venue: str) -> list[dict]:
    out = []
    for line in (FIXTURES / f"{venue}.jsonl").open():
        rec = json.loads(line)
        if "raw" in rec:
            out.append(json.loads(rec["raw"]))
    return out


def test_fixtures_stay_under_one_mebibyte():
    assert sum(p.stat().st_size for p in FIXTURES.glob("*.jsonl")) < 2**20


def test_coinbase_fixture_has_both_maker_sides_heartbeats_and_an_error():
    msgs = messages("coinbase")
    types = {m["type"] for m in msgs}
    assert {"subscriptions", "last_match", "match", "ticker", "heartbeat", "error"} <= types
    assert {m["side"] for m in msgs if m["type"] == "match"} == {"buy", "sell"}


def test_kraken_fixture_has_book_snapshot_updates_instrument_and_an_error():
    msgs = messages("kraken")
    kinds = {(m.get("channel"), m.get("type")) for m in msgs}
    assert {("book", "snapshot"), ("book", "update"), ("instrument", "snapshot")} <= kinds
    assert {("trade", "update"), ("ticker", "update"), ("heartbeat", None)} <= kinds
    assert any(m.get("success") is False for m in msgs)


@pytest.mark.parametrize("stream", ["trade", "bookTicker"])
def test_binanceus_fixture_has_stream(stream):
    assert any(m.get("stream", "").endswith(f"@{stream}") for m in messages("binanceus"))


def test_binanceus_fixture_has_an_error():
    assert any("error" in m for m in messages("binanceus"))
