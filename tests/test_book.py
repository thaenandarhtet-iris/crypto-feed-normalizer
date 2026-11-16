"""Kraken book rebuild and checksum on real captured book messages."""

import dataclasses
import zlib

import pytest
from captured import recorded

from feednorm.book import Book, Books
from feednorm.models import BookUpdate
from feednorm.venues import kraken


@pytest.fixture
def kraken_records():
    out = []
    for ts, _, m in recorded("kraken"):
        out += kraken.parse(m, ts)
    return out


def loaded_books(records) -> tuple[Books, list[BookUpdate]]:
    books = Books(depth=10)
    (inst,) = [r for r in records if getattr(r, "kind", None) == "instrument"]
    books.set_precisions(inst.detail["precisions"], snapshot=True)
    return books, [r for r in records if isinstance(r, BookUpdate)]


def test_every_captured_update_matches_kraken_checksum(kraken_records):
    books, updates = loaded_books(kraken_records)
    results = [books.apply(u) for u in updates]
    assert len(results) > 600
    assert all(r.checked and not r.mismatch for r in results)


def test_bbo_only_when_top_changes_and_never_crossed(kraken_records):
    books, updates = loaded_books(kraken_records)
    bbos = [r.bbo for u in updates if (r := books.apply(u)).bbo]
    assert 0 < len(bbos) < len(updates)
    assert all(b.bid_px < b.ask_px for b in bbos)
    tops = [(b.symbol, b.bid_px, b.bid_sz, b.ask_px, b.ask_sz) for b in bbos]
    assert all(a != b for a, b in zip(tops, tops[1:], strict=False))


def test_corrupted_update_fails_then_snapshot_resyncs(kraken_records):
    books, updates = loaded_books(kraken_records)
    snapshot = next(u for u in updates if u.snapshot and u.symbol == "BTC-USD")
    btc = [u for u in updates if u.symbol == "BTC-USD" and not u.snapshot]
    books.apply(snapshot)
    bad = btc[0]
    side = "bids" if bad.bids else "asks"
    (price, qty), *rest = getattr(bad, side)
    corrupted = dataclasses.replace(bad, **{side: ((price, qty + 1e-8), *rest)})
    result = books.apply(corrupted)
    assert result.mismatch
    # Later deltas can't be trusted until a new snapshot arrives.
    assert books.apply(btc[1]) == type(result)()
    resynced = books.apply(snapshot)
    assert resynced.checked and not resynced.mismatch and resynced.bbo


def test_no_bbo_before_instrument_precisions(kraken_records):
    books = Books(depth=10)
    snapshot = next(r for r in kraken_records if isinstance(r, BookUpdate) and r.snapshot)
    result = books.apply(snapshot)
    assert not result.checked and result.bbo is None


def test_levels_below_depth_are_trimmed():
    book = Book(depth=2)
    upd = BookUpdate("kraken", "X-USD", 0, 0, True, ((3.0, 1.0), (2.0, 1.0)), ((4.0, 1.0),), 0)
    book.apply(upd)
    book.apply(BookUpdate("kraken", "X-USD", 0, 0, False, ((3.5, 1.0),), (), 0))
    assert sorted(book.bids) == [3.0, 3.5]


def test_checksum_formats_tiny_sizes_as_fixed_point():
    # str(6e-07) is '6e-07'; Kraken prints this qty as 0.00000060 at 8 places, so its digits
    # in the checksum string are '60'.
    book = Book(depth=10)
    book.apply(BookUpdate("kraken", "X-USD", 0, 0, True, ((1.5, 6e-07),), ((1.6, 1.0),), 0))
    assert book.checksum(1, 8) == zlib.crc32(b"16100000000" + b"1560")


def test_cached_level_text_matches_a_fresh_book_after_changes():
    def fresh_checksum(book: Book, places=(1, 8)) -> int:
        copy = Book(book.depth, dict(book.bids), dict(book.asks))
        return copy.checksum(*places)

    book = Book(depth=10)
    book.apply(BookUpdate("kraken", "X-USD", 0, 0, True, ((1.5, 2.0),), ((1.6, 1.0),), 0))
    book.checksum(1, 8)
    book.apply(BookUpdate("kraken", "X-USD", 0, 0, False, ((1.5, 3.0),), ((1.6, 0.0),), 0))
    book.apply(BookUpdate("kraken", "X-USD", 0, 0, False, (), ((1.7, 4.0),), 0))
    assert book.checksum(1, 8) == fresh_checksum(book)
    # New instrument precision: cached text from the old precision must not be reused.
    assert book.checksum(2, 6) == fresh_checksum(book, (2, 6))
