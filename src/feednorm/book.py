"""Kraken top-of-book state, rebuilt from snapshots and deltas and verified against Kraken's CRC32
checksum after every message. The verified top level is the Kraken BBO.

Checksum: for the top 10 asks (lowest first) then the top 10 bids (highest first), print price
and qty at the pair's instrument precision, drop the decimal point and leading zeros,
concatenate everything, CRC32 it. Fixed-point printing matters: str() of a float or Decimal can
switch to scientific notation for tiny sizes (see docs/decisions.md).
"""

import zlib
from dataclasses import dataclass, field

from feednorm.models import BBO, BookUpdate


def _digits(x: float, places: int) -> str:
    return f"{x:.{places}f}".replace(".", "").lstrip("0")


@dataclass
class Book:
    depth: int
    bids: dict[float, float] = field(default_factory=dict)
    asks: dict[float, float] = field(default_factory=dict)

    def apply(self, upd: BookUpdate) -> None:
        if upd.snapshot:
            self.bids.clear()
            self.asks.clear()
        for side, levels in ((self.bids, upd.bids), (self.asks, upd.asks)):
            for price, qty in levels:
                if qty == 0:
                    side.pop(price, None)
                else:
                    side[price] = qty
        # Kraken only maintains the subscribed depth; levels pushed below it are never deleted
        # explicitly, so they have to be trimmed here or the checksum drifts.
        for side, best_first in ((self.bids, True), (self.asks, False)):
            if len(side) > self.depth:
                for price in sorted(side, reverse=best_first)[self.depth :]:
                    del side[price]

    def checksum(self, price_places: int, qty_places: int) -> int:
        asks = sorted(self.asks.items())[:10]
        bids = sorted(self.bids.items(), reverse=True)[:10]
        text = "".join(_digits(p, price_places) + _digits(q, qty_places) for p, q in asks + bids)
        return zlib.crc32(text.encode())

    def top(self) -> tuple[float, float, float, float] | None:
        if not self.bids or not self.asks:
            return None
        bid = max(self.bids)
        ask = min(self.asks)
        return bid, self.bids[bid], ask, self.asks[ask]


@dataclass
class BookResult:
    bbo: BBO | None = None
    checked: bool = False
    mismatch: bool = False


class Books:
    """Every pair's book for one venue connection. A pair whose checksum fails is marked invalid
    and yields no BBO until a fresh snapshot arrives; the caller asks the venue for one."""

    def __init__(self, depth: int):
        self.depth = depth
        self.books: dict[str, Book] = {}
        self.valid: dict[str, bool] = {}
        self.precisions: dict[str, tuple[int, int]] = {}
        self.last_top: dict[str, tuple[float, float, float, float]] = {}

    def set_precisions(self, precisions: dict[str, tuple[int, int]], snapshot: bool) -> None:
        if snapshot:
            self.precisions = dict(precisions)
        else:
            self.precisions.update(precisions)

    def reset(self) -> None:
        """After a disconnect: the resubscribe brings new snapshots and possibly new precisions."""
        self.books.clear()
        self.valid.clear()
        self.last_top.clear()

    def apply(self, upd: BookUpdate) -> BookResult:
        sym = upd.symbol
        if upd.snapshot:
            self.books[sym] = Book(self.depth)
            self.valid[sym] = True
        elif not self.valid.get(sym):
            # No snapshot yet, or waiting for a resync: deltas can't be applied to nothing.
            return BookResult()
        book = self.books[sym]
        book.apply(upd)
        if sym not in self.precisions:
            # Instrument data not in yet (subscribe acks can arrive in any order). The book is
            # kept but nothing unverified becomes a BBO.
            return BookResult()
        result = BookResult(checked=True)
        if book.checksum(*self.precisions[sym]) != upd.checksum:
            result.mismatch = True
            self.valid[sym] = False
            self.last_top.pop(sym, None)
            return result
        top = book.top()
        if top is not None and top != self.last_top.get(sym):
            self.last_top[sym] = top
            result.bbo = BBO(upd.venue, sym, upd.exchange_ts, upd.recv_ts, *top, venue_seq=None)
        return result
