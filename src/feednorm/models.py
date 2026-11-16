"""Normalized records shared by every venue, and their Arrow schemas.

All timestamps are UTC nanoseconds since the epoch. Prices and sizes are float64; trades keep the
venue's original price text in `price_raw` so any rounding question can be checked against it.
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import pyarrow as pa

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_ONE_SECOND = timedelta(seconds=1)


def rfc3339_ns(s: str) -> int:
    """Exact nanoseconds for an RFC 3339 UTC time such as `2026-11-14T08:36:37.567150Z`.

    datetime.timestamp() returns a float, which can't hold nanoseconds since 1970 exactly, so
    the whole seconds go through datetime and the fraction is read as digits."""
    s = s.removesuffix("Z")
    whole, _, frac = s.partition(".")
    dt = datetime.fromisoformat(whole).replace(tzinfo=UTC)
    seconds = (dt - _EPOCH) // _ONE_SECOND
    return seconds * 1_000_000_000 + int(frac.ljust(9, "0")[:9])



@dataclass(frozen=True, slots=True)
class Trade:
    venue: str
    symbol: str
    exchange_ts: int
    recv_ts: int
    trade_id: str
    price: float
    price_raw: str
    size: float
    aggressor_side: str  # 'buy' or 'sell'
    venue_seq: int | None


@dataclass(frozen=True, slots=True)
class BBO:
    venue: str
    symbol: str
    exchange_ts: int | None  # None for Binance.US bookTicker, which carries no timestamp
    recv_ts: int
    bid_px: float
    bid_sz: float
    ask_px: float
    ask_sz: float
    venue_seq: int | None


@dataclass(frozen=True, slots=True)
class BookUpdate:
    """One Kraken book message for one pair. A size of 0 removes the level. Turning these into a
    book, a checksum verdict and a BBO is stateful, so it happens after parse."""

    venue: str
    symbol: str
    exchange_ts: int
    recv_ts: int
    snapshot: bool
    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]
    checksum: int


@dataclass(frozen=True, slots=True)
class Control:
    """A message that isn't market data: acks, heartbeats, status, errors, reference data and
    message types no parser knows. Used for health and gap checks, never written as data."""

    venue: str
    recv_ts: int
    kind: str  # subscribed, heartbeat, last_trade, status, instrument, error, unknown
    symbol: str | None = None
    detail: dict = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Anomaly:
    detected_ts: int
    venue: str
    symbol: str | None
    stream: str  # 'trade', 'bbo', 'book' or 'connection'
    type: str
    severity: str  # 'info', 'warn' or 'error'
    detail: str  # JSON-encoded context
    start_ts: int
    end_ts: int | None


_LEVELS = pa.list_(pa.struct([("price", pa.float64()), ("size", pa.float64())]))

TRADE_SCHEMA = pa.schema(
    [
        ("venue", pa.string()),
        ("symbol", pa.string()),
        ("exchange_ts", pa.int64()),
        ("recv_ts", pa.int64()),
        ("trade_id", pa.string()),
        ("price", pa.float64()),
        ("price_raw", pa.string()),
        ("size", pa.float64()),
        ("aggressor_side", pa.string()),
        ("venue_seq", pa.int64()),
    ]
)

BBO_SCHEMA = pa.schema(
    [
        ("venue", pa.string()),
        ("symbol", pa.string()),
        ("exchange_ts", pa.int64()),
        ("recv_ts", pa.int64()),
        ("bid_px", pa.float64()),
        ("bid_sz", pa.float64()),
        ("ask_px", pa.float64()),
        ("ask_sz", pa.float64()),
        ("venue_seq", pa.int64()),
    ]
)

# One row per book message, levels as lists, so a replay can rebuild the book and re-verify every
# checksum from Parquet alone.
BOOK_SCHEMA = pa.schema(
    [
        ("venue", pa.string()),
        ("symbol", pa.string()),
        ("exchange_ts", pa.int64()),
        ("recv_ts", pa.int64()),
        ("snapshot", pa.bool_()),
        ("bids", _LEVELS),
        ("asks", _LEVELS),
        ("checksum", pa.uint32()),
    ]
)

ANOMALY_SCHEMA = pa.schema(
    [
        ("detected_ts", pa.int64()),
        ("venue", pa.string()),
        ("symbol", pa.string()),
        ("stream", pa.string()),
        ("type", pa.string()),
        ("severity", pa.string()),
        ("detail", pa.string()),
        ("start_ts", pa.int64()),
        ("end_ts", pa.int64()),
    ]
)
