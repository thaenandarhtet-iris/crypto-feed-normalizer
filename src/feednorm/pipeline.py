"""Raw message in, normalized rows and anomalies out. The live service and replay both drive this
one class with the same (venue, recv_ts, raw) messages and connection events, in recorded order.

Nothing here reads the clock or depends on timing: every timestamp comes from recv_ts or the
message. That is what makes replay output equal live output. Per-venue state only, so venues
can be replayed independently.
"""

import logging
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field

import orjson

from feednorm.book import Books
from feednorm.metrics import DISCONNECT_EVENTS
from feednorm.models import BBO, Anomaly, BookUpdate, Control, Trade
from feednorm.quality import VenueQuality, anomaly
from feednorm.venues import VENUES

log = logging.getLogger(__name__)

# emit(table, record); tables are trades, bbo, book and anomalies.
Emit = Callable[[str, object], None]


@dataclass
class VenueCounts:
    """Running totals for stats rows and the live-run summary. Lag samples are only kept when
    asked for, and the stats task drains them every interval."""

    records: Counter = field(default_factory=Counter)
    anomalies: Counter = field(default_factory=Counter)
    checksum: Counter = field(default_factory=Counter)
    lag_ns: dict[str, list[int]] = field(default_factory=dict)


class VenueState:
    def __init__(self, venue: str, cfg: dict):
        vcfg = cfg["venues"][venue]
        self.module = VENUES[venue]
        # Coinbase's ticker only fires on trades, so a "stale" Coinbase BBO means no trades.
        self.quality = VenueQuality(venue, cfg["quality"], check_stale=venue != "coinbase")
        self.books = Books(vcfg.get("book_depth", 10))
        self.last_recv: int | None = None
        self.pending_disconnect: tuple[int, str] | None = None  # (start_ts, reason)
        self.unknown_seen: set[str] = set()


class Pipeline:
    def __init__(
        self,
        cfg: dict,
        emit: Emit,
        on_resync: Callable[[str, str], None] | None = None,
        collect_lag: bool = False,
    ):
        self.emit = emit
        self.on_resync = on_resync
        self.collect_lag = collect_lag
        self.cfg = cfg
        self.state = {v: VenueState(v, cfg) for v in cfg["venues"]}
        self.counts = {v: VenueCounts() for v in cfg["venues"]}

    def _anomalies(self, venue: str, items: list[Anomaly]) -> None:
        for a in items:
            self.counts[venue].anomalies[a.type] += 1
            self.emit("anomalies", a)

    def _lag(self, venue: str, stream: str, recv_ts: int, exchange_ts: int | None) -> None:
        if self.collect_lag and exchange_ts is not None:
            self.counts[venue].lag_ns.setdefault(stream, []).append(recv_ts - exchange_ts)

    def message(self, venue: str, recv_ts: int, raw: str | bytes) -> None:
        st = self.state[venue]
        if st.pending_disconnect:
            start, reason = st.pending_disconnect
            st.pending_disconnect = None
            gap = {"reason": reason, "gap_s": (recv_ts - start) / 1e9}
            self._anomalies(
                venue,
                [anomaly(recv_ts, venue, None, "connection", "disconnect", gap, start, recv_ts)],
            )
        st.last_recv = recv_ts
        try:
            msg = orjson.loads(raw)
            records = st.module.parse(msg, recv_ts)
        except (orjson.JSONDecodeError, KeyError, ValueError, TypeError) as e:
            # One bad message is recorded and skipped; it must not stop the feed.
            detail = {"error": f"{type(e).__name__}: {e}", "raw": str(raw)[:300]}
            log.warning("%s: parse error %s", venue, detail["error"])
            self._anomalies(
                venue,
                [anomaly(recv_ts, venue, None, "connection", "parse_error", detail, recv_ts, None)],
            )
            return
        for r in records:
            self._record(venue, st, r)

    def _record(self, venue: str, st: VenueState, r) -> None:
        counts = self.counts[venue]
        counts.records[type(r).__name__] += 1
        if isinstance(r, Trade):
            self.emit("trades", r)
            self._lag(venue, "trade", r.recv_ts, r.exchange_ts)
            self._anomalies(venue, st.quality.on_trade(r))
        elif isinstance(r, BBO):
            self._bbo(venue, st, r)
        elif isinstance(r, BookUpdate):
            self.emit("book", r)
            self._lag(venue, "book", r.recv_ts, r.exchange_ts)
            result = st.books.apply(r)
            if result.checked:
                counts.checksum["mismatch" if result.mismatch else "ok"] += 1
            else:
                counts.checksum["unchecked"] += 1
            if result.mismatch:
                detail = {"checksum": r.checksum, "snapshot": r.snapshot}
                self._anomalies(
                    venue,
                    [
                        anomaly(
                            r.recv_ts,
                            venue,
                            r.symbol,
                            "book",
                            "book_checksum_mismatch",
                            detail,
                            r.recv_ts,
                            None,
                        )
                    ],
                )
                if self.on_resync:
                    self.on_resync(venue, r.symbol)
            if result.bbo:
                self._bbo(venue, st, result.bbo)
        elif isinstance(r, Control):
            self._control(venue, st, r)

    def _bbo(self, venue: str, st: VenueState, b: BBO) -> None:
        self.emit("bbo", b)
        self._lag(venue, "bbo", b.recv_ts, b.exchange_ts)
        self._anomalies(venue, st.quality.on_bbo(b))

    def _control(self, venue: str, st: VenueState, c: Control) -> None:
        if c.kind in ("heartbeat", "last_trade") and "last_trade_id" in c.detail:
            self._anomalies(
                venue,
                st.quality.on_last_trade_id(c.recv_ts, c.symbol, c.detail["last_trade_id"], c.kind),
            )
        elif c.kind == "instrument":
            st.books.set_precisions(c.detail["precisions"], c.detail["snapshot"])
        elif c.kind == "unknown":
            msg_type = str(c.detail.get("type"))
            if msg_type not in st.unknown_seen:
                st.unknown_seen.add(msg_type)
                log.warning("%s: unknown message type %s", venue, msg_type)
                self._anomalies(
                    venue,
                    [
                        anomaly(
                            c.recv_ts,
                            venue,
                            c.symbol,
                            "connection",
                            "unknown_message_type",
                            {"type": msg_type},
                            c.recv_ts,
                            None,
                        )
                    ],
                )
        elif c.kind == "error":
            log.warning("%s: venue error %s", venue, c.detail)
            self._anomalies(
                venue,
                [
                    anomaly(
                        c.recv_ts,
                        venue,
                        c.symbol,
                        "connection",
                        "venue_error",
                        c.detail,
                        c.recv_ts,
                        None,
                    )
                ],
            )

    def event(self, venue: str, recv_ts: int, name: str, **fields) -> None:
        st = self.state[venue]
        if name == "connected" and fields.get("attempt") == 0:
            # A new process: live starts with empty state, so replay must too, even when the
            # previous process died without a shutdown event.
            self.state[venue] = VenueState(venue, self.cfg)
        elif name in DISCONNECT_EVENTS and st.pending_disconnect is None:
            # Ends at the first message after reconnecting; reconnect_wait and further failed
            # attempts in between belong to the same disconnect.
            start = st.last_recv if st.last_recv is not None else recv_ts
            st.pending_disconnect = (start, name)
            self._end_connection(venue, st, recv_ts)
        elif name == "shutdown":
            start = st.last_recv if st.last_recv is not None else recv_ts
            reason = st.pending_disconnect[1] if st.pending_disconnect else "shutdown"
            if st.pending_disconnect:
                start = st.pending_disconnect[0]
            st.pending_disconnect = None
            self._end_connection(venue, st, recv_ts)
            # The end is the next process's first message, which this process never sees; the
            # live-run summary pairs them up.
            self._anomalies(
                venue,
                [
                    anomaly(
                        recv_ts,
                        venue,
                        None,
                        "connection",
                        "disconnect",
                        {"reason": reason},
                        start,
                        None,
                    )
                ],
            )

    def _end_connection(self, venue: str, st: VenueState, recv_ts: int) -> None:
        # Sequence and timestamp state starts over after a reconnect so the outage is reported
        # once, as a disconnect, not also as a trade-ID gap or an out-of-order message.
        self._anomalies(venue, st.quality.close(recv_ts, st.last_recv))
        st.books.reset()

    def drain_lag(self, venue: str) -> dict[str, list[int]]:
        lag, self.counts[venue].lag_ns = self.counts[venue].lag_ns, {}
        return lag
