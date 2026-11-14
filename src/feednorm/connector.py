"""One long-lived task per venue: connect, subscribe, read, reconnect with backoff.

The connector never parses. It stamps recv_ts right after the socket read and hands the raw
text to a sink, so the receive timestamp doesn't include parse or disk time and the sink owns
everything downstream. Connection events go to the same sink, in order with the messages.
"""

import asyncio
import logging
import random
import time
from typing import Protocol

import orjson
import websockets

from feednorm.backoff import backoff_delay, next_attempt

log = logging.getLogger(__name__)


class Sink(Protocol):
    def message(self, venue: str, recv_ts: int, raw: str | bytes) -> None: ...

    def event(self, venue: str, recv_ts: int, name: str, **fields) -> None: ...


async def run_venue(
    venue: str,
    url: str,
    subscribe: list[dict],
    reconnect_cfg: dict,
    sink: Sink,
    rng: random.Random | None = None,
) -> None:
    """Run until cancelled. Every exit from a connection is recorded as an event."""
    rng = rng or random.Random()
    silence_s = reconnect_cfg["silence_timeout_s"]
    attempt = 0
    while True:
        connected_at = None
        try:
            # close_timeout: on shutdown, don't wait the default 10 s for a venue's close reply.
            async with websockets.connect(
                url, max_size=2**24, open_timeout=10, close_timeout=2
            ) as ws:
                connected_at = time.monotonic()
                sink.event(venue, time.time_ns(), "connected", url=url, attempt=attempt)
                for msg in subscribe:
                    await ws.send(orjson.dumps(msg).decode())
                while True:
                    # Silence this long means the feed stopped on an open socket.
                    raw = await asyncio.wait_for(ws.recv(), timeout=silence_s)
                    sink.message(venue, time.time_ns(), raw)
        except TimeoutError:
            name = "silence_timeout" if connected_at else "connect_timeout"
            log.warning("%s: %s", venue, name)
            sink.event(venue, time.time_ns(), name)
        except websockets.ConnectionClosed as e:
            # rcvd is None when the TCP connection died without a close frame from the venue.
            code, reason = (e.rcvd.code, e.rcvd.reason) if e.rcvd else (None, None)
            log.warning("%s: closed code=%s reason=%r", venue, code, reason)
            sink.event(venue, time.time_ns(), "closed", code=code, reason=reason)
        except (OSError, websockets.InvalidHandshake) as e:
            log.warning("%s: connect failed: %s", venue, e)
            error = f"{type(e).__name__}: {e}"
            sink.event(venue, time.time_ns(), "connect_failed", error=error)

        connected_for = time.monotonic() - connected_at if connected_at else None
        attempt = next_attempt(attempt, connected_for, reconnect_cfg["healthy_reset_s"])
        delay = backoff_delay(
            attempt, reconnect_cfg["base_s"], reconnect_cfg["cap_s"], rng.random()
        )
        sink.event(venue, time.time_ns(), "reconnect_wait", attempt=attempt, delay_s=delay)
        await asyncio.sleep(delay)
