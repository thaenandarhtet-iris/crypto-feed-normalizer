"""Record raw WebSocket messages from every configured venue for fixture building and venue
discovery. Not the production connector: no backoff schedule, no rotation, no metrics.

    uv run python scripts/capture.py --minutes 10 --out data/phase1/capture
"""

import argparse
import asyncio
import logging
import time
from pathlib import Path

import orjson
import websockets

from feednorm.config import load_config
from feednorm.venues import VENUES

log = logging.getLogger("capture")

# The instrument channel reports price and qty precision per pair, which the book checksum
# needs. Captured here so Phase 2 can decide whether production must subscribe to it.
KRAKEN_INSTRUMENT = {"method": "subscribe", "params": {"channel": "instrument"}}


def line(recv_ts: int, **fields) -> bytes:
    return orjson.dumps({"recv_ts": recv_ts, **fields}) + b"\n"


async def capture_venue(name: str, url: str, subs: list[dict], deadline: float, out: Path):
    with out.open("ab") as f:
        while time.monotonic() < deadline:
            try:
                async with websockets.connect(url, max_size=2**24) as ws:
                    f.write(line(time.time_ns(), event="connected", url=url))
                    for sub in subs:
                        await ws.send(orjson.dumps(sub).decode())
                    while (remaining := deadline - time.monotonic()) > 0:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=min(remaining, 30))
                        except TimeoutError:
                            f.write(line(time.time_ns(), event="recv_timeout"))
                            continue
                        f.write(line(time.time_ns(), raw=raw))
            except websockets.ConnectionClosed as e:
                log.warning("%s closed: code=%s reason=%s", name, e.code, e.reason)
                f.write(line(time.time_ns(), event="closed", code=e.code, reason=e.reason))
                await asyncio.sleep(1)
            except OSError as e:
                log.warning("%s connect failed: %s", name, e)
                f.write(line(time.time_ns(), event="connect_failed", error=str(e)))
                await asyncio.sleep(5)


async def main(minutes: float, out_dir: Path):
    cfg = load_config()
    out_dir.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + minutes * 60
    tasks = []
    for name, module in VENUES.items():
        venue_cfg = cfg["venues"][name]
        subs = module.subscribe_messages(venue_cfg, cfg["symbols"])
        if name == "kraken":
            subs.append(KRAKEN_INSTRUMENT)
        out = out_dir / f"{name}.jsonl"
        tasks.append(capture_venue(name, venue_cfg["url"], subs, deadline, out))
    await asyncio.gather(*tasks)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=float, default=10)
    parser.add_argument("--out", type=Path, default=Path("data/phase1/capture"))
    args = parser.parse_args()
    asyncio.run(main(args.minutes, args.out))
