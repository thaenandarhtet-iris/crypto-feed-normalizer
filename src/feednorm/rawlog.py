"""Raw message capture: every socket message and connection event, verbatim, as zstd JSONL.

Layout: raw/venue=<v>/date=<YYYY-MM-DD>/hour=<HH>/<first_recv_ts>.jsonl.zst, partitioned by
recv_ts in UTC. Each line is {"recv_ts": ns, "raw": "<socket text>"} for messages or
{"recv_ts": ns, "event": "<name>", ...} for connection events, which replay needs to rebuild
disconnect anomalies and sequence resets.

Durability: the writer ends a zstd frame every flush_interval_ns (and fsyncs), so a hard crash
loses at most that interval. A crash leaves the last frame truncated; read_raw() keeps every
complete line before it. A new process never appends to an existing file, so a truncated tail
is always the last thing in its file.
"""

import logging
import os
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import orjson
import zstandard

log = logging.getLogger(__name__)


def partition_dir(root: Path, venue: str, recv_ts: int) -> Path:
    t = datetime.fromtimestamp(recv_ts / 1e9, tz=UTC)
    return root / "raw" / f"venue={venue}" / f"date={t:%Y-%m-%d}" / f"hour={t:%H}"


class RawLog:
    def __init__(self, root: Path, venue: str, flush_interval_ns: int = 10**9, level: int = 3):
        self.root = root
        self.venue = venue
        self.flush_interval_ns = flush_interval_ns
        # Per-frame content checksums make a corrupt or cut frame fail loudly instead of decoding.
        self.compressor = zstandard.ZstdCompressor(level=level, write_checksum=True)
        self.file = None
        self.writer = None
        self.dir = None
        self.last_flush_ts = 0
        self.dirty = False

    def message(self, recv_ts: int, raw: str | bytes) -> None:
        if isinstance(raw, bytes):
            raw = raw.decode()
        self._write(recv_ts, orjson.dumps({"recv_ts": recv_ts, "raw": raw}))

    def event(self, recv_ts: int, name: str, **fields) -> None:
        self._write(recv_ts, orjson.dumps({"recv_ts": recv_ts, "event": name, **fields}))

    def _write(self, recv_ts: int, line: bytes) -> None:
        target = partition_dir(self.root, self.venue, recv_ts)
        if target != self.dir:
            self.close()
            target.mkdir(parents=True, exist_ok=True)
            self.dir = target
            self.file = (target / f"{recv_ts}.jsonl.zst").open("xb")
            self.writer = self.compressor.stream_writer(self.file, closefd=False)
            self.last_flush_ts = recv_ts
        self.writer.write(line + b"\n")
        self.dirty = True
        self.maybe_flush(recv_ts)

    def maybe_flush(self, now_ts: int) -> None:
        """Called on every write and by a timer, so quiet periods still reach disk."""
        if self.dirty and now_ts - self.last_flush_ts >= self.flush_interval_ns:
            self.flush(now_ts)

    def flush(self, now_ts: int) -> None:
        if self.writer is None or not self.dirty:
            return
        self.writer.flush(zstandard.FLUSH_FRAME)
        self.file.flush()
        os.fsync(self.file.fileno())
        self.last_flush_ts = now_ts
        self.dirty = False

    def close(self) -> None:
        if self.writer is None:
            return
        self.flush(self.last_flush_ts)
        self.writer.close()
        self.file.close()
        self.writer = self.file = self.dir = None


def read_raw(path: Path) -> Iterator[dict]:
    """Yield every complete record in a raw file, in recorded order. A truncated final frame
    (from a crash) ends the iteration after its last complete line instead of raising."""
    pending = b""
    count = 0
    with path.open("rb") as f:
        reader = zstandard.ZstdDecompressor().stream_reader(f, read_across_frames=True)
        try:
            while chunk := reader.read(1 << 20):
                pending += chunk
                *lines, pending = pending.split(b"\n")
                for line in lines:
                    count += 1
                    yield orjson.loads(line)
        except zstandard.ZstdError as e:
            # Expected only for the last frame of a file whose writer was killed. Logged, not
            # silent, so corruption anywhere else shows up too. The partial line is dropped.
            log.warning("raw file %s ends in a bad frame after %d lines: %s", path, count, e)


def raw_files(root: Path, venue: str) -> list[Path]:
    """All raw files for a venue in recorded order. File names are the first recv_ts, and
    partitions sort chronologically, so a path sort is a time sort within a venue."""
    return sorted(
        (root / "raw" / f"venue={venue}").glob("date=*/hour=*/*.jsonl.zst"),
        key=lambda p: (p.parent.parent.name, p.parent.name, int(p.name.split(".")[0])),
    )
