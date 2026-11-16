"""Feed recorded raw files through the same pipeline as the live service, in recorded order and
with the recorded recv_ts, writing to a separate output root. Phase 4 adds the CLI and the
live-versus-replay determinism check on top of this."""

from pathlib import Path

from feednorm.pipeline import Pipeline
from feednorm.rawlog import raw_files, read_raw
from feednorm.writer import ParquetSink


def replay(cfg: dict, raw_root: Path, out_root: Path, venues: list[str] | None = None) -> Pipeline:
    sink = ParquetSink(out_root, cfg["writer"]["batch_rows"])
    pipeline = Pipeline(cfg, sink.add)
    for venue in venues or list(cfg["venues"]):
        for path in raw_files(raw_root, venue):
            for rec in read_raw(path):
                if "raw" in rec:
                    pipeline.message(venue, rec["recv_ts"], rec["raw"])
                else:
                    fields = {k: v for k, v in rec.items() if k not in ("recv_ts", "event")}
                    pipeline.event(venue, rec["recv_ts"], rec["event"], **fields)
    sink.close()
    return pipeline
