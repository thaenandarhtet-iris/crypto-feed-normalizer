"""Replay determinism on the fixtures: the live path (messages straight into the pipeline as
they arrive) run twice, and a replay of the raw log those messages were recorded to, must
produce identical tables."""

import duckdb
import orjson
from captured import FIXTURES

from feednorm.config import load_config
from feednorm.pipeline import Pipeline
from feednorm.rawlog import RawLog
from feednorm.replay import replay
from feednorm.writer import TABLES, ParquetSink


def records(venue: str) -> list[dict]:
    return [orjson.loads(line) for line in (FIXTURES / f"{venue}.jsonl").open("rb")]


def live(out, raw_root=None) -> None:
    """What the service does with each message: raw log first (optional), then the pipeline."""
    cfg = load_config()
    sink = ParquetSink(out)
    pipeline = Pipeline(cfg, sink.add)
    for venue in cfg["venues"]:
        log = RawLog(raw_root, venue) if raw_root else None
        for rec in records(venue):
            fields = {k: v for k, v in rec.items() if k not in ("recv_ts", "event", "raw")}
            if "raw" in rec:
                if log:
                    log.message(rec["recv_ts"], rec["raw"])
                pipeline.message(venue, rec["recv_ts"], rec["raw"])
            else:
                if log:
                    log.event(rec["recv_ts"], rec["event"], **fields)
                pipeline.event(venue, rec["recv_ts"], rec["event"], **fields)
        if log:
            log.close()
    sink.close()


def digests(root) -> dict[str, tuple[int, str]]:
    out = {}
    for table in TABLES:
        out[table] = tuple(
            duckdb.sql(
                "select count(*), md5(string_agg(h::varchar, ',' order by h)) from (select "
                f"hash(t) AS h from read_parquet('{root}/{table}/**/*.parquet',"
                " hive_partitioning=false) t)"
            ).fetchall()[0]
        )
    return out


def test_live_twice_and_replay_once_are_identical(tmp_path):
    raw = tmp_path / "recorded"
    live(tmp_path / "live1", raw_root=raw)
    live(tmp_path / "live2")
    replay(load_config(), raw, tmp_path / "replayed")
    first = digests(tmp_path / "live1")
    assert all(n > 0 for n, _ in first.values())  # anomalies: the fixtures' real venue errors
    assert digests(tmp_path / "live2") == first
    assert digests(tmp_path / "replayed") == first
