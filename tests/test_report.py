"""Feed health report: window parsing, and a full build over a small synthetic data root."""

import pytest

from feednorm.metrics import StatsLog
from feednorm.models import BBO, BookUpdate, Trade
from feednorm.quality import anomaly
from feednorm.report import build, parse_since
from feednorm.writer import ParquetSink

T0 = 1_794_805_200 * 10**9  # 2026-11-16 05:00 UTC
MIN = 60 * 10**9


def test_parse_since():
    assert parse_since("24h") == 24 * 3600 * 10**9
    assert parse_since("90m") == 90 * MIN
    assert parse_since("7d") == 7 * 86400 * 10**9
    with pytest.raises(ValueError):
        parse_since("yesterday")


def stats_row(venue: str, ts: int, total: int, pipeline: bool = True) -> dict:
    row = {
        "ts": ts,
        "git_sha": "abc1234",
        "venue": venue,
        "interval_s": 60.0,
        "msgs": 600,
        "msgs_per_s": 10.0,
        "bytes": 1000,
        "total_msgs": total,
        "ntp_offset_ms": 0.5,
    }
    if pipeline:
        row |= {
            "lag_ms": {"trade": {"n": 5, "p50": 50.0, "p95": 80.0, "p99": 90.0}},
            "queue_drops": 0,
            "records": {"Trade": 5},
            "checksum": {"ok": total} if venue == "kraken" else {},
        }
    return row


def test_build_writes_report_and_charts(tmp_path):
    root, out = tmp_path / "data", tmp_path / "report"
    sink = ParquetSink(root)
    venues = {"coinbase": 0.0, "kraken": 1.0, "binanceus": 13.0}
    for minute in range(1, 4):
        ts = T0 + minute * MIN
        for venue, shift in venues.items():
            sink.add(
                "trades",
                Trade(
                    venue,
                    "BTC-USD",
                    ts - 40_000_000,
                    ts,
                    str(minute),
                    65000.0,
                    "65000",
                    0.1,
                    "buy",
                    None,
                ),
            )
            sink.add(
                "bbo",
                BBO(venue, "BTC-USD", None, ts, 64999.0 + shift, 1.0, 65001.0 + shift, 1.0, None),
            )
        sink.add("book", BookUpdate("kraken", "BTC-USD", ts, ts, False, ((64999.0, 1.0),), (), 1))
    gap = {"gap_s": 7.0, "reason": "closed"}
    sink.add(
        "anomalies",
        anomaly(
            T0 + 2 * MIN, "kraken", None, "connection", "disconnect", gap, T0 + MIN, T0 + 2 * MIN
        ),
    )
    sink.close()
    log = StatsLog(root)
    # A capture-only row an hour earlier must not stretch the window: it has no tables.
    log.write([stats_row("kraken", T0 - 60 * MIN, 600, pipeline=False)])
    # Kraken restarts after the second row, so its checksum counter starts again.
    for minute, kraken_total in ((1, 600), (2, 1200), (3, 600)):
        log.write(
            [
                stats_row(v, T0 + minute * MIN, kraken_total if v == "kraken" else minute * 600)
                for v in venues
            ]
        )
    log.close()

    text = build(root, out, "24h").read_text()

    assert "Window: 2026-11-16 05:00 to 2026-11-16 05:03 UTC" in text
    assert "| kraken | 1,800 |" in text
    assert "40 / 40 / 40" in text
    assert "| disconnect | kraken | warn | 1 |" in text
    assert "Kraken book checksums: 1,800 matched" in text
    # Mids are 65000, 65001 and 65013: the widest gap is 13 / 65000.
    assert "maximum of 2.00 bps" in text
    for name in ("messages", "lag", "anomalies", "btc_mid"):
        assert (out / f"{name}.png").stat().st_size > 0
