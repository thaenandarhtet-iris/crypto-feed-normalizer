import shutil
from datetime import UTC, datetime

from feednorm.rawlog import RawLog, raw_files, read_raw

T0 = int(datetime(2026, 11, 14, 8, 59, 58, tzinfo=UTC).timestamp()) * 10**9
SEC = 10**9
KRAKEN_TEXT = '{"channel":"book","data":[{"bids":[{"price":45285.2,"qty":0.00100000}]}]}'


def test_round_trip_keeps_order_events_and_exact_text(tmp_path):
    log = RawLog(tmp_path, "kraken")
    log.event(T0, "connected", url="wss://x")
    log.message(T0 + 1, KRAKEN_TEXT)
    log.message(T0 + 2, b'{"type":"heartbeat"}')
    log.close()
    [path] = raw_files(tmp_path, "kraken")
    records = list(read_raw(path))
    assert records == [
        {"recv_ts": T0, "event": "connected", "url": "wss://x"},
        {"recv_ts": T0 + 1, "raw": KRAKEN_TEXT},
        {"recv_ts": T0 + 2, "raw": '{"type":"heartbeat"}'},
    ]


def test_rotates_on_utc_hour_boundary(tmp_path):
    log = RawLog(tmp_path, "coinbase")
    log.message(T0, "a")
    log.message(T0 + 3 * SEC, "b")
    log.close()
    files = raw_files(tmp_path, "coinbase")
    assert [p.parent.name for p in files] == ["hour=08", "hour=09"]
    assert [r["raw"] for p in files for r in read_raw(p)] == ["a", "b"]


def test_truncated_tail_keeps_every_line_from_complete_frames(tmp_path):
    start = T0 + 10 * SEC  # clear of the 09:00 boundary, so one file
    log = RawLog(tmp_path, "binanceus", flush_interval_ns=SEC)
    for i in range(50):
        log.message(start + i * SEC // 10, f"msg-{i}")
    log.close()
    [path] = raw_files(tmp_path, "binanceus")
    full = [r["raw"] for r in read_raw(path)]
    assert full == [f"msg-{i}" for i in range(50)]

    crashed = tmp_path / "crashed.jsonl.zst"
    data = path.read_bytes()
    crashed.write_bytes(data[: len(data) // 2])
    survived = [r["raw"] for r in read_raw(crashed)]
    # Frames end once per second (every 10 messages): a cut mid-file loses the frame it lands in
    # and everything after, and what survives is an exact prefix of complete lines.
    assert 10 <= len(survived) < 50
    assert survived == full[: len(survived)]


def test_unflushed_writes_are_the_only_loss_on_hard_kill(tmp_path):
    log = RawLog(tmp_path, "coinbase", flush_interval_ns=SEC)
    log.message(T0, "flushed-1")
    log.message(T0 + SEC, "flushed-2")  # crosses the interval, ends a frame
    log.message(T0 + SEC + 1, "in-memory")
    [path] = raw_files(tmp_path, "coinbase")
    snapshot = tmp_path / "at-kill.jsonl.zst"
    shutil.copy(path, snapshot)  # what is on disk if the process dies now
    assert [r["raw"] for r in read_raw(snapshot)] == ["flushed-1", "flushed-2"]
    log.close()


def test_timer_flush_reaches_disk_during_quiet_periods(tmp_path):
    log = RawLog(tmp_path, "kraken", flush_interval_ns=SEC)
    log.message(T0, "quiet")
    [path] = raw_files(tmp_path, "kraken")
    assert list(read_raw(path)) == []
    log.maybe_flush(T0 + SEC)
    assert [r["raw"] for r in read_raw(path)] == ["quiet"]
    log.close()


def test_new_process_writes_a_new_file_instead_of_appending(tmp_path):
    first = RawLog(tmp_path, "kraken")
    first.message(T0, "run-1")
    first.close()
    second = RawLog(tmp_path, "kraken")
    second.message(T0 + SEC, "run-2")
    second.close()
    files = raw_files(tmp_path, "kraken")
    assert len(files) == 2
    assert [r["raw"] for p in files for r in read_raw(p)] == ["run-1", "run-2"]
