from feednorm.health import health_problems, ping_url_from_env
from feednorm.metrics import Stats, StatsLog, read_latest_rows

SEC = 10**9
T0 = 1_794_643_200 * SEC  # 2026-11-14 08:00:00 UTC


def test_rows_measure_interval_count_reconnects_and_reset():
    stats = Stats(["coinbase", "kraken"], "abc123", T0)
    stats.on_event("coinbase", "connected")
    for i in range(30):
        stats.on_message("coinbase", T0 + i * SEC, 100)
    stats.on_event("coinbase", "closed")
    stats.on_event("coinbase", "connected")

    first = {r["venue"]: r for r in stats.rows(T0 + 60 * SEC, 12.5)}
    cb = first["coinbase"]
    assert cb["interval_s"] == 60.0
    assert cb["msgs"] == 30 and cb["msgs_per_s"] == 0.5 and cb["bytes"] == 3000
    assert cb["last_msg_age_s"] == 31.0
    assert (cb["reconnects"], cb["disconnects"]) == (1, 1)
    assert cb["git_sha"] == "abc123" and cb["disk_used_pct"] == 12.5
    assert first["kraken"]["last_msg_age_s"] is None

    # A partial interval (shutdown) is labeled with its real length, and counts restart.
    second = {r["venue"]: r for r in stats.rows(T0 + 75 * SEC, 12.5)}
    assert second["coinbase"]["interval_s"] == 15.0
    assert second["coinbase"]["msgs"] == 0 and second["coinbase"]["total_msgs"] == 30


def test_stats_log_round_trip_returns_latest_row_per_venue(tmp_path):
    stats = Stats(["coinbase", "kraken"], "abc123", T0)
    log = StatsLog(tmp_path)
    stats.on_message("kraken", T0 + SEC, 10)
    log.write(stats.rows(T0 + 60 * SEC, 1.0))
    stats.on_message("kraken", T0 + 61 * SEC, 10)
    log.write(stats.rows(T0 + 120 * SEC, 1.0))
    log.close()
    latest = {r["venue"]: r for r in read_latest_rows(tmp_path)}
    assert latest["kraken"]["ts"] == T0 + 120 * SEC
    assert latest["kraken"]["total_msgs"] == 2


def test_healthy_run_has_no_problems():
    assert health_problems({"coinbase": 0.2, "kraken": 1.0}, 40.0, 300, 80) == []


def test_silent_venue_and_full_disk_are_reported():
    problems = health_problems({"coinbase": 0.2, "kraken": 900.0, "binanceus": None}, 85.0, 300, 80)
    assert problems == [
        "kraken: no message for 900 s",
        "binanceus: no message since start",
        "disk 85.0% used (alert at 80%)",
    ]


def test_ping_url_rejects_placeholder_and_empty():
    assert ping_url_from_env(None) is None
    assert ping_url_from_env("") is None
    assert ping_url_from_env("PASTE_YOUR_PING_URL_HERE") is None
    assert ping_url_from_env("https://hc-ping.com/abc") == "https://hc-ping.com/abc"


def test_lag_summary_uses_nearest_rank_on_observed_values():
    from feednorm.metrics import lag_summary

    ms = 1_000_000
    summary = lag_summary({"trade": [i * ms for i in range(1, 101)], "bbo": []})
    assert summary == {"trade": {"n": 100, "p50": 50.0, "p95": 95.0, "p99": 99.0}}
    assert lag_summary({"book": [7 * ms]}) == {"book": {"n": 1, "p50": 7.0, "p95": 7.0, "p99": 7.0}}
