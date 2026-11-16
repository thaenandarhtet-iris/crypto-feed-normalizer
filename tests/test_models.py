from datetime import UTC, datetime

from feednorm.models import rfc3339_ns


def test_rfc3339_keeps_every_microsecond():
    # 1794645397.567150 can't be held exactly as a float; the integer path must not round.
    assert rfc3339_ns("2026-11-14T08:36:37.567150Z") == 1_794_645_397_567_150_000


def test_rfc3339_whole_seconds_and_nanosecond_fractions():
    assert rfc3339_ns("2026-11-14T08:36:38Z") == 1_794_645_398_000_000_000
    assert rfc3339_ns("2026-11-14T08:36:38.000000001Z") == 1_794_645_398_000_000_001


def test_rfc3339_matches_datetime_for_a_range_of_times():
    for us in (0, 1, 999_999, 123_456):
        dt = datetime(2026, 11, 14, 23, 59, 59, us, tzinfo=UTC)
        expected = int(dt.replace(microsecond=0).timestamp()) * 10**9 + us * 1000
        assert rfc3339_ns(dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")) == expected
