import pytest

from feednorm.backoff import backoff_delay, next_attempt


@pytest.mark.parametrize(
    ("attempt", "low", "high"),
    [
        (1, 0.5, 1.0),
        (2, 1.0, 2.0),
        (3, 2.0, 4.0),
        (6, 16.0, 32.0),
        (7, 30.0, 60.0),
        (20, 30.0, 60.0),
    ],
)
def test_delay_doubles_then_caps_with_jitter_inside_bounds(attempt, low, high):
    assert backoff_delay(attempt, 1.0, 60.0, 0.0) == low
    assert backoff_delay(attempt, 1.0, 60.0, 0.999999) == pytest.approx(high, rel=1e-5)


def test_delay_never_exceeds_cap():
    assert max(backoff_delay(a, 1.0, 60.0, 0.999999) for a in range(1, 100)) <= 60.0


def test_failed_connects_escalate():
    assert next_attempt(0, None, 300.0) == 1
    assert next_attempt(3, None, 300.0) == 4


def test_short_lived_connection_keeps_escalating():
    assert next_attempt(3, 12.0, 300.0) == 4


def test_healthy_connection_resets_schedule():
    assert next_attempt(7, 300.0, 300.0) == 1
