"""Reconnect schedule. Pure functions so the schedule can be tested without sockets or clocks."""


def backoff_delay(attempt: int, base_s: float, cap_s: float, u: float) -> float:
    """Delay before reconnect attempt `attempt` (1-based), given u drawn uniformly from [0, 1).

    Equal jitter: half the exponential step is fixed and half is random. Full jitter can return
    ~0 s, which hammers a venue that just dropped every client at once; no jitter makes all
    three venue tasks retry in lockstep after a local network blip.
    """
    step = min(cap_s, base_s * 2 ** (attempt - 1))
    return step / 2 + u * step / 2


def next_attempt(attempt: int, connected_for_s: float | None, healthy_reset_s: float) -> int:
    """Attempt number for the next reconnect. A connection that stayed up for healthy_reset_s
    starts the schedule over; a failed connect or a short-lived one keeps escalating."""
    if connected_for_s is not None and connected_for_s >= healthy_reset_s:
        return 1
    return attempt + 1
