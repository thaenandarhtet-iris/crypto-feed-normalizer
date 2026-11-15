"""Dead-man's switch for the unattended run: ping healthchecks.io while healthy, report a failure
with the reason otherwise. If pings stop arriving at all (process, container or VM down), the
service emails on its own schedule."""

import asyncio
import logging
import urllib.error
import urllib.request

log = logging.getLogger(__name__)


def health_problems(
    ages: dict[str, float | None], disk_pct: float, max_msg_age_s: float, disk_alert_pct: float
) -> list[str]:
    """Reasons the run is unhealthy. Empty means healthy. The age limit sits well above the
    connector's silence timeouts, so it only fires when reconnecting has not brought a feed back."""
    problems = []
    for venue, age in ages.items():
        if age is None:
            problems.append(f"{venue}: no message since start")
        elif age > max_msg_age_s:
            problems.append(f"{venue}: no message for {age:.0f} s")
    if disk_pct >= disk_alert_pct:
        problems.append(f"disk {disk_pct:.1f}% used (alert at {disk_alert_pct}%)")
    return problems


def ping_url_from_env(value: str | None) -> str | None:
    """The configured ping URL, or None to disable pings. A value that isn't an https URL (an
    unedited placeholder, say) would make urlopen raise ValueError at the first health check and
    take the whole service down, so it is rejected here once, at startup."""
    if not value:
        log.warning("HC_PING_URL not set; health pings disabled")
        return None
    if not value.startswith("https://"):
        log.error("HC_PING_URL is not an https URL; health pings disabled")
        return None
    return value


def _post(url: str, body: bytes) -> None:
    with urllib.request.urlopen(url, data=body, timeout=10) as resp:
        resp.read()


async def ping(url: str, problems: list[str]) -> None:
    target = url if not problems else f"{url}/fail"
    body = "\n".join(problems or ["ok"]).encode()
    try:
        await asyncio.to_thread(_post, target, body)
    except (urllib.error.URLError, TimeoutError) as e:
        # A missed ping is itself what healthchecks.io alerts on, so logging is enough here.
        log.warning("health ping to %s failed: %s", target.split("/")[2], e)
