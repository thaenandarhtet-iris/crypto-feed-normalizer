"""Shared by the bench scripts: where results go and what machine produced them."""

import os
import platform
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import orjson

RESULTS = Path(__file__).parent / "results"


def machine() -> dict:
    cpu = platform.processor()
    if sys.platform == "darwin":
        cpu = subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True
        ).stdout.strip()
    return {
        "platform": platform.platform(),
        "cpu": cpu,
        "cpus": os.cpu_count(),
        "python": platform.python_version(),
    }


def git_sha() -> str:
    out = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True)
    # Dirty means uncommitted changes to anything that can change a result: code, config and
    # the lock file. Docs and result files written by an earlier bench don't count.
    paths = ["src", "bench", "config", "pyproject.toml", "uv.lock", ":!bench/results"]
    dirty = subprocess.run(["git", "diff", "--quiet", "HEAD", "--", *paths]).returncode != 0
    return out.stdout.strip() + ("-dirty" if dirty else "")


def save(name: str, result: dict) -> Path:
    """Write bench/results/<name>.json (latest) and a timestamped copy under history/."""
    now = datetime.now(UTC)
    doc = {
        "bench": name,
        "run_at": now.isoformat(timespec="seconds"),
        "git": git_sha(),
        "machine": machine(),
    } | result
    text = orjson.dumps(doc, option=orjson.OPT_INDENT_2 | orjson.OPT_SORT_KEYS)
    (RESULTS / "history").mkdir(parents=True, exist_ok=True)
    (RESULTS / "history" / f"{name}-{now:%Y%m%dT%H%M%SZ}.json").write_bytes(text)
    latest = RESULTS / f"{name}.json"
    latest.write_bytes(text)
    return latest
