"""Readers for the captured fixture messages, shared by the parser, book and pipeline tests."""

from pathlib import Path

import orjson

FIXTURES = Path(__file__).parent / "fixtures"


def recorded(venue: str) -> list[tuple[int, str, dict]]:
    """(recv_ts, raw text, decoded message) for every market message in a fixture."""
    out = []
    for line in (FIXTURES / f"{venue}.jsonl").open("rb"):
        rec = orjson.loads(line)
        if "raw" in rec:
            out.append((rec["recv_ts"], rec["raw"], orjson.loads(rec["raw"])))
    return out


def first(venue: str, pred) -> tuple[int, dict]:
    return next((ts, m) for ts, _, m in recorded(venue) if pred(m))
