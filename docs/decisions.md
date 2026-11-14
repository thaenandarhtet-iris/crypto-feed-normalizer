# Decisions

Non-obvious choices, newest last. Format: date, decision, alternatives, why.

## 2026-11-14: Two-stage deploy, raw capture first
- **Decision:** deploy a capture-only build (connector, reconnect, raw zstd JSONL) right after Phase 1. Replace it with the full pipeline after Phase 3.
- **Alternatives:** start the 48 h run after Phase 4, as SPEC.md had it.
- **Why:** the raw log is the source of truth and replay rebuilds every table from it, so recording early costs nothing and gives 10+ days of real data. It also takes a late crash in a single 48 h window off the critical path. Stats rows carry the git SHA, so live and replay outputs are always compared on the same code.

## 2026-11-14: Live run target 7 days, 48 h minimum
- **Decision:** Phase 5 is drafted once 48 h of full-pipeline data exists, and the results are re-rendered by script when 7 days finish.
- **Alternatives:** stop at 48 h.
- **Why:** per-24 h anomaly rates from 2 days are thin, and real reconnects and maintenance windows may not show up in 48 h.

## 2026-11-14: Kraken L2 book with checksum validation
- **Decision:** subscribe to Kraken v2 `book` at depth 10 for BTC/ETH/SOL, rebuild the book, and verify the CRC32 checksum Kraken sends with each update.
- **Alternatives:** no L2 at all; Coinbase `level2` (believed to require authentication; Phase 1 verifies).
- **Why:** it's the slice of order-book work with a hard pass/fail metric, and it gives Kraken a real BBO if `ticker` turns out to be coarse.

## 2026-11-14: Host on DigitalOcean NYC with chrony on public NTP
- **Decision:** a Student Pack-funded DigitalOcean droplet in NYC, with chrony synced to time.google.com and ntplib offset logged hourly.
- **Alternatives:** AWS Lightsail us-east-1 with Amazon Time Sync (clock accurate to about a microsecond, ~$5-7 for the run).
- **Why:** $0 out of pocket. Clock error should be ~1-5 ms against expected lag of tens of ms, and because it's measured it is reported as an error bar on observed lag instead of an unknown.

## 2026-11-14: Python 3.12 pinned
- **Decision:** `requires-python = ">=3.12,<3.13"`, `.python-version` = 3.12.
- **Alternatives:** 3.11 (SPEC minimum), 3.14 (local default).
- **Why:** one version locally, in CI and in Docker. 3.14 is too new for some binary wheels; 3.12 has wheels for everything in the stack.

## 2026-11-14: Makefile and CLI entry point grow with the code
- **Decision:** Phase 0 ships only `setup`, `lint` and `test`. The `feednorm` console script and the `run`/`replay`/`report`/`bench`/`status` targets are added in the phase that builds each command.
- **Alternatives:** stub every target now.
- **Why:** a target that points at a command that doesn't exist yet fails, or hides behind a placeholder; neither helps.
