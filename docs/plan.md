# Project plan: crypto-feed-normalizer

Agreed 2026-11-14. `SPEC.md` is still the source of truth for the build; this file records what changed from it, the phase order, and which metric each phase produces for the resume. Tick boxes as work lands.

## Target role

Market data / financial data engineering internships at quant and trading firms. General data engineering intern roles are the fallback. Pairs with `pit-equity-warehouse` as a two-project financial data engineering story. After Phase 5, add this project to the GitHub profile README so the profile is not research-only.

## Changes from SPEC.md

| # | Change | Why |
|---|---|---|
| 1 | Two-stage deploy: a capture-only build (connector + reconnect + raw log) goes live right after Phase 1, the full pipeline replaces it after Phase 3 | Raw log is the source of truth and replay rebuilds everything, so the clock starts as early as possible. 10+ days of raw data, 7 days of live-normalized output |
| 2 | Live run target 7 days, 48 h minimum unblocks Phase 5 | More disconnects, weekend vs weekday, bigger N. README is script-generated, so the final numbers are one re-render |
| 3 | ~10 USD pairs common to all three venues (BTC, ETH, SOL headline; XRP, DOGE, ADA, AVAX, LINK, LTC, ... confirmed in Phase 1) | 3 venues x ~10 symbols, more volume and anomaly examples, same code |
| 4 | Kraken v2 `book` depth 10 for BTC/ETH/SOL with CRC32 checksum validation; new `book_l2` table and `book_checksum_mismatch` anomaly | The slice of L2 that has a hard pass/fail metric. Coinbase full `level2` appears to need auth (Phase 1 verifies) |
| 5 | Three extra benchmarks: fault-injection recall, kill -9 crash test, reconnect recovery time | Proves the checks and the writer work, not just that they exist |
| 6 | Host: Azure for Students VM in West US 2 (DigitalOcean left the Student Pack; region forced by the student policy), NTP offset vs time.google.com reported as an error bar | $0 out of pocket; offset is measured hourly, so the lag caveat becomes a number |
| 7 | healthchecks.io ping every 5 min, `make status`, Docker `restart: unless-stopped` | A silent outage would break the 7-day run |
| 8 | Python 3.12 pinned via uv | 3.14 is too new for some wheels in the Docker image |
| 9 | Checkpoint interview Q&As collected in `docs/interview-prep.md` | One place to study before interviews |

## Resume bullet targets (XYZ)

Every `{slot}` is filled by `bench/render_readme.py` output from `bench/results/*.json`. Nothing is typed by hand. Each stays under ~180 characters.

1. **Pipeline (default):** Built an asyncio pipeline normalizing {N}M trades, quotes and L2 updates from 3 crypto exchanges over a {D}-day live run with 0 silent drops and {p99} ms p99 observed lag
2. **Data quality (default):** Caught {recall}% of {K} injected feed faults across {T} anomaly types with 0 false positives; validated {M}M Kraken book updates against exchange CRC32 checksums
3. **Reliability (alternate, infra-heavy roles):** Replayed {N}M raw messages byte-identical to live output at {X}k msgs/s ({R}x live peak); Parquet cut storage {S}x vs raw JSON; 0 corrupt files across {C} kill -9 tests

## Metric register

| Metric | Produced by | Phase | Bullet slot |
|---|---|---|---|
| Total messages normalized, per venue | `bench_live_run.py` | 5 | 1 {N} |
| Run duration | `bench_live_run.py` | 5 | 1 {D} |
| Silent drops (target 0), queue drops | `bench_live_run.py` + anomalies table | 5 | 1 |
| Observed lag p50/p95/p99 per venue | `bench_live_run.py` | 5 | 1 {p99} |
| NTP offset range during run (error bar) | stats rows | 5 | README lag section |
| Fault-injection recall and false positives on clean stream | `bench_fault_injection.py` | 4 | 2 {recall} {K} {T} |
| Book updates checksum-validated, mismatches, resyncs | `bench_live_run.py` | 5 | 2 {M} |
| Anomalies per 24 h by type and venue, reconnect count | `bench_live_run.py` | 5 | README quality section |
| Replay determinism (pass/fail, rows hashed) | `bench_determinism.py` | 4-5 | 3 {N} |
| Max replay throughput, per-stage breakdown, orjson vs json | `bench_throughput.py` | 4 | 3 {X} {R} |
| Bytes/message: raw JSON, zstd JSONL, Parquet | `bench_storage.py` | 4 | 3 {S} |
| kill -9 runs, corrupt/partial files (target 0), max rows lost | `bench_crash.py` | 4 | 3 {C} |
| Reconnect recovery time p50/p95 | `bench_live_run.py` | 5 | README (first to cut) |

## Schedule

| Date | Phase | Hours |
|---|---|---|
| Nov 14 | Phase 0 | 1 |
| Nov 14-15 | Phase 1 | 3 |
| Nov 15-16 | Phase 1.5, capture goes live | 2 |
| Nov 16-17 | Phase 2 | 3 |
| Nov 18-19 | Phase 3 | 6 |
| Nov 20 | Phase 3.5, full pipeline goes live (7-day clock starts) | 0.5 |
| Nov 20-23 | Phase 4 (during the run) | 5 |
| Nov 22-25 | Phase 5 drafted on the first 48 h | 3 |
| Nov 27 | Final re-render after 7 days | 0.5 |
| | **Total** | **~24** |

## Phases

### Phase 0: Scaffold (~1 h)
- [x] `git init`, `.gitignore` (data/, .env, *.parquet, *.zst)
- [x] `pyproject.toml` with uv, Python 3.12 pinned, dependencies from SPEC section 4, `uv.lock`
- [x] ruff, pytest, pytest-asyncio configured; one trivial test
- [x] `Makefile` targets setup, lint, test (run, replay, report, bench, status added with their commands; see decisions.md)
- [x] `config/feeds.toml` skeleton (venues, symbols, batch sizes, thresholds)
- [x] `.github/workflows/ci.yml` (uv sync, ruff check, pytest, uv cache)
- [x] `docs/decisions.md` and `docs/interview-prep.md` started
- **CHECKPOINT 0:** tests and ruff green locally, 3 interview Q&As

### Phase 1: Venue discovery and capture (~3 h)
- [x] Read current official WS docs for Coinbase Exchange, Kraken v2, Binance.US
- [x] Confirm the ~10 USD pairs listed on all three venues; fix the symbol list in config
- [x] Confirm whether Coinbase `level2` needs auth; confirm Kraken v2 `book` checksum algorithm and depth options
- [x] Capture script: ~10 min of raw messages per venue (trades, BBO, Kraken book)
- [x] Per venue, verify: which IDs are consecutive, timestamp field and precision, heartbeat/ping rules, connection and subscription limits (none documented; 1 connection per venue was enough), whether Kraken `ticker` is good enough for BBO (it isn't monotonic; decision at Checkpoint 1)
- [x] Save trimmed fixtures (< 1 MB total) in `tests/fixtures/`
- [x] Log every finding and every spec mismatch in `docs/decisions.md`
- **CHECKPOINT 1:** per-venue findings table, 3 interview Q&As

### Phase 1.5: Capture-only deploy (~2 h)
Pulls the connector and raw log forward from Phases 2-3.
- [x] `backoff.py` schedule as a pure function with tests (base 1 s, cap 60 s, jitter, reset after 5 min healthy)
- [x] `connector.py`: connect, subscribe, read loop, venue heartbeats, reconnect; `recv_ts` taken right after the socket read
- [x] `rawlog.py`: zstd JSONL, partitioned `raw/venue=/date=/hour=/`, each line holds `recv_ts` and the raw message; hourly file rotation
- [x] Stats row every 60 s with git SHA, message counts, last message age, NTP offset (hourly)
- [x] healthchecks.io ping every 5 min, plus disk above 80% alert
- [x] `Dockerfile`, `docker-compose.yml` (`restart: unless-stopped`, mounted data volume)
- [x] `docs/deploy.md`: Azure for Students VM in West US 2 (B2as_v2, 64 GiB, no card), SSH-only inbound, auto-shutdown off, `make status`
- [x] You create the VM and start capture; confirm the first hour of raw files on the VM
- **CHECKPOINT 1.5:** capture running, `make status` output, 3 interview Q&As

### Phase 2: Models and parsers (~3 h)
- [x] `models.py`: Trade, BBO, BookLevel, Anomaly, Control dataclasses and Arrow schemas (UTC ns int64; Decimal parse then float64; `price_raw` kept)
- [x] Pure `parse(raw, recv_ts)` for coinbase, kraken (trade, BBO, book), binanceus
- [x] `venues/__init__.py`: plain dict of venue name to module
- [x] Fixture tests: trades, BBO, heartbeats, acks, at least one unknown message per venue; Coinbase maker-side inversion test
- **CHECKPOINT 2:** 3 interview Q&As

### Phase 3: Quality, L2 book, writer, metrics (~6 h)
- [x] `quality.py`: trade_id_gap, seq_gap, stale_quote, crossed_book, locked_book, out_of_order, outlier_trade, clock_skew, disconnect, unknown_message_type, queue_drop; one small function each with direct tests; clean streams give zero anomalies
- [x] Sequence state resets after reconnect (no false gap), tested
- [x] `book.py`: Kraken top-10 book from snapshot plus deltas, CRC32 check per update, `book_checksum_mismatch` anomaly, resync from a fresh snapshot; tests on captured fixtures, including a corrupted one
- [x] `writer.py`: batch 5,000 rows or 5 s, `.tmp` then `os.replace()`, zstd Parquet, partitions `table/venue=/symbol=/date=/hour=/`, tables trades, bbo, book_l2, anomalies, stats
- [x] Bounded queue: when full, count the drop and emit `queue_drop`; never block the read loop indefinitely
- [x] Graceful SIGINT/SIGTERM flush, tested
- [x] `metrics.py`: msgs/sec per venue, lag p50/p95/p99, queue depth, reconnects, drops, checksum results
- [x] 1-hour local run; DuckDB sanity summary
- **CHECKPOINT 3:** DuckDB summary of the 1-hour run, 3 interview Q&As

### Phase 3.5: Full pipeline goes live (~0.5 h)
- [x] Redeploy on the same VM (check B2as_v2 CPU credits; resize here if needed); the restart shows up as a real logged disconnect and recovery
- [x] Confirm all tables are being written on the VM; note the start time (7-day clock starts here)

### Phase 4: Replay and benchmarks, built during the run (~5 h)
- [x] `replay.py`: raw JSONL in recorded order with recorded `recv_ts` through the same parse, quality, book and writer path, to a separate output directory
- [x] `bench_determinism.py`: stable sort and content hash per partition, live vs replay; any mismatch gets fixed
- [x] `bench_throughput.py`: median of 5 runs on captured raw data, per-stage breakdown, orjson vs stdlib json
- [x] `bench_storage.py`: bytes/message for raw JSON, zstd JSONL, Parquet, per table
- [x] `bench_fault_injection.py`: inject K known faults (dropped IDs, crossed quotes, timestamp regressions, 5% outlier prints, stale gaps, corrupted book levels) into real raw data; report recall per type and false positives on the untouched stream
- [x] `bench_crash.py`: kill -9 the replay at random points C times; assert 0 partial or corrupt Parquet files and report max rows lost (bounded by the batch window; the raw log covers it)
- [x] All results written to `bench/results/` (latest plus timestamped) with machine info
- **CHECKPOINT 4:** results JSON, 3 interview Q&As

### Phase 5: Results, report, README (~3 h on the first 48 h, re-render after 7 days)
- [x] Pull data back from the VM
- [x] `bench_live_run.py`: duration, messages per venue, sustained msgs/sec, lag p50/p95/p99, NTP offset range, reconnects and recovery time, anomalies per 24 h, drops, checksum totals
- [ ] Determinism on one full live day (first full UTC day is 2026-11-17; run on or after 2026-11-18)
- [x] `feednorm report --since 24h`: messages/min per venue, lag percentiles over time, anomalies timeline, BTC-USD cross-venue mid comparison
- [x] `render_readme.py` fills the benchmark block; README written per SPEC section 11, plus the L2 checksum section and the clock-offset error bar
- [ ] Bullets 1-3 filled from the results JSON (the renderer prints them; a draft until the run passes 48 h on 2026-11-18 05:03 UTC)
- [ ] Add the project to the profile README
- **CHECKPOINT 5:** filled bullets, 3 interview Q&As
- [ ] Nov 27: after 7 days, re-run `bench_live_run.py`, report and `render_readme.py`; refresh the bullets

## Cut order if time slips

1. Reconnect recovery-time metric
2. Report charts beyond messages/min, lag over time and anomalies timeline
3. Binance.US (back to 2 venues)
4. Kraken L2 book

Never cut: raw capture, replay determinism, fault-injection recall, zero silent drops.

## Risks to watch

- Kraken v2 `ticker` may only update on trades; if so, BBO comes from `book` depth 1 or 10.
- Binance.US liquidity is thin, so stale-quote thresholds need to be set per venue and symbol from Phase 1 data.
- Coinbase may disconnect idle or slow consumers; the read loop must never block on disk.
- Disk growth with L2 on a 64 GiB disk: check the daily rate at Checkpoint 1.5 and size the run to fit.
