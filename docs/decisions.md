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

## 2026-11-14: Host on DigitalOcean NYC with chrony on public NTP (superseded 2026-11-15)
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

## 2026-11-14: Phase 1 venue findings (10-minute capture, all venues, 10 symbols)
Evidence: `scripts/analyze_capture.py` on a capture from 08:04 to 08:14 UTC, laptop clock 0.8 ms from time.google.com. No disconnects. 449 msgs/s combined.

| | Coinbase Exchange | Kraken v2 | Binance.US |
|---|---|---|---|
| Messages/s (10 symbols) | 49 | 367 (198 ticker, 166 book on 3 pairs) | 33 |
| Trade ID | `trade_id` +1 per product, 0 gaps in 11,684 steps | `trade_id` +1 per pair, 0 gaps in 2,393 steps | `t` +1 per symbol, 0 gaps in 232 steps |
| Sequence | `sequence` per product jumps on every match (other channels share it); ticker reuses its match's sequence. Unusable for gaps on a subset of channels, as the spec said | none on trade/ticker; book has a checksum instead | bookTicker `u` jumps (book update ID, only top-of-book changes are sent) but never decreases |
| Exchange timestamp | RFC3339, 6 fractional digits, monotonic per product | RFC3339, 6 digits; trade and book monotonic; **ticker goes backwards in 11.7% of updates** (p50 1.2 ms, p99 2.7 s, max 27 s) | trade `T` and `E` in epoch ms; **bookTicker has no timestamp** |
| BBO source | `ticker` fires once per match (11,704 vs 11,694), so BBO only refreshes on trades | `ticker` with `event_trigger=bbo` (default is per trade) | `bookTicker` on every top-of-book change |
| Aggressor side | `side` is the maker side; invert it (5,869 sell / 5,835 buy) | `side` is the taker side | `m` = buyer is maker, so `m=true` means a sell aggressor |
| Heartbeat | `heartbeat` channel, 1/s per product, max gap 1.25 s; `last_trade_id` matched the last received match all 6,000 times | `heartbeat` about 1/s when quiet, max gap 1.36 s | server ping every 20 s, pong within 1 min (websockets answers automatically) |
| Subscribe | one message, all channels and products; must arrive within 5 s of connect | one message per channel; one ack per symbol | one `SUBSCRIBE` with a stream list |
| Observed lag p50/p99 (laptop) | 14 / 193 ms | trade 65 / 201, book 67 / 205, ticker 61 / 1,431 ms | trade 80 / 172 ms |
| Error message | `{"type":"error","reason":...}` | ack with `success:false` and `error` | `{"error":{"code","msg"},"id"}` |

Consequences for the design:
- **Trade gap detection** uses trade IDs on all three venues. Coinbase heartbeat `last_trade_id` also catches missed trades on quiet products, where no next trade arrives to reveal the gap.
- **Out-of-order check** uses exchange timestamps for Coinbase and for Kraken trade/book, and `u` for Binance.US bookTicker.
- **Lag** is reported for streams with an exchange timestamp only. Binance.US BBO lag can't be measured.
- **Stale quote** on Coinbase effectively measures trade inactivity, because its ticker only fires on trades.

## 2026-11-14: Symbols
- **Decision:** BTC, ETH, SOL, XRP, ADA, DOGE, LINK, SUI, XLM, AVAX against USD.
- **Alternatives:** LTC (on all three, but 20 trades/day on Binance.US); USDT pairs on Binance.US (more liquid there, but they aren't USD).
- **Why:** 44 USD pairs are online on all three venues. These are the 10 with the most Binance.US activity, the thinnest venue. Kraken REST names BTC and DOGE `XBT`/`XDG`, but WS v2 accepts `BTC/USD` and `DOGE/USD` (all 30 acks succeeded).

## 2026-11-14: Kraken book checksum uses fixed-point formatting at instrument precision
- **Decision:** format each price and qty as fixed-point with the pair's `price_precision`/`qty_precision` from the `instrument` channel before building the CRC32 string. Production subscribes to `instrument`.
- **Alternatives:** parse with `Decimal` and use `str()`, as Kraken's guide example does.
- **Why:** Kraken's JSON numbers are already padded to full precision, but `str(Decimal("0.00000060"))` is `6.0E-7`. Python switches to scientific notation below 1e-6, and tiny BTC sizes are common. Measured on 99,358 book messages: fixed-point formatting matched 100%, while `str(Decimal)` failed 3,429 checksums (3.5%), traced to 120 sub-1e-6 sizes. Fixed-point formatting also works on floats, so the parser isn't tied to `Decimal`.

## 2026-11-14: Raw log stores message text verbatim
- **Decision:** each raw line is `{"recv_ts": <ns>, "raw": "<exact text from the socket>"}`.
- **Alternatives:** store the parsed object.
- **Why:** Kraken sends prices as JSON numbers, so re-serializing a parsed object can change their text, and replay could then differ from live. Storing the text keeps replay exact.

## 2026-11-14: `subscribe_messages()` returns a list
- **Decision:** each venue module exposes `subscribe_messages(venue_cfg, symbols) -> list[dict]` and `venue_symbol(symbol)`.
- **Alternatives:** SPEC's single `subscribe_message()`.
- **Why:** Kraken v2 needs one subscribe per channel.

## 2026-11-14: Clocks and data volume
- `time.time_ns()` has microsecond resolution on macOS (the last 3 digits are always 0); Linux gives full nanoseconds. The int64 ns schema is unchanged.
- Raw capture is 13.0 GB/day uncompressed and 0.98 GB/day with zstd level 3 (8-15x). 17 days of raw data is about 17 GB, which fits a 50 GB droplet with Parquet beside it.

## 2026-11-14: Kraken BBO from the book, not the ticker
- **Decision:** subscribe to Kraken `book` at depth 10 for all 10 pairs and take BBO from the top level. Drop `ticker`. Subscribe to `instrument` for checksum precisions.
- **Alternatives:** `ticker` with `event_trigger=bbo` for all pairs plus `book` for BTC/ETH/SOL only.
- **Why:** ticker timestamps went backwards in 11.7% of updates (up to 27 s), while book timestamps never did, and every book update can be verified against Kraken's CRC32. The checksum metric now covers all 10 pairs.

## 2026-11-14: Coinbase BBO stays on `ticker`
- **Decision:** keep `ticker`, labeled "BBO at trade time" in the schema docs and the report.
- **Alternatives:** public `level2_batch` (50 ms batches) with a locally built book.
- **Why:** a second book build with no checksum to verify it doubles the L2 scope for little resume value. Consequence: Coinbase stale-quote alerts mean "no trades" rather than "no quote changes", and crossed-book checks only sample at trade time.
- Verified with a 3-minute capture on the final subscription: all 30 Kraken subscribes succeeded, 110,851 of 110,851 book checksums matched across all 10 pairs, 0 book timestamp regressions. Combined rate about 720 msgs/s (Kraken 620, Coinbase 77, Binance.US 25), so about 62M messages and 1.7 GB of zstd raw log per day. 17 days is about 29 GB, still inside a 50 GB droplet; Checkpoint 1.5 re-checks this on the VM.

## 2026-11-14: Raw log durability: one zstd frame per second, new file per process
- **Decision:** the raw writer ends a zstd frame (with a content checksum) and fsyncs every second, rotates hourly by `recv_ts` in UTC, and never appends to an existing file. The reader keeps every complete line before a bad final frame and logs a warning with the file name.
- **Alternatives:** one zstd stream per hour (a crash corrupts the whole open hour); one small file per minute renamed into place (up to 60 s lost on a crash, and many tiny files).
- **Why:** a hard kill loses at most one second, and the bound is testable. Frame overhead at 1 s is small (~700 messages per frame). Phase 4's kill -9 benchmark measures the real loss.

## 2026-11-14: Reconnect backoff uses equal jitter
- **Decision:** delay = step/2 + u·step/2 with step = min(cap, base·2^(n-1)); reset to attempt 1 after a connection lasts 5 minutes.
- **Alternatives:** full jitter (u·step), no jitter.
- **Why:** full jitter can retry instantly against a venue that just dropped everyone; no jitter retries all venues in lockstep after a local network blip.

## 2026-11-14: Silence timeout per venue
- **Decision:** reconnect after 30 s with no message on Coinbase and Kraken, 120 s on Binance.US.
- **Alternatives:** one global value; no app-level timeout (rely on protocol pings).
- **Why:** protocol pings catch dead TCP but not a feed that stops on an open socket. Coinbase and Kraken heartbeat every second (Phase 1 max gap 1.0 s); Binance.US has no heartbeat and reached 2.9 s in a busy hour.

## 2026-11-14: Stats rows are JSON lines until Phase 3
- **Decision:** capture-only stats go to `stats/date=/<start_ts>.jsonl`, one row per venue per 60 s, each with the git SHA, NTP offset and disk use. The interval is measured, not assumed.
- **Alternatives:** write the Parquet stats table now.
- **Why:** the Parquet writer is Phase 3; JSON lines are enough for `feednorm status` and the health check, and Phase 3 can load them.

## 2026-11-14: Deploy by rsync and a build on the droplet
- **Decision:** `make deploy` rsyncs the working tree (never `data/`, `.env` or `.git`) and runs `docker compose up -d --build` on the droplet, with the laptop's git SHA (plus `-dirty`) as a build arg. The container runs as uid 1000, not root.
- **Alternatives:** push to GitHub and clone on the droplet; push an image to a registry.
- **Why:** the run must start before the GitHub repo exists, and a registry is one more account for no benefit at this scale.

## 2026-11-14: Phase 1.5 smoke results
- Laptop, 60 s live (19:00 UTC): Coinbase 104, Kraken 910, Binance.US 42 msgs/s. Rotated across the 19:00 hour boundary; all three raw logs read back cleanly and end with a `shutdown` event.
- Same image in Docker: exit code 0 on `docker stop`, shutdown under 1 s after capping the websockets close handshake at 2 s (the 10 s default was waiting on the venues). The Docker Desktop VM clock was 22 ms off, a reminder of why the offset is logged.

## 2026-11-15: Host on Azure for Students instead of DigitalOcean
- **Decision:** a Standard_B2s VM (2 vCPU, 4 GiB, 64 GiB Standard SSD) in East US on the $100 Azure for Students credit. The admin user is `deploy` so it is uid 1000 and owns the data directory. chrony stays on the Hyper-V host clock; the hourly ntplib offset against time.google.com is still the error bar.
- **Alternatives:** pay DigitalOcean directly (~$7 for the run, on a card); the Azure free account ($200, but a card and a 30-day expiry that could stop the VM mid-project); B1ms (1 vCPU, 2 GiB, 20% CPU baseline).
- **Why:** DigitalOcean left the GitHub Student Pack after July 31, 2026, so the planned credit no longer exists. Azure for Students needs no card and lasts 12 months, and ~$25 for the run uses a quarter of it. B2s over B1ms because the full pipeline in Phase 3.5 may outrun a 20% baseline; CPU credits are checked then, and a resize can ride on that planned redeploy. Measuring the offset against an independent server matters more than which server chrony follows.
- `make` remote targets now take `HOST=user@host` instead of `DROPLET=`.

## 2026-11-15: Azure region and size are West US 2 and Standard_B2as_v2
- **Decision:** the VM runs in West US 2 on Standard_B2as_v2 (2 vCPU, 8 GiB, $0.0752/hour, about $38 for 17 days with disk and IP). SSH is open only to the laptop's IP; password and root login are off.
- **Alternatives:** East US (closest to the venues) and Canada Central.
- **Why:** the Azure for Students region policy allows only Belgium Central, Canada Central, West US, France Central and West US 2, and only West US 2 offered any 2 vCPU size to this subscription. East US was refused at Create with `RequestDisallowedByAzure`. West US 2 adds roughly 60-70 ms of network path to the Virginia-hosted venues, so observed lag is reported with the region named; it shifts the level of the lag distribution, not its gaps or tails. Clock on the VM at setup: chrony on PHC0, offset about 5 us.

## 2026-11-16: Checkpoint 1.5 on the VM
- Capture started 2026-11-15 18:41 UTC (git a720dec) after three restarts between 18:30 and 18:41 while setting up health pings; each is logged as a shutdown and reconnect.
- Hour 19 UTC read back from the VM: Coinbase 361,926, Kraken 2,532,485, Binance.US 98,975 messages, each a single file spanning 60.0 minutes with no bad frames. Largest gap between messages 1.34 s, 1.27 s and 4.85 s.
- First 7.8 h: 0 reconnects on any venue, NTP offset against time.google.com between -0.5 and +0.3 ms.
- Raw log rate on the VM is about 2.6 GB/day (hours 20-01 UTC), above the 1.7 GB/day laptop estimate because Kraken's book rate rose into the US evening and Asia open. 12 days to the end of Phase 4 is about 31 GB of the 61 GB disk. Re-check at Phase 3.5; Azure disks can be grown in place if needed.
- First healthchecks.io ping 18:46 UTC. A placeholder `HC_PING_URL` would have crashed the service at its first health check (urlopen raises ValueError, which the ping only caught for network errors); it is now rejected at startup.

## 2026-11-16: Parse prices with float(), not Decimal then float
- **Decision:** `parse()` calls `float()` on the venue's price and size strings and keeps the original price text in `price_raw`.
- **Alternatives:** SPEC's `Decimal(s)` first, then `float()`.
- **Why:** Python's `float()` on a decimal string is already correctly rounded, so `float(Decimal(s)) == float(s)` for every input; the Decimal step changes no value and costs time. `test_float_parse_equals_decimal_then_float_on_every_price_and_size` checks this on every price and size string in the Coinbase and Binance.US fixtures. Decimal still matters where formatting matters (the Kraken checksum), which is why that path formats at instrument precision instead.

## 2026-11-16: Kraken `price_raw` is the shortest float repr
- **Decision:** Kraken trade `price_raw` is `repr(price)`.
- **Alternatives:** recover the literal text from the raw message (a second JSON parser that keeps number text, or a regex over the raw string).
- **Why:** Kraken sends JSON numbers, so the text is gone after `orjson.loads`. Its prices have at most 15 significant digits, so `repr` of the float is the same decimal number with trailing zeros dropped (`1895.80` becomes `1895.8`). A test compares `Decimal(repr)` with `Decimal(literal)` for every trade price in the Kraken fixture. The raw log keeps the exact text anyway.

## 2026-11-16: Coinbase `last_match` is a control message, not a trade row
- **Decision:** `last_match` becomes `Control(kind="last_trade")` with its `trade_id`; it seeds the trade-ID gap check.
- **Alternatives:** write it as a trade.
- **Why:** Coinbase sends it on every subscribe, so after a reconnect it repeats a trade that may already be stored, and its lag would be minutes, not milliseconds. Heartbeat `last_trade_id` uses the same Control path.

## 2026-11-16: Records and schemas
- `BBO.exchange_ts` is nullable because Binance.US bookTicker has no timestamp; its `u` goes in `venue_seq` and orders updates instead.
- Kraken book messages become `BookUpdate` records (snapshot flag, bid and ask levels, checksum), stored one row per message with list-of-struct level columns. One row per message keeps a replay able to rebuild the book and re-verify every checksum from Parquet alone. Building the book and the Kraken BBO from it is stateful, so it happens after `parse()` (Phase 3).
- `parse()` takes the decoded message dict, so JSON decoding is timed and handled once in the pipeline. A message of a known type with a missing or malformed field raises `KeyError`, `ValueError` or `TypeError`; Phase 3 catches exactly those per message and records them rather than stopping the feed.
- Kraken `instrument` updates list only the pairs that changed (7 in hour 19, none for our pairs), so the precision map is merged, not replaced. Kraken `status` arrives every 10 s.

## 2026-11-16: Parsers checked against a live hour
- `scripts/parse_check.py` on hour 19 UTC from the VM: Coinbase 361,926, Kraken 2,532,485 and Binance.US 98,975 messages, all parsed with 0 unknown types and 0 errors. Coinbase produced exactly one BBO per trade (162,963 each), confirming its ticker fires per match. Parse alone runs at about 300k-460k msgs/s on one laptop core, so parsing isn't the bottleneck at a live peak near 1,100 msgs/s. Phase 4 benchmarks the whole pipeline properly.
