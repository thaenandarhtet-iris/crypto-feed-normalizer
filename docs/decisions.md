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

## 2026-11-16: One Parquet file per table, venue, symbol and hour
- **Decision:** rows go into an open file per (table, venue, symbol, UTC hour) as zstd row groups of 5,000 rows; the file is written as a hidden `.tmp` and renamed into place with `os.replace()` when its hour closes (when the venue moves past it, on a 60 s timer, or at shutdown). `batch_seconds` is gone from config.
- **Alternatives:** SPEC's new file per batch of 5,000 rows or 5 s.
- **Why:** about 40 partitions are active at once (10 symbols, 3 venues, trades/bbo/book), so a file per 5 s batch makes roughly 30,000 small files an hour and 5M over the run, which slows DuckDB scans and wastes compression on tiny files. Hourly files keep the same guarantee that a reader never sees a partial file. The cost: a crash loses the unclosed hour's Parquet, but the raw log still has every message (at most 1 s lost) and replay rebuilds that hour exactly, so nothing is lost for good.

## 2026-11-16: No seq_gap check
- **Decision:** `seq_gap` is not emitted. Trade gaps use trade IDs; book integrity uses the Kraken checksum; Binance.US `u` is checked for going backwards (`out_of_order`), not for jumps.
- **Why:** Phase 1 found no consecutive sequence number on any subscribed channel: Coinbase `sequence` is shared across channels, Binance.US `u` skips by design (only top-of-book changes are sent), Kraken v2 has none. A gap check on them would fire on every message.

## 2026-11-16: Anomaly types added to SPEC's list
- `book_checksum_mismatch` (error): the rebuilt Kraken book disagrees with Kraken's CRC32. The pair stops producing BBOs and is resubscribed for a fresh snapshot.
- `parse_error` (error): JSON that doesn't decode, or a known message type with a missing or malformed field. Recorded with the first 300 characters, then skipped.
- `venue_error` (error): the venue itself sent an error, such as a rejected subscription.
- Severity is fixed per type in `quality.SEVERITY`.

## 2026-11-16: How episodes and disconnects become rows
- **Crossed and locked books, stale quotes:** one row per episode, written when it ends, with `start_ts`, `end_ts` and the number of updates, instead of one row per quote. A disconnect or shutdown closes open episodes with `end_ts` null.
- **Stale quote** is measured on the next BBO (or at disconnect, up to the venue's last message), so a feed that goes completely silent is one `disconnect`, not ten stale quotes.
- **Disconnect:** starts at the last message before the drop and ends at the first message after reconnecting. A shutdown is also a `disconnect` (reason `shutdown`, `end_ts` null); the live-run summary pairs it with the next process's first message.
- **State resets:** a disconnect resets trade-ID, ordering, staleness and book state, so missed trades show up once, as the disconnect. A `connected` event with `attempt=0` marks a new process and resets everything, so replay matches live even after a crash with no shutdown event.
- **Determinism:** no check reads the clock. Every time comes from `recv_ts` or the message, and JSON details are written with sorted keys. `queue_drop` is the only live-only anomaly.

## 2026-11-16: Stale-quote thresholds tuned per venue
- **Decision:** Kraken 15 s for BTC, ETH and SOL and 60 s for other pairs; Binance.US 300 s; Coinbase not checked. One config table per venue; a venue without one isn't checked.
- **Alternatives:** SPEC's 10 s for BTC/ETH and 30 s for SOL on every venue.
- **Why:** measured on 2.4 h of live BBOs (2026-11-15 18:30-21:00 UTC), the longest gap between Kraken BBO changes was 5.2 s (BTC), 6.8 s (ETH) and 6.7 s (SOL), and up to 30 s on thin pairs (XLM). Binance.US bookTicker only sends changes, and quiet books went up to 131 s (AVAX) and 41 s (BTC) without one; SPEC's thresholds raised 373 stale quotes in 2.4 h there, all normal quiet. Thresholds are about twice the longest gap seen, so a stale quote means something abnormal. With them, the same 2.4 h gives 0 stale quotes. Re-check on the 7-day data, since nights may be quieter.
- **Outliers kept at 1%:** the same 2.4 h raised 16 outlier trades, all real: one Coinbase ADA order walked the book 1.1% in a single matching event (11 fills), and Binance.US AVAX printed 1.2% through a thin book (5 trades).

## 2026-11-16: Replay of the first 2.4 live hours through the pipeline
- 6,308,785 Kraken book updates rebuilt and checked against Kraken's CRC32: 6,308,785 matched, 0 mismatches, 0 unchecked, across 3 process restarts.
- Coinbase 585,950 trades and 585,990 BBOs; Kraken 32,074 trades; Binance.US 3,608 trades and 217,917 BBOs.
- Anomalies after tuning: 3 disconnects per venue (the setup restarts), 16 outlier trades; no trade-ID gaps, crossed books, ordering problems or clock skew.

## 2026-11-16: Checkpoint 3 local run (1 hour, laptop on home Wi-Fi)
- 02:59:53-04:01:52 UTC, git 606dc76, stopped with SIGINT. Exit clean: 189 Parquet files, 0 leftover `.tmp`, 0 warnings beyond the disabled health ping.
- Rows: Kraken 3,426,528 book updates (3,426,528 checksums matched, 0 mismatched, 0 unchecked), 1,028,304 BBOs and 12,010 trades; Coinbase 78,372 trades and 78,382 BBOs; Binance.US 2,471 trades and 136,943 BBOs. 0 queue drops, 0 reconnects.
- From the Parquet rows alone: 0 duplicate and 0 missing trade IDs on every venue, 0 crossed or locked BBOs. Anomalies: 1 disconnect per venue, the shutdown.
- BTC-USD mids agreed across the three venues within a median 2.45 bps (max 4.61 bps) over 63 one-minute buckets.
- Observed lag p50/p99 from home Wi-Fi: Coinbase trade 24.6/160.8 ms, Kraken trade 80.5/267.0 ms and BBO 70.2/237.1 ms, Binance.US trade 85.8/177.4 ms. Not comparable to the VM numbers. The laptop's NTP offset moved from -1.8 to -37.2 ms during the hour, a live example of why the offset is logged.
- About 10% of one laptop core and 105 MB RSS at about 1,070 msgs/s.
- Disk for the hour: raw zstd 98.8 MB, book Parquet 70.7 MB, BBO 19.7 MB, trades 2.4 MB.
- Replaying the hour's raw log through the same pipeline reproduced all four tables (4.76M rows) exactly, compared by row count and an order-independent hash of every row. Phase 4 turns this into the determinism benchmark.

## 2026-11-16: Phase 3.5, full pipeline live on the VM
- Redeployed at 05:03:35 UTC (git 611e311). **The 7-day run starts here and ends 2026-11-23 05:03 UTC.** The capture-only stage before it (2026-11-15 18:41 to 2026-11-16 05:03, 10.4 h, about 37M raw messages, 0 reconnects) stays in the raw log and can be replayed into Parquet.
- First full minute on the VM: Kraken 951 msgs/s, 164,081 of 164,081 book checksums matched, 0 drops, 0 anomalies, queue depth 0. Observed lag p50/p99: Coinbase trade 51.7/166.8 ms, Kraken trade 85.4/143.6 ms and book 81.5/171.8 ms, Binance.US trade 51.6/58.4 ms (15 trades).
- CPU: about 20% of one vCPU averaged over 10 samples (range 9-33%), up from about 11% capture-only; memory 83 MB. That is about 10% of the VM's two vCPUs. The VM's **CPU Credits Remaining** metric in the Azure portal shows whether this stays under the burstable baseline; if credits trend down, resize to a non-burstable size (a restart, logged as a disconnect).
- CPU Credits Remaining (Azure portal, read off the chart): about 345 at 01:30 UTC rising steadily to about 505 by 04:50 UTC, so roughly +45 credits/h during capture-only. The full-pipeline slope is checked once the metric covers the hours after 05:03 UTC.
- Disk: Parquet adds about 95 MB/h (local run: book 71 MB, BBO 20 MB, trades 2 MB) to the 2.6 GB/day raw log, about 4.9 GB/day in all. 7 days is about 35 GB on top of 6 GB used, about 67% of the 61 GB disk, under the 80% alert.
- First closed hour on the VM (05:03-06:00 UTC), read back on the laptop: 69 Parquet files (trades 29, BBO 30, book 10), 0 leftover `.tmp`. Kraken 2,999,312 book updates and 885,850 BBOs; Coinbase 71,866 trades; Binance.US 1,653 trades and 122,262 BBOs. 0 missing or duplicate trade IDs, 0 crossed or locked BBOs, 0 anomalies, 0 drops. BTC-USD mids agreed across venues within a median 2.91 bps (max 9.13). Lag p50/p99 from West US 2: Coinbase trade 57.8/346.1 ms, Kraken trade 90.3/380.3 ms, Binance.US trade 52.3/106.1 ms; NTP offset 0.006 ms.

## 2026-11-16: Benchmark data and method (Phase 4)
- **Sample:** VM raw log for 2026-11-16 hour 05 UTC (3,575,805 messages), plus the VM's live Parquet for the same hour, in `data/sample` (`make bench`, `BENCH_DATA`). It contains the 05:03:35 process start, so Kraken books start from snapshots and are verified from the first update. Benchmarks run on the laptop (Apple M4); results record the machine and the git commit, and `bench/results/history/` keeps every run.
- **Determinism** compares each (table, venue, symbol, hour) partition by row count and an MD5 over the sorted row hashes, so file layout and write order don't matter. Only time from the live process start is compared, because replay also turns the capture-only raw data before it into rows the live run never made. Hour 05: 4,164,456 rows in 69 partitions, identical.
- **Throughput** loads 15 minutes from the process start into memory (794,365 messages, 158 MB of JSON), then times each stage on its own, median of 5 runs after a warm-up. Stage loops discard results like the pipeline does; keeping them in lists first made the book stage look negative because of the GC cost.
- **Fault injection** injects into the same raw data and replays once per fault type; an injection counts only if the expected anomaly fires for that exact message. First version moved trade timestamps back a fixed 5 s, which isn't a regression on quiet pairs (3 misses had previous trades 6.8-14.4 s earlier); the injection now goes 1 s before the previous trade, so every injected fault is real. A near-miss control (0.5% prints against the 1% threshold) checks the checks don't over-fire. Book corruption is one per Kraken pair, since a replay can't request the fresh snapshot the live service would.
- **Crash** uses the 2026-11-15 hours 18-20 raw data (2.4 h), so hours close during the run and kills land both before and after closes.

## 2026-11-16: Cache the Kraken checksum text per level
- **Decision:** each book side keeps price -> (qty, checksum text), and a level is printed again only when its qty changes; the cache is cleared when instrument precision changes and trimmed when it grows past 4x depth.
- **Why:** profiling the replay showed `_digits` (printing 40 numbers for every update) took 3.0 s of 6.0 s; most updates change one or two levels. Full-pipeline throughput on the same 15-minute sample went from 58,846 to 112,771 msgs/s (book and quality stage 12.48 to 4.55 us/msg). A replay of the first live hour with the new code still matches the live output (made by the old code) exactly, and a test compares the cached checksum with a fresh book's after level changes and a precision change.

## 2026-11-16: Phase 4 results (bench/results/, laptop Apple M4)
- **Determinism** (git 66457e6): replay of the VM's hour 05 equals the live Parquet for every partition, 4,164,456 rows in 69 partitions.
- **Throughput** (66457e6): 114,734 msgs/s through the full pipeline including Parquet writes (106,404 counting raw-file reads), on 794,365 messages, median of 5. Per message: read 0.68 us, JSON decode 0.34, parse 1.60, book and quality 4.54, write 2.23. orjson decodes 3.03x faster than stdlib json on the same messages, which is why it's a dependency.
- **Storage** (66457e6): 3,575,805 messages; raw JSON 199.1 B/msg, zstd raw log 27.8 B/msg (7.17x smaller; includes the recv_ts wrapper), Parquet over all tables 25.4 B/msg (7.85x smaller). Book 21.7 B/row, BBO 16.6, trades 24.6.
- **Fault injection** (66457e6, seed 11): 420 of 420 injected faults caught across 6 types on 1,743,183 real messages, 0 false positives; 100 near-miss prints raised nothing. The 30 minutes had no real anomalies in the clean replay. Injections follow the data's trade mix, so Coinbase carries most of the trade faults (91 of 100 dropped trades).
- **Crash** (25e724b; `bench_crash.py` unchanged since, committed in the next commit): 20 runs, 19 killed with SIGKILL mid-replay at random points (one finished first). 0 corrupt files and 0 partial or wrong partitions: every visible partition matched the uninterrupted replay exactly. What a kill loses is the hours not yet closed (up to all 9.3M rows when killed in the first seconds), left as hidden `.tmp` files that readers ignore and a replay rebuilds. In the live service, the raw log is the durable copy and a kill loses at most its last second (`test_rawlog`).

## 2026-11-16: First live outage, 06:58 UTC
- All three venues stopped delivering at 06:58:10.8 UTC within 0.2 s of each other, and every connection then closed without a close frame (code None), so the cause was on the VM's network path, not an exchange.
- Recorded as one `disconnect` per venue with exact gaps: Coinbase 7.09 s and Binance.US 7.04 s (dead connection noticed after about 5.7 s, reconnected about 1.3 s later), Kraken 29.49 s (noticed after 27.9 s, reconnected in 1.6 s). Kraken books rebuilt from fresh snapshots; 0 checksum mismatches since.
- **Finding:** detection time, not reconnecting, made up most of each outage. Dead TCP is caught by websockets' keepalive pings (20 s interval, 20 s timeout) or the 30 s silence timeout, whichever fires first. Kraken and Coinbase send heartbeats every second (longest Phase 1 gap 1.36 s), so a 5 s silence timeout for them would have ended Kraken's outage after about 7 s instead of 29.5 s. Not changed mid-run, because a redeploy is itself a gap; candidate for the next planned restart. Binance.US keeps 120 s, since it has no heartbeat.

## 2026-11-16: Silence timeout 30 s -> 5 s for Kraken and Coinbase
- **Decision:** the shared `[reconnect] silence_timeout_s` is now 5 s; Binance.US keeps its 120 s override.
- **Why:** the 06:58 outage showed detection, not reconnecting, was most of the gap. Both venues heartbeat every second and their longest Phase 1 gap was 1.36 s, so 5 s leaves more than 3x margin while cutting a Kraken-style outage from about 29.5 s to about 7 s.
- **Cost:** one restart of the 7-day run to deploy it, recorded like any other restart: a `disconnect` with reason `shutdown`, then a new process (`connected attempt=0`). The 7-day end time is unchanged.
- **CPU credits** on the B2as_v2, full pipeline, 06:30-08:30 UTC: rising about 35 per hour (550 to 620), so the pipeline runs under the VM's baseline and no resize is needed.

## 2026-11-16: Phase 5 tooling built before the run reaches 48 h
- **Decision:** `bench_live_run.py`, `feednorm report` and `render_readme.py` were written and tested on the first 3.5 h of the full-pipeline run. Any live-run result under 48 h is saved with `complete: false`, and the README block and the bullets are rendered with a DRAFT label.
- **Alternatives:** wait until 2026-11-18 to write anything; render the short run without a label.
- **Why:** SPEC wants README numbers from a 48+ hour run. Building early means the final numbers are a re-run of three commands, and the label means a half-finished run can't be mistaken for the result.
- **The run window** starts at the first stats row with pipeline fields, so the capture-only stage (raw logs, no tables) is left out. Socket message counts, drops and checksum totals come from stats rows (counters restart with each process, so the last row of every process is added up); row counts, lag and anomalies come from Parquet.
- **Lag percentiles** are exact nearest-rank quantiles over every row in the window (`quantile_disc`), not an average of the per-minute percentiles in the stats rows, which would not be a percentile of anything.
- **Restarts are reported apart from unplanned disconnects.** A deploy is a `disconnect` with reason `shutdown`; counting it in recovery time would blur what the venues and the network did with what I did.
- **Report window** ends at the newest stats row, not the wall clock, so a report over pulled data is reproducible.
- **Charts:** one panel per venue with its own scale where rates differ 20x; never two scales on one axis. Venue colours are fixed (Okabe-Ito, distinct under colour-blindness).
- **Finding:** in the first 3.5 h the Binance.US BTC-USD mid sat about 2 bps above Coinbase and Kraken (1-minute medians), consistently, not as noise. To check on the full run.
- **Resume bullets** are printed by `render_readme.py`, not stored in the repo.

## 2026-12-02: The run outlived its disk, and the reported window
- **What happened:** the service was meant to run 7 days and kept going. It filled the VM's disk on 2026-11-29 at 12:31 UTC, about 13 days in, and from then on crash-looped on `OSError: [Errno 28] No space left` when appending a stats row. Stopped with `docker compose stop` on 2026-12-02; nothing on the VM was deleted.
- **The projection was right, the plan wasn't:** disk use at the 7-day mark was 59.2% (the Phase 3 estimate was about 67%). Nothing stopped the run at 7 days, and raw logs plus Parquet grow about 4 to 5 GB a day.
- **Lessons:** a long run needs an end (a stop time in the service, or a retention job that deletes old raw hours once they are replayed and checked), not just a disk alert. Restart-on-failure turns a full disk into a crash loop rather than a clean stop.
- **Decision:** report the planned window, 2026-11-16 05:03:35 to 2026-11-23 05:03:35 UTC (167.99 h), via `--until` on `bench_live_run.py` and `feednorm report`. Same code version throughout (one planned restart at 08:29 on day 1), and it's the window the plan committed to before seeing the data. The later days are left out rather than cherry-picked in or out.
- **Pulled to the laptop:** Parquet tables and stats for Nov 16 to 23, raw logs for Nov 16 and 17 only (enough to replay the first full day). About 21 GB.

## 2026-12-02: Phase 5 results, 7-day live run
- **Volume:** 569,317,991 messages (941/s sustained, 3,466/s peak minute) normalized into 700,154,040 rows. Kraken's L2 book is 495M of those rows.
- **Drops:** 0 rows dropped by the writer queue, 0 unreported. Disk peaked at 59.2%.
- **Kraken checksums:** 494,779,510 book updates matched the exchange CRC32, 0 mismatches over the week.
- **Observed trade lag p50 / p95 / p99:** Coinbase 58.4 / 175.4 / 326.7 ms, Kraken 95.9 / 252.5 / 707.6 ms, Binance.US 52 / 61 / 95.9 ms. VM NTP offset -1.393 to 1.706 ms over 164 samples, so the offset is noise next to these numbers.
- **Disconnects** (unplanned; recovery p50 / p95 / max): Coinbase 15 (1.55 / 8.42 / 8.42 s), Kraken 35 (1.19 / 8.15 / 29.49 s), Binance.US 5 (7.97 / 8.93 / 8.93 s). All but 4 were the socket closing under us (exchange or network); the other 4 were our 5 s silence timeout. After the timeout change on day 1, no reconnect took longer than 8.9 s.
- **Kraken froze, connection alive:** 2026-11-17 08:01 to about 08:08 UTC, all 10 Kraken pairs' quotes stopped changing for 5 to 7 minutes. Kraken kept sending its 1-per-second heartbeat and nothing else. No disconnect, so only `stale_quote` saw it. This is the case for having both checks.
- **Kraken skipped trades:** 2026-11-17 15:45:15 UTC, trade IDs jumped on 7 pairs at once, 101 trades missing (62 on BTC-USD), 30 s after BTC/ETH/SOL quotes froze. No disconnect on our side. The live feed can't resend them; the anomaly rows name the exact IDs.
- **Binance.US outliers:** 336 trades over 1% from the venue's own mid (48 a day), all of them on AVAX-USD, the thinnest book in the set. Real prints, not bad data; a per-symbol threshold would be the fix if they were noise for a user.
- **Finding confirmed:** Binance.US's BTC-USD mid sat above the 3-venue median in 93% of minutes, by a median 1.75 bps (Coinbase -0.27, Kraken 0.0), over 10,071 minutes with quotes from all three.
- **Report chart:** lag is on a log axis; one 17 s Kraken p99 spike made the p50 lines unreadable on a linear one.
