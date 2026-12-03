# Interview prep

Three questions per checkpoint, with short answers I should be able to give without notes.

## Phase 0: Scaffold

**Q: Why capture raw messages at all if you normalize them anyway?**
Normalization code changes and has bugs. With every raw message stored alongside its receive timestamp, I can fix a parser or a quality check and rebuild every table exactly, instead of losing the history the bug touched. It's also what makes the live vs replay determinism check possible.

**Q: Why pin Python and commit `uv.lock`?**
So my laptop, CI and the Docker image on the VM run the same interpreter and the same dependency versions. If a benchmark or determinism check differs between machines, a library version shouldn't be one of the explanations.

**Q: Why does CI never touch the network?**
Exchange feeds are live and non-deterministic, and exchanges can rate-limit or geo-block CI runners. Tests run on small real messages captured once and saved as fixtures, so a CI failure means my code changed, not the market or the exchange's mood.

## Phase 1: Venue discovery

**Q: Coinbase's sequence number jumps on almost every message you receive. How do you know you didn't drop anything?**
The sequence is per product across all channels, including ones I don't subscribe to, so a jump is normal. Trade IDs are a separate counter that I measured going up by exactly 1 per product (0 gaps in 11,684 steps), so gaps are detected on `trade_id`. For quiet products, where no next trade arrives to reveal a gap, the 1/s heartbeat carries `last_trade_id`. In the capture it matched the last match I'd received every time (6,000 of 6,000), so a mismatch there means a missed trade.

**Q: Your Kraken book checksum failed on 3.5% of updates at first. What was wrong?**
Not the book. I parsed numbers with `Decimal` and built the checksum string with `str()`, and Python prints `Decimal("0.00000060")` as `6.0E-7`. Tiny BTC sizes are common, so 120 such sizes broke 3,429 checksums. Formatting as fixed-point with the pair's precision from Kraken's `instrument` channel matched 100% of 99,358 messages. The lesson: when a checksum fails, check your own serialization before blaming the feed.

**Q: Kraken's ticker timestamps go backwards in about 12% of updates. What do you do with that?**
First, measure it: median regression 1.2 ms, but p99 2.7 s and max 27 s, and nearly all regressed messages carry a changed BBO, so they aren't stale duplicates. The `book` channel had zero regressions and is checksummed, so it's the more trustworthy BBO source. Either way, an out-of-order check on that ticker would fire constantly, so the check has to be per stream, based on what each stream actually guarantees.

## Phase 1.5: Capture-only deploy

**Q: Your process gets `kill -9`'d mid-write. What do you lose, and how do you know?**
At most one second of raw messages. The writer ends a zstd frame and fsyncs every second, and each frame has a checksum. The reader keeps every complete line before a cut frame and logs which file ended badly. A restart always opens a new file, so a damaged tail is always at the end of a file. There's a test that copies the file mid-run, the way a crash would leave it, and checks that exactly the flushed lines survive.

**Q: Why a silence timeout when WebSockets already has pings?**
Pings prove the TCP connection is alive, not that the feed is. A venue can keep answering pings while it has stopped sending data on that subscription. Coinbase and Kraken send heartbeats every second, so 30 s of nothing means something is wrong; Binance.US has no heartbeat and gaps up to about 3 s, so it gets 120 s. Each timeout and reconnect is logged as an event, so it shows up in the anomaly table later instead of as a silent hole.

**Q: How would you know the run died at 2 a.m. on day 3?**
A dead-man's switch: the service pings healthchecks.io every 5 minutes, or pings `/fail` with the reason if a venue has been silent for 5 minutes or the disk is 80% full. If the process, the container or the VM dies, the pings just stop, and healthchecks.io emails me after a 10-minute grace period. The alert doesn't depend on the broken thing being able to report itself.

**Q: Tell me about a bug you caught before it hit production.**
On deploy day the health-check URL in the server's config was still a placeholder. My ping code caught network errors, but a value that isn't a URL makes `urlopen` raise `ValueError`, so the first health check five minutes in would have crashed the whole service. Docker would then have restarted it in a loop, cutting a gap into the data every few minutes. I caught it by checking the config's prefix on the server before trusting the deploy, then moved validation to startup so a bad value turns pings off with a logged error instead of failing later in a timer. The general lesson: validate configuration once, where it enters, and keep optional features from being able to stop the core job.

## Phase 2: Models and parsers

**Q: Your spec said to parse prices with Decimal and then convert to float. Why didn't you?**
Because it changes nothing. Python's `float()` on a decimal string is correctly rounded, the same nearest double that `float(Decimal(s))` gives, so the Decimal step only costs time. I didn't take that on faith: a test checks `float(s) == float(Decimal(s))` on every price and size string in the captured fixtures. I keep the original text in `price_raw` for audits. Decimal does matter where formatting matters: Kraken's book checksum is built from printed numbers, and `str(Decimal)` switches to scientific notation below 1e-6, which broke 3.5% of checksums until I formatted at the pair's precision.

**Q: How do you get the aggressor side from each venue?**
Each one says it differently. Coinbase's `side` on a match is the maker's side, so a maker sell means a buyer lifted the offer: I invert it. Kraken's `side` is the taker's side, used as is. Binance.US gives `m`, "buyer is maker", so `m=true` means the seller was the aggressor. Getting this wrong flips every trade-flow signal built on the data, so each venue has a test on real captured messages for both directions.

**Q: Why is your parser a pure function, and what does it do with a message it doesn't recognise?**
Pure means the same message and receive timestamp always give the same records: no clock reads, no state. That's what lets a replay of the raw log reproduce live output byte for byte, and it makes parsers trivial to test. Anything stateful, like checking trade-ID gaps or building the Kraken book, happens after parsing. A message type it doesn't know comes back as an `unknown` control record with its type, so it's counted and logged, never silently dropped. Run over a full live hour, 3 million messages, there were zero unknowns and zero parse errors.

## Phase 3: Quality checks, Kraken book, Parquet writer

**Q: How do you know your Kraken order book is right?**
Kraken sends a CRC32 checksum of its top 10 levels with every update. After applying each update I build the same string from my book (prices and sizes printed at the pair's precision, decimal points and leading zeros stripped) and compare. Over the first 2.4 live hours that was 6.3 million updates, all matching. If one doesn't match, I stop publishing quotes for that pair, record a `book_checksum_mismatch` anomaly, and resubscribe that one pair to get a fresh snapshot, without dropping the connection for the other nine.

**Q: How did you choose the stale-quote thresholds?**
From the data, not the spec. The spec said 10 s for BTC. On Binance.US that fired 373 times in 2.4 hours, and every one was a quiet book: bookTicker only sends changes, and thin books went over two minutes without one in normal trading. On Kraken the longest gap for BTC was 5 s. So I measured the longest gap per venue and symbol and set the threshold at about twice that, which gave zero false alarms on the same data. Coinbase isn't checked at all, because its ticker only fires on trades, so silence there means no trading, not stale data. I'll re-check the thresholds on the full week, since nights are quieter.

**Q: Why one Parquet file per hour instead of one per batch?**
Small files. About 40 partitions are active at once, so a file every 5 seconds would be around 30,000 files an hour, which slows every query and compresses badly. Instead each partition has an open file that gets 5,000-row row groups, and the file is renamed into place when its hour ends. Readers never see a partial file, because it's a hidden `.tmp` until the rename. The trade-off is that a crash loses that hour's Parquet, but the raw log still has every message, and a replay rebuilds the hour exactly. The raw log is the source of truth, and Parquet is a rebuildable view of it.

## Phase 4: Replay and benchmarks

**Q: How do you prove the replay is deterministic, and why does it matter?**
I compare the live output with a replay of the raw log, partition by partition: row count plus an MD5 over the sorted row hashes, so file layout and write order can't hide or fake a difference. On the first live hour that was 4.16 million rows, identical. It holds because the pipeline never reads the clock: every timestamp comes from the recorded receive time or the message, and state resets are driven by recorded events, including process restarts. It matters because if any day's output is wrong, I can fix the code and rebuild that day from the raw log, and know the rebuilt data is what the live system would have produced.

**Q: How did you test that your quality checks actually work?**
Fault injection on real data. I took 30 minutes of recorded messages, about 1.7 million, injected 100 known faults of each type (dropped trades, crossed quotes, timestamp regressions, 5% price prints) plus stale quotes and corrupted book levels, replayed, and counted a hit only if the right anomaly fired for that exact message. 420 of 420 caught, 0 false positives, and a control of 100 prints moved 0.5% (under the 1% threshold) raised nothing. The benchmark also caught a bug in itself: the first version moved timestamps back a fixed 5 seconds, which on a quiet pair isn't a regression at all, so the check was right not to fire. I fixed the injection, not the detector.

**Q: Your pipeline got about twice as fast. How did you find what to change?**
I measured before touching anything. The throughput benchmark breaks time down by stage, and the Kraken book stage was 12.5 of about 17.7 microseconds per message. A profile showed half of all pipeline time was formatting numbers for the book checksum: every update reprinted all 40 levels, though a typical update changes one or two. Caching each level's printed text, keyed by the size it was printed from, took throughput from about 59,000 to 112,000 messages a second. Then I proved it changed nothing: a replay with the new code reproduced the live output the old code wrote, row for row.

## Phase 5: Live run, report and README

**Q: Why do you call it "observed lag" and not latency?**
It's my receive time minus the exchange's timestamp, and those are two clocks. Any offset between them is inside the number. I measure the VM's offset against NTP every hour and report it as an error bar (-1.4 to 1.7 ms over the week, against lags of 50 to 700 ms); the exchange's own clock error I can't measure, so I don't claim latency.

**Q: How do you know nothing was lost between the socket and the Parquet files?**
Three checks that don't depend on each other. The writer counts every row it drops and each drop becomes a `queue_drop` anomaly, and the benchmark compares the two totals. Stats rows count socket messages and Parquet holds the rows, from separate code paths. And a replay of the raw log must rebuild the live tables exactly, so a row missing from live would show up as a mismatch.

**Q: Your first outage lasted 29.5 s on Kraken and 7 s elsewhere. Why, and what did you change?**
The reconnect itself took under 2 s on every venue. The rest was detection: Kraken's dead connection was only noticed by a 30 s silence timeout. Kraken and Coinbase heartbeat every second and the longest normal gap I measured was 1.36 s, so I cut the timeout to 5 s. I kept Binance.US at 120 s because it has no heartbeat and quiet gaps there are normal. Over the next 7 days no reconnect took longer than 8.9 s.
