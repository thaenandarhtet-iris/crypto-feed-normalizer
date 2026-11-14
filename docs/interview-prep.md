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
