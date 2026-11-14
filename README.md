# crypto-feed-normalizer

Normalizes trades, best bid/offer quotes and Kraken L2 book updates from Coinbase Exchange, Kraken and Binance.US into one schema, writes partitioned Parquet, runs live data-quality checks and replays raw captures deterministically.

Work in progress. The full README, with a benchmark table generated from a real multi-day live run, lands in Phase 5. See `SPEC.md` and `docs/plan.md`.
