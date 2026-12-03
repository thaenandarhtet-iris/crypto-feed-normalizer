"""Feed health report: DuckDB queries over the Parquet tables and stats rows, written as
Markdown plus PNG charts.

The window ends at the newest stats row, not at the wall clock, so a report over pulled data
gives the same output whenever it is run.
"""

import re
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import orjson  # noqa: E402

# Okabe-Ito colours, chosen to stay distinct under colour-blindness. Fixed per venue.
COLORS = {"coinbase": "#0072B2", "kraken": "#D55E00", "binanceus": "#009E73"}
VENUES = list(COLORS)
INK = "#333333"
UNITS = {"m": 60, "h": 3600, "d": 86400}


def parse_since(text: str) -> int:
    """'24h', '90m' or '7d' as nanoseconds."""
    m = re.fullmatch(r"(\d+)([mhd])", text)
    if not m:
        raise ValueError(f"--since must look like 24h, 90m or 7d, not {text!r}")
    return int(m[1]) * UNITS[m[2]] * 1_000_000_000


def _dt(ts: int) -> datetime:
    return datetime.fromtimestamp(ts / 1e9, tz=UTC)


def _stats(root: Path) -> list[dict]:
    rows = []
    for path in sorted((root / "stats").glob("date=*/*.jsonl")):
        rows += [orjson.loads(line) for line in path.open("rb")]
    # Rows without `records` are from the capture-only stage, which wrote no tables.
    return sorted((r for r in rows if "records" in r), key=lambda r: r["ts"])


def _axes(n: int, title: str):
    fig, axes = plt.subplots(n, 1, figsize=(10, 2.3 * n + 0.8), sharex=True, squeeze=False)
    axes = axes[:, 0]
    fig.suptitle(title, x=0.01, ha="left", fontsize=12, color=INK)
    for ax in axes:
        ax.grid(True, color="#e6e6e6", linewidth=0.6)
        ax.set_axisbelow(True)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        for side in ("left", "bottom"):
            ax.spines[side].set_color("#bbbbbb")
        ax.tick_params(colors=INK, labelsize=8)
    axes[-1].xaxis.set_major_formatter(
        mdates.ConciseDateFormatter(mdates.AutoDateLocator(), tz=UTC)
    )
    axes[-1].set_xlabel("UTC", fontsize=8, color=INK)
    return fig, axes


def _save(fig, path: Path) -> None:
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def chart_messages(stats: list[dict], path: Path) -> None:
    # One panel per venue: Kraken's book feed is about 20 times the others, and one shared
    # scale would flatten them.
    fig, axes = _axes(3, "Messages per second, one point per stats interval (about 60 s)")
    for ax, venue in zip(axes, VENUES, strict=True):
        rows = [r for r in stats if r["venue"] == venue]
        ax.plot(
            [_dt(r["ts"]) for r in rows],
            [r["msgs_per_s"] for r in rows],
            color=COLORS[venue],
            linewidth=1,
        )
        ax.set_ylabel(venue, fontsize=9, color=INK)
        ax.set_ylim(bottom=0)
    _save(fig, path)


def chart_lag(stats: list[dict], path: Path) -> None:
    fig, axes = _axes(3, "Observed trade lag (recv_ts - exchange_ts) per stats interval, ms")
    for ax, venue in zip(axes, VENUES, strict=True):
        rows = [r for r in stats if r["venue"] == venue and "trade" in r.get("lag_ms", {})]
        x = [_dt(r["ts"]) for r in rows]
        ax.plot(x, [r["lag_ms"]["trade"]["p99"] for r in rows], color="#bbbbbb", linewidth=0.8)
        ax.plot(x, [r["lag_ms"]["trade"]["p50"] for r in rows], color=COLORS[venue], linewidth=1.2)
        ax.set_ylabel(venue, fontsize=9, color=INK)
        # Log scale: one 17 s spike on a linear axis flattens a typical p50 of ~60 ms to a line.
        ax.set_yscale("log")
    axes[0].legend(["p99", "p50"], loc="upper right", fontsize=8, frameon=False, ncols=2)
    _save(fig, path)


def chart_anomalies(rows: list[tuple], start: int, end: int, path: Path) -> None:
    types = sorted({r[1] for r in rows})
    fig, axes = _axes(1, "Anomalies by type; each mark is one anomaly at its detection time")
    ax = axes[0]
    offsets = {v: (i - 1) * 0.22 for i, v in enumerate(VENUES)}
    for venue in VENUES:
        mine = [r for r in rows if r[0] == venue]
        ax.scatter(
            [_dt(r[2]) for r in mine],
            [types.index(r[1]) + offsets[venue] for r in mine],
            color=COLORS[venue],
            marker="|",
            s=90,
            linewidths=1.5,
            label=venue,
        )
    ax.set_yticks(range(len(types)), types)
    ax.set_ylim(-0.6, max(len(types) - 0.4, 0.6))
    ax.set_xlim(_dt(start), _dt(end))
    ax.legend(loc="upper left", bbox_to_anchor=(1.0, 1.0), fontsize=8, frameon=False)
    fig.set_size_inches(10, 1.6 + 0.45 * max(len(types), 1))
    _save(fig, path)


def chart_mids(mids: list[tuple], path: Path) -> None:
    fig, axes = _axes(2, "BTC-USD mid per venue, 1-minute medians")
    for venue in VENUES:
        mine = [m for m in mids if m[0] == venue]
        x = [m[1] for m in mine]
        axes[0].plot(x, [m[2] for m in mine], color=COLORS[venue], linewidth=1, label=venue)
        axes[1].plot(x, [m[3] for m in mine], color=COLORS[venue], linewidth=1)
    axes[0].set_ylabel("mid, USD", fontsize=9, color=INK)
    axes[1].set_ylabel("vs 3-venue median, bps", fontsize=9, color=INK)
    axes[1].axhline(0, color="#999999", linewidth=0.8)
    axes[0].legend(loc="upper left", bbox_to_anchor=(1.0, 1.0), fontsize=8, frameon=False)
    _save(fig, path)


def _table(header: list[str], rows: list[list]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)


def build(root: Path, out: Path, since: str, until: str | None = None) -> Path:
    """Report on the SINCE before UNTIL (UTC ISO time), or before the newest stats row."""
    stats = _stats(root)
    if until:
        cutoff = int(datetime.fromisoformat(until).replace(tzinfo=UTC).timestamp() * 1e9)
        stats = [r for r in stats if r["ts"] <= cutoff]
    if not stats:
        raise FileNotFoundError(f"no stats rows under {root}/stats")
    end = stats[-1]["ts"]
    start = max(end - parse_since(since), stats[0]["ts"] - int(stats[0]["interval_s"] * 1e9))
    stats = [r for r in stats if start < r["ts"] <= end]
    hours = (end - start) / 3.6e12
    out.mkdir(parents=True, exist_ok=True)

    def pq(table: str) -> str:
        return f"read_parquet('{root}/{table}/**/*.parquet', hive_partitioning=false)"

    def q(sql: str) -> list[tuple]:
        return duckdb.sql(sql).fetchall()

    window = f"between {start} and {end}"
    counts = {
        (table, venue): n
        for table in ("trades", "bbo", "book")
        for venue, n in q(
            f"select venue, count(*) from {pq(table)} where recv_ts {window} group by 1"
        )
    }
    lag = {
        venue: [round(v / 1e6, 1) for v in qs]
        for venue, qs in q(f"""
            select venue, quantile_disc(recv_ts - exchange_ts, [0.5, 0.95, 0.99])
            from {pq("trades")} where recv_ts {window} group by 1""")
    }
    has_anomalies = any(Path(root, "anomalies").rglob("*.parquet"))
    anomalies = (
        q(f"""select venue, type, detected_ts, symbol, severity, detail, start_ts, end_ts
              from {pq("anomalies")} where detected_ts {window} order by detected_ts""")
        if has_anomalies
        else []
    )
    mids = q(f"""
        with m as (
            select venue, time_bucket(interval 1 minute, make_timestamp(recv_ts // 1000)) AS t,
                   median((bid_px + ask_px) / 2) AS mid
            from {pq("bbo")} where symbol = 'BTC-USD' and recv_ts {window} group by all),
        mm as (select t, median(mid) AS mid_all, max(mid) AS hi, min(mid) AS lo
               from m group by t having count(*) = 3)
        select venue, t, mid, (mid - mid_all) / mid_all * 1e4 AS bps,
               (hi - lo) / lo * 1e4 AS spread
        from m join mm using (t) order by t""")

    chart_messages(stats, out / "messages.png")
    chart_lag(stats, out / "lag.png")
    chart_anomalies(anomalies, start, end, out / "anomalies.png")
    chart_mids(mids, out / "btc_mid.png")

    venue_rows = []
    for venue in VENUES:
        mine = [r for r in stats if r["venue"] == venue]
        msgs = sum(r["msgs"] for r in mine)
        n_anom = sum(1 for a in anomalies if a[0] == venue)
        venue_rows.append(
            [
                venue,
                f"{msgs:,}",
                f"{msgs / (hours * 3600):.1f}",
                f"{counts.get(('trades', venue), 0):,}",
                f"{counts.get(('bbo', venue), 0):,}",
                f"{counts.get(('book', venue), 0):,}",
                " / ".join(f"{v:g}" for v in lag.get(venue, [])) or "-",
                sum(1 for a in anomalies if a[0] == venue and a[1] == "disconnect"),
                n_anom,
                max((r.get("queue_drops", 0) for r in mine), default=0),
            ]
        )

    by_type: dict[tuple, list] = {}
    for a in anomalies:
        by_type.setdefault((a[1], a[0]), []).append(a)
    anomaly_rows = []
    for (kind, venue), items in sorted(by_type.items()):
        first = items[0]
        example = f"{_dt(first[2]):%m-%d %H:%M:%S} {first[3] or ''} `{first[5]}`"
        anomaly_rows.append(
            [kind, venue, first[4], len(items), f"{len(items) / hours * 24:.1f}", example]
        )

    spreads = sorted({(m[1], m[4]) for m in mids}, key=lambda s: s[1])
    # The counters restart with each process, so add up the last row of every process.
    checksum: Counter = Counter()
    kraken = [r for r in stats if r["venue"] == "kraken"]
    for r, nxt in zip(kraken, [*kraken[1:], None], strict=True):
        if nxt is None or nxt["total_msgs"] < r["total_msgs"]:
            checksum.update(r.get("checksum", {}))
    offsets = [r["ntp_offset_ms"] for r in stats if r["ntp_offset_ms"] is not None]

    text = [
        "# Feed health report",
        "",
        f"Window: {_dt(start):%Y-%m-%d %H:%M} to {_dt(end):%Y-%m-%d %H:%M} UTC ({hours:.1f} h)."
        f" Generated by `feednorm report --since {since}"
        + (f" --until {until}" if until else "")
        + "`; every number is a query over the"
        " run's Parquet tables and stats rows.",
        "",
        "## Per venue",
        "",
        _table(
            [
                "Venue",
                "Messages",
                "Msgs/s",
                "Trades",
                "BBO rows",
                "Book updates",
                "Trade lag p50 / p95 / p99, ms",
                "Disconnects",
                "Anomalies",
                "Queue drops",
            ],
            venue_rows,
        ),
        "",
        "Lag is observed lag, `recv_ts - exchange_ts`. It includes any offset between the VM's"
        " clock and the exchange's, so it is not network latency."
        + (
            f" The VM's NTP offset stayed between {min(offsets):g} and {max(offsets):g} ms."
            if offsets
            else ""
        ),
        "",
        "![Messages per second](messages.png)",
        "",
        "![Observed trade lag](lag.png)",
        "",
        "## Anomalies",
        "",
    ]
    if anomaly_rows:
        text += [
            _table(
                ["Type", "Venue", "Severity", "Count", "Per 24 h", "First example"], anomaly_rows
            ),
            "",
            "![Anomalies timeline](anomalies.png)",
        ]
    else:
        text.append("None in this window.")
    if checksum:
        text += [
            "",
            f"Kraken book checksums: {checksum.get('ok', 0):,} matched,"
            f" {checksum.get('mismatch', 0)} mismatched, {checksum.get('unchecked', 0)} unchecked.",
        ]
    text += ["", "## Cross-venue BTC-USD mid", ""]
    if spreads:
        widest = spreads[-1]
        text += [
            f"Over {len(spreads):,} minutes with a quote from all three venues, the gap between"
            f" the highest and lowest 1-minute median mid had a median of"
            f" {spreads[len(spreads) // 2][1]:.2f} bps and a maximum of {widest[1]:.2f} bps"
            f" (at {widest[0]:%m-%d %H:%M} UTC).",
            "",
            "![BTC-USD mid per venue](btc_mid.png)",
        ]
    else:
        text.append("No minute had a BTC-USD quote from all three venues.")
    path = out / "feed_health.md"
    path.write_text("\n".join(text) + "\n")
    return path
