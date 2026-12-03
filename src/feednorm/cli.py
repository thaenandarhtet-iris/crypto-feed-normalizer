import asyncio
import logging
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

import typer

from feednorm.config import DEFAULT_PATH, load_config
from feednorm.metrics import disk_used_pct, read_latest_rows

app = typer.Typer(add_completion=False, no_args_is_help=True)

ConfigOpt = Annotated[Path, typer.Option(help="feeds.toml")]
DataOpt = Annotated[Path, typer.Option(help="Data root")]


@app.command()
def run(config: ConfigOpt = DEFAULT_PATH, data: DataOpt = Path("data")):
    """Connect to every venue and record raw messages until SIGINT/SIGTERM."""
    from feednorm.service import run_service

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.Formatter.converter = time.gmtime
    asyncio.run(run_service(load_config(config), data))


@app.command()
def replay(
    raw: Annotated[Path, typer.Option(help="Data root holding raw/venue=.../*.jsonl.zst")],
    out: Annotated[Path, typer.Option(help="Output root for the replayed Parquet tables")],
    config: ConfigOpt = DEFAULT_PATH,
    venue: Annotated[list[str] | None, typer.Option(help="Only these venues")] = None,
):
    """Run recorded raw messages through the live pipeline, in recorded order, into OUT."""
    from feednorm.replay import replay as run_replay

    if out.exists() and any(out.iterdir()):
        typer.echo(f"{out} is not empty; replay writes new files beside old ones", err=True)
        raise typer.Exit(2)
    start = time.perf_counter()
    pipeline = run_replay(load_config(config), raw, out, venue)
    elapsed = time.perf_counter() - start
    for v, c in pipeline.counts.items():
        if c.records:
            typer.echo(f"{v}: {dict(c.records)}, anomalies {dict(c.anomalies) or 0}")
    typer.echo(f"replayed in {elapsed:.1f} s")


@app.command()
def report(
    data: DataOpt = Path("data"),
    since: Annotated[str, typer.Option(help="Window before the newest stats row: 24h, 7d")] = "24h",
    out: Annotated[Path, typer.Option(help="Where the Markdown and PNGs go")] = Path("docs/report"),
    until: Annotated[str | None, typer.Option(help="End of the window, UTC ISO time")] = None,
):
    """Feed health report (Markdown and charts) over the last SINCE of a data root."""
    from feednorm.report import build

    typer.echo(f"wrote {build(data, out, since, until)}")


@app.command()
def status(data: DataOpt = Path("data")):
    """Latest stats row per venue, raw bytes captured today and disk use."""
    rows = read_latest_rows(data)
    if not rows:
        typer.echo(f"no stats rows under {data}/stats yet")
        raise typer.Exit(1)
    now = time.time_ns()
    typer.echo(f"git {rows[0]['git_sha']}, ntp offset {rows[0]['ntp_offset_ms']} ms")
    typer.echo(
        f"{'venue':<10} {'row age':>8} {'msgs/s':>8} {'total':>12} {'last msg':>9} {'reconn':>6}"
        f" {'drops':>6} {'anoms':>7} {'trade p99':>10}"
    )
    for r in sorted(rows, key=lambda r: r["venue"]):
        row_age = (now - r["ts"]) / 1e9
        last = "never" if r["last_msg_age_s"] is None else f"{r['last_msg_age_s']:.1f}s"
        p99 = r.get("lag_ms", {}).get("trade", {}).get("p99")
        p99_text = "-" if p99 is None else f"{p99:.0f} ms"
        typer.echo(
            f"{r['venue']:<10} {row_age:>7.0f}s {r['msgs_per_s']:>8.1f} {r['total_msgs']:>12,} "
            f"{last:>9} {r['reconnects']:>6} {r.get('queue_drops', 0):>6} "
            f"{sum(r.get('anomalies', {}).values()):>7} {p99_text:>10}"
        )
    for r in rows:
        if r.get("checksum"):
            c = r["checksum"]
            typer.echo(
                f"{r['venue']} book checksums: {c.get('ok', 0):,} ok, "
                f"{c.get('mismatch', 0)} mismatched, {c.get('unchecked', 0)} unchecked"
            )
        if r.get("anomalies"):
            typer.echo(f"{r['venue']} anomalies: {r['anomalies']}")
    today = f"date={datetime.now(UTC):%Y-%m-%d}"
    raw_bytes = sum(p.stat().st_size for p in (data / "raw").glob(f"venue=*/{today}/*/*"))
    typer.echo(f"raw today: {raw_bytes / 1e9:.2f} GB, disk used: {disk_used_pct(data):.1f}%")
