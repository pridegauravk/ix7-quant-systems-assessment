"""Run the Live Market Data module end to end.

Starts the local tick publisher and the ingestion client in one process,
routes ticks to two sample strategies, aggregates 1-minute OHLC candles
(default) and persists them to CSV.

Usage::

    python -m market_data.run                      # 75s demo, 1-min candles
    python -m market_data.run --duration 30 --candle-seconds 10
    python -m market_data.run --no-publisher --uri ws://127.0.0.1:8765
    python -m market_data.run --out data/candles.csv --instruments INFY,TCS

On graceful shutdown (duration reached, Ctrl+C, SIGTERM) the run finalises
any still-open candles as ``complete=false``, flushes the CSV and prints a
summary of ticks received, duplicates/late ticks dropped, candles written
and reconnects.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
from pathlib import Path
from urllib.parse import urlparse

from websockets.asyncio.server import serve

from .candles import CandleAggregator
from .client import MarketDataClient
from .distributor import Distributor
from .persistence import CandleCsvWriter
from .publisher import TickPublisher
from .strategies import CandleLogger, RangeAlertStrategy, TickLogger

logger = logging.getLogger(__name__)

DEFAULT_URI = "ws://127.0.0.1:8765"
DEFAULT_OUT = "data/candles.csv"


async def run_module(uri: str, out_path: str, duration: float,
                     candle_seconds: int, tick_ms: int,
                     instruments: list[str] | None,
                     run_publisher: bool, seed: int | None) -> dict:
    """Run the module for ``duration`` seconds; return run statistics."""
    distributor = Distributor()
    aggregator = CandleAggregator(interval_seconds=candle_seconds)
    writer = CandleCsvWriter(out_path)
    candle_logger = CandleLogger()
    range_alert = RangeAlertStrategy(threshold_pct=0.5)

    # The aggregator is itself a subscriber: it receives every instrument's
    # ticks, finalises candles, and hands them to the writer + strategies.
    def on_tick(tick):
        for candle in aggregator.on_tick(tick):
            writer.write(candle)
            candle_logger(candle)
            range_alert(candle)

    subs = instruments or ["INFY", "RELIANCE", "TCS"]
    tick_logger = TickLogger()
    for name in subs:
        distributor.subscribe(f"tick-{name}", name, tick_logger)

    # Aggregator subscribes to every instrument (a second subscription per
    # instrument is fine: fan-out is per instrument, and the aggregator
    # needs all of them).
    for name in subs:
        distributor.subscribe(f"agg-{name}", name, on_tick)

    client = MarketDataClient(uri, distributor)

    # Start the publisher first so the client's first connect succeeds;
    # the client still reconnects on its own if the feed drops later.
    server = None
    publisher = None
    producer_task = None
    if run_publisher:
        publisher = TickPublisher(
            instruments=None, tick_interval_ms=tick_ms, seed=seed)
        # Only publish the instruments the run subscribes to; unknown names
        # get a generic base price instead of failing.
        publisher.instruments = {
            n: publisher.instruments.get(n, 1000.00) for n in subs}
        publisher._prices = dict(publisher.instruments)
        # Serve on the host/port from --uri so publisher and client agree.
        parsed = urlparse(uri)
        pub_host = parsed.hostname or "127.0.0.1"
        pub_port = parsed.port or 8765
        server = await serve(publisher.handler, pub_host, pub_port)
        producer_task = asyncio.create_task(publisher.run())
        logger.info("local tick publisher started on ws://%s:%d",
                    pub_host, pub_port)

    await client.start()

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (ValueError, NotImplementedError):
            pass  # Windows: signal handlers only work on the main thread

    try:
        await asyncio.wait_for(stop.wait(), timeout=duration)
        logger.info("shutdown requested")
    except asyncio.TimeoutError:
        logger.info("duration %.0fs reached", duration)

    await client.stop()
    if producer_task is not None:
        publisher.stop()
        await producer_task
    if server is not None:
        server.close()
        await server.wait_closed()

    # Graceful shutdown: persist still-open candles, marked incomplete.
    partials = aggregator.flush_partial()
    writer.write_many(partials)
    writer.close()
    await distributor.stop_all()

    stats = {
        "ticks_received": client.ticks_received,
        "invalid_messages": client.invalid_messages,
        "reconnects": client.reconnects,
        "duplicates_dropped": aggregator.duplicates_dropped,
        "late_dropped": aggregator.late_dropped,
        "candles_finalised": aggregator.candles_finalised,
        "candles_written": writer.rows_written,
        "ticks_seen_by_logger": tick_logger.seen,
        "candles_seen_by_logger": candle_logger.seen,
        "range_alerts": range_alert.alerts,
    }
    logger.info("run summary: %s", stats)
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Live Market Data module")
    parser.add_argument("--uri", default=DEFAULT_URI,
                        help="WebSocket feed URI (default %(default)s)")
    parser.add_argument("--out", default=DEFAULT_OUT,
                        help="CSV output path (default %(default)s)")
    parser.add_argument("--duration", type=float, default=75,
                        help="seconds to run (default 75, covers a full "
                             "1-minute candle)")
    parser.add_argument("--candle-seconds", type=int, default=60,
                        help="candle interval in seconds (default 60)")
    parser.add_argument("--tick-ms", type=int, default=100,
                        help="ms between ticks per instrument (default 100)")
    parser.add_argument("--instruments", default="INFY,RELIANCE,TCS",
                        help="comma-separated instruments (default %(default)s)")
    parser.add_argument("--no-publisher", action="store_true",
                        help="do not start the local publisher; connect to "
                             "an external feed at --uri instead")
    parser.add_argument("--seed", type=int, default=None,
                        help="random seed for a reproducible feed")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    stats = asyncio.run(run_module(
        uri=args.uri,
        out_path=args.out,
        duration=args.duration,
        candle_seconds=args.candle_seconds,
        tick_ms=args.tick_ms,
        instruments=[s.strip() for s in args.instruments.split(",") if s.strip()],
        run_publisher=not args.no_publisher,
        seed=args.seed,
    ))
    print("\n=== Market Data run summary ===")
    for key, value in stats.items():
        print(f"  {key}: {value}")
    print(f"  candles CSV: {Path(args.out).resolve()}")


if __name__ == "__main__":
    main()
