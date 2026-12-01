"""Run the Trade Order Executor end to end.

Fires a burst of mixed place / modify / cancel actions from several
concurrent producer threads through one rate limiter (10 actions per
rolling second, collective) into the simulated exchange, which records
every dispatched action to CSV.  On completion the run replays the CSV and
verifies that no rolling one-second window contains more than 10 actions.

Usage::

    python -m order_executor.run                        # 30 actions, 3 producers
    python -m order_executor.run --actions 60 --producers 6
    python -m order_executor.run --out data/dispatches.csv
"""

from __future__ import annotations

import argparse
import csv
import logging
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .exchange import SimulatedExchange
from .executor import OrderAction, TradeOrderExecutor

logger = logging.getLogger(__name__)

DEFAULT_OUT = "data/dispatches.csv"
SYMBOLS = ["INFY", "RELIANCE", "TCS"]


def build_actions(n: int, seed: int | None = None) -> list[OrderAction]:
    """Build ``n`` mixed actions (place/modify/cancel) across the symbols."""
    rng = random.Random(seed)
    actions: list[OrderAction] = []
    order_no = 0
    for _ in range(n):
        kind = rng.choice(["place", "modify", "cancel"])
        if kind == "place":
            order_no += 1
        # Modify/cancel reference an existing order id when one exists.
        ref = f"ORD-{rng.randint(1, order_no):04d}" if order_no else "ORD-0001"
        order_id = f"ORD-{order_no:04d}" if kind == "place" else ref
        actions.append(OrderAction(
            action=kind, order_id=order_id,
            symbol=rng.choice(SYMBOLS), side=rng.choice(["BUY", "SELL"]),
            quantity=rng.choice([1, 5, 10, 25, 50]),
            price=round(rng.uniform(1000, 4500), 2),
        ))
    return actions


def max_in_any_window(timestamps: list[float], window: float = 1.0) -> int:
    """Max number of timestamps inside any rolling ``window`` (two pointers)."""
    worst = 0
    left = 0
    for right, ts in enumerate(timestamps):
        while ts - timestamps[left] >= window:
            left += 1
        worst = max(worst, right - left + 1)
    return worst


def verify_csv(path: str | Path, limit: int = 10) -> dict:
    """Replay the dispatch CSV: count rows and check the rolling limit."""
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    stamps = sorted(float(r["monotonic_s"]) for r in rows)
    worst = max_in_any_window(stamps) if stamps else 0
    by_action: dict[str, int] = {}
    for r in rows:
        by_action[r["action"]] = by_action.get(r["action"], 0) + 1
    return {
        "rows": len(rows),
        "by_action": by_action,
        "max_in_any_rolling_second": worst,
        "limit": limit,
        "limit_held": worst <= limit,
    }


def run_executor(out_path: str, total_actions: int, producers: int,
                 seed: int | None = None) -> dict:
    """Run the burst and verify the CSV; return run statistics."""
    exchange = SimulatedExchange(out_path)
    executor = TradeOrderExecutor(exchange)
    actions = build_actions(total_actions, seed=seed)

    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=producers) as pool:
        futures = [pool.submit(executor.execute, a) for a in actions]
        for f in futures:
            f.result()  # re-raise any executor error
    elapsed = time.monotonic() - started
    exchange.close()

    check = verify_csv(out_path)
    stats = {
        "actions_submitted": total_actions,
        "producers": producers,
        "actions_executed": executor.executed,
        "elapsed_seconds": round(elapsed, 2),
        "csv_rows": check["rows"],
        "by_action": check["by_action"],
        "max_in_any_rolling_second": check["max_in_any_rolling_second"],
        "limit": check["limit"],
        "limit_held": check["limit_held"],
        "limiter_waited": executor.limiter.waited_total,
    }
    logger.info("executor run summary: %s", stats)
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Trade Order Executor")
    parser.add_argument("--out", default=DEFAULT_OUT,
                        help="CSV output path (default %(default)s)")
    parser.add_argument("--actions", type=int, default=30,
                        help="total actions to fire (default 30)")
    parser.add_argument("--producers", type=int, default=3,
                        help="concurrent producer threads (default 3)")
    parser.add_argument("--seed", type=int, default=None,
                        help="random seed for a reproducible burst")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    stats = run_executor(args.out, args.actions, args.producers, args.seed)
    print("\n=== Order Executor run summary ===")
    for key, value in stats.items():
        print(f"  {key}: {value}")
    print(f"  dispatch CSV: {Path(args.out).resolve()}")
    if not stats["limit_held"]:
        raise SystemExit("ERROR: rate limit violated (see CSV replay)")


if __name__ == "__main__":
    main()
