# IX7 — Python Technical Assessment (Quant Systems Engineer)

Two independent Python modules for quantitative trading infrastructure,
built for the IX7 Technology Research assessment (Quant Systems Engineer).

1. **Live Market Data** (`market_data/`) — consumes live tick data over a
   WebSocket, distributes it to multiple subscribing strategies, aggregates
   ticks into 1-minute OHLC candles and persists completed candles to CSV.
2. **Trade Order Executor** (`order_executor/`) — places, modifies and
   cancels orders through a single rate limiter enforcing the exchange's
   strict limit of **10 order actions per rolling second**, counted
   collectively across all action types, and records every dispatch to CSV
   via a simulated exchange.

The two modules are assessed independently and do not need to be run
together. No real exchange, no API keys, no external services, no
database — everything runs locally.

## Requirements

- **Python 3.11 or later** (developed and tested on Python 3.12.3)
- Works on Windows and Linux (no OS-specific code; signal handling is
  guarded for Windows)
- Only third-party dependency: `websockets` (see `requirements.txt`)

## Setup

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
```

## Live dashboard

`dashboard.html` is a no-build, no-dependency web page that shows the feed
live: latest price per instrument, 1-minute candles as they form, and the
latest ticks. It connects straight to the tick publisher's WebSocket, so it
is a second client alongside the Python one — the publisher broadcasts to
every connected client.

```bash
# Terminal 1: start the feed
python -m market_data.run

# Then open dashboard.html in a browser (double-click it).
# It connects to ws://127.0.0.1:8765 and reconnects on its own
# if the feed restarts.
```

The candles on the page are built in the browser from the same ticks, using
the same rules as `market_data/candles.py` (exchange timestamps, 1-minute
windows). The CSV in `data/candles.csv` is still the record the Python
module writes.

## Module 1 — Live Market Data

### How it works

```
┌──────────────────┐   WebSocket    ┌──────────────────┐
│ TickPublisher    │ ──────────────▶ │ MarketDataClient │  (one upstream
│ (local feed,     │  JSON ticks     │  parse+validate, │   connection)
│ random walk)     │                 │  reconnect/backoff│
└──────────────────┘                 └────────┬─────────┘
                                              │ publish(tick)
                                     ┌────────▼─────────┐
                                     │   Distributor    │  fan-out by
                                     │  (pub/sub bus)   │  instrument
                                     └────────┬─────────┘
                          ┌──────────────────┼──────────────────┐
                          ▼                  ▼                  ▼
                   TickLogger        CandleAggregator     RangeAlert
                   (sample           (1-min OHLC per      (sample
                   strategy)          instrument → CSV)    strategy)
```

- **Ingestion** (`market_data/client.py`): one WebSocket connection serves
  every strategy. Messages are parsed and validated (`market_data/tick.py`);
  invalid messages are logged, counted and dropped — one bad tick never
  kills the feed. On disconnect the client reconnects with exponential
  backoff (0.5s → 8s cap, with jitter), indefinitely by default.
- **Distribution** (`market_data/distributor.py`): fan-out by instrument, so
  a strategy subscribed to INFY never sees RELIANCE ticks. Every subscriber
  gets its own bounded queue plus a dedicated consumer task, so a slow
  strategy cannot block ingestion or any other strategy: on overflow the
  oldest tick is dropped for that subscriber only, and the drop is counted.
  A handler that raises is logged and counted, never fatal.
- **Candles** (`market_data/candles.py`): ticks are bucketed by their
  *exchange* timestamp (never local arrival time) into
  `[window_start, window_start + 60s)` windows, independently per
  instrument. A tick exactly on a boundary belongs to the new window.
- **Persistence** (`market_data/persistence.py`): append-only CSV writer,
  header written once, flushed to disk after every candle.

### Duplicate / out-of-order policy (documented decision)

- **Duplicates:** a tick identical to one already seen in the current
  window — same `(timestamp, ltp, ltq)` — is dropped and counted.
  Dedupe state is kept only for the open window, so memory stays bounded.
- **Out-of-order, inside the window:** accepted. Open is the price of the
  *earliest-timestamped* trade and close the *latest-timestamped* trade,
  so a late-but-in-window tick can correct the open/close.
- **Out-of-order, for a closed window:** dropped and counted as late.
- **Empty windows** are skipped — never emitted as zero-volume candles.
- **Graceful shutdown:** still-open windows are flushed as candles marked
  `complete=false`, so in-progress work is persisted, not silently lost.

### CSV schema (`data/candles.csv`)

```csv
instrument,window_start,open,high,low,close,volume,complete
INFY,2026-12-01T12:33:00,1848.65,1853.94,1846.62,1852.53,5452,true
```

`window_start` is UTC `YYYY-MM-DDTHH:MM:SS`. Prices have two decimals.
`complete=true` means the candle was closed by a boundary tick;
`complete=false` means it was flushed on shutdown.

### Run it

```bash
# Full demo: local publisher + client, 1-minute candles, 75 seconds
python -m market_data.run

# Shorter demo: 10-second candles for 25 seconds
python -m market_data.run --duration 25 --candle-seconds 10 --seed 42

# Connect to an external feed instead of the local publisher
python -m market_data.run --no-publisher --uri ws://127.0.0.1:8765

# Publisher on its own (in a separate terminal)
python -m market_data.publisher --port 8765 --seed 42
```

Options: `--uri`, `--out` (default `data/candles.csv`), `--duration`
(seconds, default 75 — covers a full 1-minute candle), `--candle-seconds`
(default 60), `--tick-ms` (default 100), `--instruments`
(default `INFY,RELIANCE,TCS`), `--seed` (reproducible feed).

### Example output

```
$ python -m market_data.run
2026-12-01 12:34:00,007 INFO [candle-logger] TCS 12:33 O=4117.28 H=4135.76 L=4115.78 C=4123.77 V=5707 complete=True
2026-12-01 12:34:00,107 INFO [candle-logger] INFY 12:33 O=1848.65 H=1853.94 L=1846.62 C=1852.53 V=5452 complete=True
2026-12-01 12:34:00,209 INFO [candle-logger] RELIANCE 12:33 O=2981.09 H=2997.51 L=2981.09 C=2994.65 V=5871 complete=True
2026-12-01 12:34:00,209 WARNING [range-alert] ALERT RELIANCE 12:33 range 0.55% (O=2981.09 H=2997.51 L=2981.09)

=== Market Data run summary ===
  ticks_received: 736
  invalid_messages: 0
  reconnects: 0
  duplicates_dropped: 0
  late_dropped: 0
  candles_finalised: 6
  candles_written: 6
  ticks_seen_by_logger: 736
  candles_seen_by_logger: 3
  range_alerts: 1
  candles CSV: /path/to/data/candles.csv
```

## Module 2 — Trade Order Executor

### How it works

```
producers (threads) ──▶ TradeOrderExecutor ──▶ SlidingWindowRateLimiter
   place/modify/cancel        │  (one choke point,            (max 10 / rolling
                              │   collective limit)            second, thread-safe)
                              ▼
                       SimulatedExchange ──▶ data/dispatches.csv
```

- **Executor** (`order_executor/executor.py`): `place_order`,
  `modify_order`, `cancel_order` (plus a generic `execute`). Every action
  passes through the same limiter — there is no other path to the
  exchange, so the limit cannot be bypassed by action type or producer.
- **Rate limiter** (`order_executor/rate_limiter.py`): a deque of dispatch
  timestamps (`time.monotonic`) behind one `threading.Condition`.
  `acquire()` prunes timestamps older than the window, grants a slot if
  fewer than 10 dispatches fall inside it, otherwise waits (on the
  condition variable, not a spin loop) until the oldest dispatch ages out.
  The check and the recording happen under the same lock, so concurrent
  callers can never both claim the last slot.
- **Simulated exchange** (`order_executor/exchange.py`): records every
  dispatched action to CSV with a wall-clock timestamp and the monotonic
  timestamp. It never contacts a network. Replaying the CSV is how the
  limit is verified: no rolling one-second window may contain more than
  10 rows.

### The granted-timestamp rule (key design decision)

`acquire()` **returns the monotonic timestamp at which the slot was
granted**, and the executor records *that* value as the dispatch time.
The slot and the dispatch are one atomic step. Taking a fresh timestamp
after dispatch would be wrong under contention: a thread granted a slot
can be descheduled before it dispatches, and its later timestamp could
land inside a window that already holds 10 dispatches — an 11th action
in the recorded data even though the limiter itself never allowed it.
Recording the granted timestamp makes the recorded dispatch times satisfy
the limit exactly, which is what the CSV replay checks.

### CSV schema (`data/dispatches.csv`)

```csv
dispatch_time,monotonic_s,action,order_id,symbol,side,quantity,price,status
2026-12-01T12:32:57.963Z,4471.299960,place,ORD-0001,RELIANCE,BUY,25,3663.37,placed
```

`dispatch_time` is UTC ISO-8601; `monotonic_s` is the limiter's clock
(the value window checks use); `status` is `placed` / `modified` /
`cancelled`.

### Run it

```bash
# 30 mixed actions from 3 producer threads (takes ~2s: 10/sec)
python -m order_executor.run

# Bigger burst: 60 actions from 6 producers
python -m order_executor.run --actions 60 --producers 6 --seed 1

# Custom output path
python -m order_executor.run --out data/dispatches.csv
```

The run replays its own CSV afterwards and prints
`max_in_any_rolling_second` and `limit_held`; it exits non-zero if the
limit was ever violated.

### Example output

```
$ python -m order_executor.run --actions 30 --producers 3 --seed 1

=== Order Executor run summary ===
  actions_submitted: 30
  producers: 3
  actions_executed: 30
  elapsed_seconds: 2.0
  csv_rows: 30
  by_action: {'place': 8, 'modify': 14, 'cancel': 8}
  max_in_any_rolling_second: 10
  limit: 10
  limit_held: True
  limiter_waited: 22
  dispatch CSV: /path/to/data/dispatches.csv
```

## Tests

Tests use only the standard library (`unittest`) — no extra test
dependencies.

```bash
python -m unittest discover -s tests -v
```

41 tests, covering:

| Area | What is tested |
|---|---|
| `test_tick.py` | Tick parsing/validation: valid ticks, round-trip, naive timestamps, every invalid field |
| `test_candles.py` | OHLC math, boundary ticks, empty-window skips, duplicates, late ticks, out-of-order open/close correction, per-instrument independence, CSV row schema |
| `test_distributor.py` | Routing by instrument, multiple strategies per instrument, unsubscribe, slow-subscriber isolation (no blocking, oldest-drop on overflow), faulty handlers don't kill distribution |
| `test_market_data_e2e.py` | Full pipeline publisher → client → distributor → aggregator → CSV; invalid messages dropped, not fatal; reconnect after the feed drops and restarts; graceful-shutdown flush |
| `test_rate_limiter.py` | Sequential limit, slot reopening, blocking acquire, timeout, 50 racing threads never exceed 10 in any rolling window, executor place/modify/cancel, collective 4+3+3=10 limit, 6-producer CSV replay proving the limit |

```
Ran 41 tests in 14.0s

OK
```

## Project structure

```
ix7-quant-systems-assessment/
├── market_data/            # Module 1 — Live Market Data
│   ├── __init__.py
│   ├── tick.py             # Tick model + validation (exchange timestamps)
│   ├── publisher.py        # Local WebSocket tick publisher (simulated feed)
│   ├── client.py           # WebSocket ingestion + reconnect with backoff
│   ├── distributor.py      # Pub/sub bus: fan-out by instrument
│   ├── candles.py          # 1-minute OHLC aggregation + dup/late policy
│   ├── persistence.py      # Append-only CSV writer for candles
│   ├── strategies.py       # Sample strategies (tick/candle loggers, range alert)
│   └── run.py              # End-to-end runner (publisher + client in one process)
├── order_executor/         # Module 2 — Trade Order Executor
│   ├── __init__.py
│   ├── rate_limiter.py     # Sliding-window limiter: 10 actions / rolling second
│   ├── exchange.py         # Simulated exchange: dispatch log to CSV
│   ├── executor.py         # TradeOrderExecutor: place / modify / cancel
│   └── run.py              # Burst demo + CSV replay verification
├── tests/                  # unittest suite (stdlib only)
│   ├── test_tick.py
│   ├── test_candles.py
│   ├── test_distributor.py
│   ├── test_market_data_e2e.py
│   └── test_rate_limiter.py
├── data/                   # Generated CSV output (git-ignored)
├── requirements.txt        # websockets==17.4 (only third-party dependency)
└── README.md
```

## Component responsibilities

| Component | Owns | Does not own |
|---|---|---|
| `TickPublisher` | Synthetic tick generation, broadcast to connected clients | Anything about candles or strategies |
| `MarketDataClient` | One upstream connection, parsing, validation, reconnect | Distribution or aggregation |
| `Distributor` | Fan-out by instrument, per-subscriber queues, backpressure | The feed itself |
| `CandleAggregator` | Window bucketing, OHLC math, duplicate/late policy | Persistence |
| `CandleCsvWriter` | Append-only CSV, header, flush-after-write | Candle logic |
| `SlidingWindowRateLimiter` | The single choke point: 10 actions / rolling second | Order semantics |
| `TradeOrderExecutor` | Action validation, limiter → exchange flow | The limit itself |
| `SimulatedExchange` | Recording dispatches to CSV | Rate limiting |

## Design decisions

1. **One upstream connection, many strategies.** The client holds a
   single WebSocket; the distributor fans out. Adding a strategy never
   adds a connection or duplicate parsing.
2. **Exchange timestamps everywhere.** Candles bucket on the trade's
   exchange timestamp, so results are reproducible regardless of network
   jitter; local time is only used for logging.
3. **Bounded queues with oldest-drop.** A slow strategy degrades to
   dropping its own oldest ticks (counted) instead of blocking ingestion
   or other strategies. Unbounded queues would trade a stall for
   unbounded memory.
4. **Partial candles on shutdown.** In-progress windows are persisted
   marked `complete=false` rather than lost; a reader can tell them apart
   from boundary-closed candles.
5. **One limiter for all action types.** Place, modify and cancel share a
   single limiter instance, so the collective 10/second limit is
   structural, not a convention each call site must remember.
6. **Granted timestamp = dispatch time.** See the "granted-timestamp
   rule" above — it is what makes the recorded dispatch log satisfy the
   strict limit under thread contention.
7. **Condition variable, not polling.** Waiters sleep until a slot opens
   (or a timeout), so the limiter costs nothing when idle and a queued
   action wakes the moment its slot opens.
8. **stdlib-first.** The only third-party dependency is `websockets`
   (the brief requires a WebSocket client/server); tests use stdlib
   `unittest`. No databases, no network services, no credentials.

## Performance considerations

- **Market data:** ingestion is a single asyncio event loop; parsing is
  O(1) per tick and fan-out is one dict lookup per instrument plus a
  non-blocking queue put per subscriber. Candle state is O(instruments),
  not O(ticks) — only the open window per instrument is kept, plus a
  small dedupe set for that window. The CSV writer flushes per candle
  (one write per minute per instrument by default), not per tick, so disk
  I/O never throttles the feed. At the demo rate (~10 ticks/sec per
  instrument) CPU use is negligible; the same structure scales to much
  higher tick rates before the per-tick Python overhead dominates, at
  which point the fix would be batching queue puts, not redesign.
- **Order executor:** the limiter is O(1) amortised per acquire (deque
  prune from the left); waiting threads sleep on a condition variable.
  Dispatches are serialised only by the CSV append itself (one flush per
  action, by design — the CSV is the audit log). Throughput is capped by
  the exchange limit itself (10/sec), so the executor is never the
  bottleneck; the 30-action demo completes in ~2s, a 60-action burst in
  ~5s.
- **Measured:** 736 ticks → 6 candles in the 75s market-data demo;
  30 mixed actions from 3 producers in 2.0s with
  `max_in_any_rolling_second = 10` (limit held); full test suite
  (41 tests) runs in ~14s.
