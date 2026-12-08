# Architecture

One asyncio process. IBKR supplies Level II data. Schwab or IBKR executes.
Your code never waits on a broker: it hands intents to the order manager,
and per-order workers do the I/O.

## Component map

```
IBKR TWS / IB Gateway
        │ depth, tick-by-tick prints, NBBO
        ▼
  IBKRDepthFeed ──► BookSnapshot / TradePrint ──► your code
        │                                      ├─► LiveL2Metrics (CVD, imbalance)
        │                                      └─► TickRecorder (Parquet)
        └─► SQLiteStore (optional book snapshots)

your code ──► OrderManager ──► SchwabRateGate ──► SchwabExecutor ──► Schwab Trader API
                   ▲                              IBKRExecutor   ──► TWS / IB Gateway
                   │
   SchwabOrderEventStream (ACCT_ACTIVITY push, source of truth)
   stream_health_loop     (REST polling while the stream is silent)
```

| Module | Role |
|---|---|
| `trade_engine/models.py` | Broker-neutral types: `OrderRequest`, `OrderUpdate`, `ManagedOrderState`, `BookSnapshot`, `TradePrint` |
| `trade_engine/orders.py` | `equity_order()`, `option_order()`, Schwab/IBKR instruction mapping |
| `trade_engine/brokers/schwab.py` | `SchwabExecutor` (REST), `SchwabOrderEventStream` (WebSocket), `SchwabSubmissionCounter` |
| `trade_engine/brokers/schwab_auth.py` | `SchwabTokenManager`: access token refresh, refresh token age tracking |
| `trade_engine/brokers/schwab_login.py` | One-shot OAuth login CLI |
| `trade_engine/brokers/ibkr.py` | `IBKRExecutor` on ib_insync |
| `trade_engine/brokers/base.py` | `BrokerExecutor` interface, `DryRunBook` |
| `trade_engine/execution/order_manager.py` | `OrderManager`: single-flight, race-safe order lifecycle |
| `trade_engine/execution/schwab_gate.py` | `SchwabRateGate`: daily cap, per-minute window, priority queue |
| `trade_engine/data/ibkr_market_data.py` | `IBKRDepthFeed`: depth, prints, reconnects, gap backfill |
| `trade_engine/data/order_book.py` | In-memory book built from depth updates |
| `trade_engine/data/metrics.py` | `LiveL2Metrics`, `CVDTracker`, `compute_orderbook_imbalance` |
| `trade_engine/data/tick_recorder.py` | `TickRecorder`: buffered, async Parquet writer |
| `trade_engine/data/store.py` | `SQLiteStore` (WAL) for order updates and book snapshots |
| `trade_engine/config.py` | `global_config.json` + `.env` loader |
| `tools/archive_data.py`, `tools/trim_sqlite.py` | Housekeeping for recordings and the SQLite file |

## Order manager rules

1. **The stream is the source of truth.** Schwab ACCT_ACTIVITY events set
   `acked_status`. REST responses are advisory. Once a terminal status
   (FILLED, CANCELED, REJECTED, EXPIRED) arrives, nothing overwrites it.
2. **One in-flight broker call per order.** New intents collapse into the
   `desired_*` fields. The worker sends one follow-up call when the current
   one returns. No modify storms. No reordering.
3. **The caller never awaits a broker call.** `submit`, `cancel`,
   `replace_price` and `replace_quantity` update desired state and return.

```python
oms.replace_price(coid, limit_price=99.50)   # returns at once
coid2 = oms.submit(request)                  # returns at once
oms.replace_price(coid, limit_price=99.40)   # collapses into the pending modify
```

## Race scenarios covered

Each row has a test in `tests/test_order_manager_races.py`.

| ID | Scenario | Defense |
|---|---|---|
| R1 | Modify lands after a fill; Schwab creates a duplicate working order | GET watchdog after every replace. If the original filled and a new order is working, priority-cancel the duplicate |
| R2 | Cancel loses to a fill | Terminal stickiness: the stream's FILLED wins |
| R3 | Two modifies processed out of order | Single flight per order |
| R4 | Stream gap; fills happen while it is down | `stream_health_loop` polls each active order after N seconds of silence. Only real stream events reset the clock |
| R5 | Stop price change, where a replace could leave a duplicate stop | Cancel, wait up to 5 s for confirmation, then place the replacement as a new order (`metadata["replaced_by"]` links them). With no confirmation it logs an error and places nothing |
| R6 | Place times out after the broker accepted it | Only a definitive 4xx is REJECTED. Otherwise the order is UNKNOWN until `find_order` matches it in the account's recent orders |
| R7 | Transient error kills a worker and orphans a live order | Workers retry with bounded backoff and exit only on a terminal state |

Optional guard: `OrderManager(require_protective_stop=True)` rejects any
opening order without a stop. Closing orders always pass.

## Schwab rate-limit budget

- **Per minute:** 120 POST/PUT/DELETE per account by default. GETs are free.
  The window is rolling, so there is no burst at the minute boundary.
- **Per day:** the counter persists to JSON with atomic writes and resets on
  the local calendar day. At 3,900 the gate allows closing orders only and
  fires `on_closing_only`. At 3,950 it allows nothing.
- **Priority:** CANCEL > CLOSE > MODIFY > OPEN. Cancels never starve.

Set `executor.gate_managed = True` when a gate is in front of the executor,
so each call is counted once.

## Data path

- **Depth:** `reqMktDepth(numRows, isSmartDepth)` builds an `OrderBook` per
  symbol and publishes `BookSnapshot` events on a bounded queue. Error 317
  (depth reset) clears the book and publishes an empty snapshot.
- **Prints:** tick-by-tick `AllLast`. With `subscribe_bidask`, tick-by-tick
  `BidAsk` stamps each print with the NBBO at execution, so CVD classifies
  aggressors against the real quote.
- **Reconnects:** a socket drop triggers backoff and full resubscription.
  Watchdogs force a reconnect when books or prints go silent during the
  session window. A single dead symbol is resubscribed alone.
- **Competing sessions:** IBKR error 10197 (another login took the data) is
  reported once. Recovery attempts are rate limited. With IBC configured,
  the feed can send `RECONNECTDATA` after repeated failures.
- **Gap backfill:** after a print outage, 5-second historical bars fill the
  gap as synthetic prints marked `exchange="HIST"`. They go to
  `on_backfill_trades` (wire it to the recorder) and never into live CVD.
- **Metrics:** `LiveL2Metrics` keeps CVD per symbol plus raw and
  distance-weighted book imbalance over the top N levels. Weights halve
  every `half_life_distance` ticks from the best price (every
  `half_life_distance` levels when `tick_size` is unset).
- **Recording:** `record_book` and `record_trade` only append to memory.
  Flushes run in `asyncio.to_thread`, write a new Parquet part per flush,
  and rename atomically. Buffers are capped; overflow drops the oldest rows
  and reports the count at `stop()`.

Recorder layout (Hive partitions, readable by pandas, polars and DuckDB):

```
state/recordings/
  books/symbol=AAPL/date=YYYY-MM-DD/part-<epoch_ns>.parquet    one row per level
  trades/symbol=AAPL/date=YYYY-MM-DD/part-<epoch_ns>.parquet   price, size, exchange, conditions, NBBO
  metrics/symbol=AAPL/date=YYYY-MM-DD/part-<epoch_ns>.parquet  mid, spread, imbalance, CVD
```

## Known limitations

- IBKR order status is polled through `stream_health_loop`. Its push events
  are not wired into the order manager yet.
- Any stop price change counts as risk-increasing and uses cancel-then-place.
- `find_order` cannot tell apart two identical orders placed in the same
  window. It adopts the most recent one.
- Backfilled prints have bar fidelity, not tick fidelity.
- The Schwab daily counter resets on the local calendar day.

## References

- Schwab Trader API: <https://developer.schwab.com/products/trader-api--individual>
- IBKR TWS API: <https://www.interactivebrokers.com/campus/ibkr-api-page/twsapi-doc/>
- ib_insync: <https://github.com/erdewit/ib_insync>
