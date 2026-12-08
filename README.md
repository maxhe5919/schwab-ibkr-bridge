# schwab-ibkr-bridge

Python building blocks for trading through Charles Schwab and Interactive
Brokers: race-safe order execution, and an IBKR Level II data pipeline that
records to Parquet.

> [!WARNING]
> **Market data notice.** You have to use your own market data subscriptions,
> or you might get sued by the exchanges. This repo ships no market data and
> no credentials. Data you record is for your own use. Exchange agreements
> generally forbid redistributing it.

## What you can do with it

- Place, modify and cancel stock and option orders at Schwab or IBKR through one interface.
- Keep order state correct when a fill races a modify, a response is lost, or the stream drops.
- Stay inside Schwab's API limits automatically: 120 order calls per minute, a daily cap, cancels first.
- Stream IBKR Level II books and tick-by-tick prints that recover from disconnects on their own.
- Compute live cumulative volume delta (CVD) and order book imbalance.
- Record books, trades and metrics to Parquet, then study them in pandas, polars or DuckDB.
- Try every order flow in dry run first. Nothing leaves your machine until you pass `--live`.

## Install

Python 3.11 or newer.

```bash
git clone https://github.com/maxhe5919/schwab-ibkr-bridge.git
cd schwab-ibkr-bridge
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env             # secrets
cp global_config.example.json global_config.json   # everything else
```

## Try it now (dry run, no accounts needed)

```bash
python examples/schwab_order.py AAPL 1 100.00                   # submit
python examples/schwab_order.py AAPL 1 100.00 --cancel-after 2  # submit, then cancel
python examples/ibkr_order.py AAPL 1 100.00
```

Each order goes through the full order manager. The broker side is an
in-memory book, so no credentials or network are involved.

## Schwab setup

1. Create an app on the [Schwab Developer Portal](https://developer.schwab.com)
   (Individual Trader API). Set its callback URL to `https://127.0.0.1/`.
2. Put `SCHWAB_APP_KEY` and `SCHWAB_APP_SECRET` in `.env`.
3. Log in. Approve in the browser, then paste the final URL back into the terminal:
   ```bash
   python -m trade_engine.brokers.schwab_login
   ```
   Tokens are saved to `state/schwab_tokens.json`. Access tokens refresh on
   their own. The refresh token expires after 7 days, so repeat this step weekly.
4. Get your account hash and copy both lines into `.env`:
   ```bash
   python examples/schwab_accounts.py
   ```
5. Send a real order. Start with a small limit order far from the market:
   ```bash
   python examples/schwab_order.py AAPL 1 1.00 --cancel-after 5 --live
   ```

## IBKR setup

1. Run TWS or IB Gateway and enable API socket clients in its settings.
2. Set `ibkr.port` in `global_config.json`: 4002 Gateway paper, 4001 Gateway
   live, 7497 TWS paper, 7496 TWS live. Start with paper.
3. Subscribe to market data for the symbols you stream, including Level II
   depth. IBKR caps how many symbols can stream depth at once (three by
   default).
4. Watch live metrics, or record to Parquet:
   ```bash
   python examples/monitor_l2_metrics.py AAPL MSFT
   python examples/record_l2.py AAPL MSFT
   ```
5. Send a paper order: `python examples/ibkr_order.py AAPL 1 1.00 --live`

## Use it in your code

### Orders

```python
import asyncio

from trade_engine.brokers.schwab import SchwabExecutor, SchwabOrderEventStream, SchwabSubmissionCounter
from trade_engine.config import EngineConfig
from trade_engine.execution import OrderManager, SchwabRateGate
from trade_engine.models import BrokerName, RiskBracket, TradeInstruction
from trade_engine.orders import equity_order, option_order


async def main():
    cfg = EngineConfig.from_env()
    tokens = cfg.build_schwab_token_manager()
    counter = SchwabSubmissionCounter(cfg.schwab.counter_path)
    executor = SchwabExecutor(cfg.schwab.account_hash, tokens.get_access_token_sync, counter=counter)

    gate = SchwabRateGate(counter)          # per-minute + daily limits, cancels first
    executor.gate_managed = True            # the gate counts each call, not the executor
    await gate.start()

    oms = OrderManager(executor, broker_name=BrokerName.SCHWAB, rate_gate=gate,
                       on_fill=lambda state, fill: print("filled", fill.quantity, "@", fill.price))
    executor.on_stream_update = oms.ingest_order_update   # account stream is the source of truth
    stream = SchwabOrderEventStream(executor, account_number=cfg.schwab.account_number)
    asyncio.create_task(stream.run_forever())
    asyncio.create_task(oms.stream_health_loop())         # polls if the stream goes quiet

    # Every call below returns at once. Workers talk to the broker.
    coid = oms.submit(equity_order("AAPL", TradeInstruction.BTO, 10,
                                   order_type="LIMIT", limit_price=100.00,
                                   bracket=RiskBracket(take_profit_limit=105.00, stop_loss_stop=97.00)))
    oms.replace_price(coid, limit_price=100.05)
    oms.submit(option_order("AAPL", "2027-01-15", 200, "C", TradeInstruction.BTO, 1,
                            order_type="LIMIT", limit_price=5.00))
    await asyncio.sleep(10)
    print(oms.state(coid).acked_status)
    oms.cancel(coid)
    ...
```

For IBKR, swap in `IBKRExecutor(host, port, client_id)`, call `await executor.connect()`,
and drop the gate and the Schwab stream. Pass `dry_run=True` to either executor
to keep every order in memory.

### Market data

```python
from trade_engine.data import IBKRDepthFeed, LiveL2Metrics, TickRecorder

feed = IBKRDepthFeed(port=4002, client_id=22)
metrics = LiveL2Metrics(levels=5, half_life_distance=2, tick_size=0.01)
recorder = TickRecorder("state/recordings", metrics=metrics)
feed.on_backfill_trades = lambda symbol, prints: [recorder.record_trade(p) for p in prints]

await recorder.start()
await feed.start(["AAPL", "MSFT"])

async for book in feed.events():         # run feed.trades() in a second task the same way
    metrics.update_book(book)
    recorder.record_book(book)
    snap = metrics.snapshot(book.symbol)
    print(book.symbol, book.mid, snap.imbalance.weighted_imbalance)
```

Each queue has one consumer. Call the recorder from the loops that already
read the feed. See [examples/record_l2.py](examples/record_l2.py) for the full version.

Read recordings back:

```python
import pandas as pd
trades = pd.read_parquet("state/recordings/trades/symbol=AAPL/date=2026-01-15")
```

```sql
-- DuckDB
SELECT * FROM read_parquet('state/recordings/metrics/**/*.parquet', hive_partitioning = true);
```

## Housekeeping

Both tools are dry runs unless you pass `--execute`.

```bash
python -m tools.archive_data --dest /path/to/archive --execute   # move recordings older than 14 days
python -m tools.trim_sqlite --backup-dest /path/to/backups --execute   # drop SQLite book snapshots
```

## Configuration

Secrets live in `.env` (see [.env.example](.env.example)). Everything else
lives in `global_config.json` (see [global_config.example.json](global_config.example.json)).
Every key is optional. Defaults and comments are in
[trade_engine/config.py](trade_engine/config.py). Set `GLOBAL_CONFIG_PATH` to
use a config file elsewhere.

## Tests

```bash
python -m unittest discover -s tests -t .
```

The suite covers every order race the manager defends against, rate limits,
token handling, option symbols, reconnects and the recorder. No broker or
gateway is needed.

## How it works

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) covers the order manager rules,
the race scenarios, the rate-limit budget and the data path.

## Disclaimer

Not affiliated with Charles Schwab or Interactive Brokers. This software can
send real orders with real money. Use it at your own risk, start with dry run
and paper accounts, and check every order. Nothing here is investment advice.

## License

[MIT](LICENSE)
