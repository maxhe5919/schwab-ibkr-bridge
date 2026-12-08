from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import asdict
from pathlib import Path
from typing import Any

from trade_engine.models import BookSnapshot, OrderUpdate


class SQLiteStore:
    def __init__(self, path: str | Path = "trade_engine.sqlite3") -> None:
        self.path = Path(path)
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None

    def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self.init_schema()

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def init_schema(self) -> None:
        conn = self._require_conn()
        with self._lock:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS book_snapshots (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts_utc TEXT NOT NULL,
                    source TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    best_bid REAL,
                    best_ask REAL,
                    mid REAL,
                    spread REAL,
                    imbalance_5 REAL,
                    bids_json TEXT NOT NULL,
                    asks_json TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_book_snapshots_symbol_ts
                    ON book_snapshots(symbol, ts_utc);

                CREATE TABLE IF NOT EXISTS order_updates (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts_utc TEXT NOT NULL,
                    broker TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    filled_quantity REAL NOT NULL,
                    remaining_quantity REAL NOT NULL,
                    avg_fill_price REAL,
                    message TEXT,
                    raw_json TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_order_updates_order_ts
                    ON order_updates(order_id, ts_utc);
                """
            )
            conn.commit()

    def save_book_snapshot(self, snapshot: BookSnapshot) -> None:
        conn = self._require_conn()
        bids = [asdict(level) for level in snapshot.bids]
        asks = [asdict(level) for level in snapshot.asks]
        with self._lock:
            conn.execute(
                """
                INSERT INTO book_snapshots
                (ts_utc, source, symbol, best_bid, best_ask, mid, spread, imbalance_5, bids_json, asks_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    snapshot.ts_utc.isoformat(),
                    snapshot.source,
                    snapshot.symbol,
                    snapshot.best_bid.price if snapshot.best_bid else None,
                    snapshot.best_ask.price if snapshot.best_ask else None,
                    snapshot.mid,
                    snapshot.spread,
                    snapshot.imbalance(5),
                    json.dumps(bids, separators=(",", ":")),
                    json.dumps(asks, separators=(",", ":")),
                ),
            )
            conn.commit()

    def save_order_update(self, update: OrderUpdate) -> None:
        conn = self._require_conn()
        with self._lock:
            conn.execute(
                """
                INSERT INTO order_updates
                (
                    ts_utc,
                    broker,
                    order_id,
                    status,
                    filled_quantity,
                    remaining_quantity,
                    avg_fill_price,
                    message,
                    raw_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    update.updated_at.isoformat(),
                    update.broker.value,
                    update.order_id,
                    update.status.value,
                    update.filled_quantity,
                    update.remaining_quantity,
                    update.avg_fill_price,
                    update.message,
                    _json_or_none(update.raw),
                ),
            )
            conn.commit()

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            self.connect()
        if self._conn is None:
            raise RuntimeError("SQLiteStore is not connected")
        return self._conn


def _json_or_none(value: Any) -> str | None:
    if value is None:
        return None
    try:
        return json.dumps(value, default=str, separators=(",", ":"))
    except TypeError:
        return json.dumps(str(value))
