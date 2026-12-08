"""
Configuration loader.

Non-secret settings come from ``global_config.json`` in the repository root
(override the path with the ``GLOBAL_CONFIG_PATH`` environment variable).
Secrets come only from environment variables or a local ``.env`` file.

Defaults live in one place: the dataclass field defaults below. Any key in
``global_config.json`` overrides the matching field. Unknown keys log a
warning so a typo never fails silently. Keys starting with ``_`` are treated
as comments.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field, fields, is_dataclass
from pathlib import Path
from typing import TypeVar

log = logging.getLogger(__name__)

try:
    from dotenv import load_dotenv  # type: ignore[import-not-found]
    load_dotenv()  # harmless if .env is missing
except ImportError:
    pass


T = TypeVar("T")


@dataclass(slots=True)
class IBKRConfig:
    host: str = "127.0.0.1"
    # IB Gateway paper = 4002, IB Gateway live = 4001,
    # TWS paper = 7497, TWS live = 7496
    port: int = 4002
    client_id_data: int = 22
    client_id_execution: int = 11
    depth_rows: int = 20
    smart_depth: bool = True
    subscribe_trades: bool = True
    # Tick-by-tick NBBO: the exact bid/ask on every print, used for CVD
    # classification. Costs one extra market data line per symbol.
    subscribe_bidask: bool = True
    # Also persist every Nth book snapshot to SQLite. Off by default because
    # the Parquet recorder captures every snapshot far more compactly.
    store_book_snapshots: bool = False
    # Reconnect when every subscribed book is silent this long during regular
    # hours (a half-dead session where the socket stays up). 0 disables.
    data_silence_reconnect_seconds: float = 90.0
    # Resubscribe or reconnect when books update but no trade print arrives
    # this long during regular hours. 0 disables.
    trade_silence_reconnect_seconds: float = 180.0
    # After a print outage of at least this long, fetch 5 second bars for the
    # gap so the recorded day stays continuous. 0 disables.
    backfill_after_gap_seconds: float = 120.0
    # Upper bound between recovery attempts once a stream is dead.
    # 0 means uncapped exponential backoff.
    recovery_interval_seconds: float = 180.0
    # Optional IBC command server port. After `ibc_reconnect_after` failed
    # recoveries the feed sends RECONNECTDATA so IB Gateway rebuilds its data
    # farm connections.
    ibc_command_port: int = 0
    ibc_reconnect_after: int = 3


@dataclass(slots=True)
class L2MetricsConfig:
    levels: int = 5
    half_life_distance: float | None = None
    tick_size: float | None = None


@dataclass(slots=True)
class SessionConfig:
    timezone: str = "America/New_York"
    start_time: str = "09:30"
    end_time: str = "16:00"
    # The order manager polls REST for active orders when the Schwab account
    # activity stream is silent longer than this.
    stream_silence_seconds: float = 5.0


@dataclass(slots=True)
class RecorderConfig:
    """Tick recorder: writes partitioned Parquet for offline analysis."""

    base_dir: str = "state/recordings"
    flush_interval_seconds: float = 2.0
    flush_batch_size: int = 5000
    # Write even a small buffer after this long so today's files stay fresh.
    flush_max_age_seconds: float = 30.0
    max_buffer_size: int = 200_000
    sample_metrics_every_n_books: int = 1
    compression: str = "zstd"
    # Record regular trading hours only, so daily volumes are comparable no
    # matter when the process started. Starts 1s early so 09:30:00 prints
    # are never missed.
    rth_only: bool = True
    rth_start: str = "09:29:59"
    rth_end: str = "16:00:00"


@dataclass(slots=True)
class SchwabConfig:
    """
    Knobs (thresholds, paths, throttle) come from global_config.json["schwab"].
    Secrets (app key, app secret, tokens, account ids) come from env vars only.
    """

    # --- knobs (overridable via global_config.json["schwab"]) -----------
    token_store_path: str = "state/schwab_tokens.json"
    counter_path: str = "state/schwab_order_counter.json"
    opening_threshold: int = 3900
    hard_threshold: int = 3950
    order_rate_per_minute: int = 120
    poll_interval_seconds: float = 1.0
    # --- secrets (env-only) ---------------------------------------------
    app_key: str = ""
    app_secret: str = ""
    refresh_token: str = ""
    account_hash: str = ""
    account_number: str = ""
    access_token: str = ""  # rarely set directly; the token manager mints it

    @classmethod
    def from_global(cls, global_config: dict) -> "SchwabConfig":
        """Knobs from global_config.json["schwab"], secrets from env only."""
        overlay = _overlay(cls, global_config.get("schwab"))
        return cls(
            token_store_path=overlay.token_store_path,
            counter_path=overlay.counter_path,
            opening_threshold=overlay.opening_threshold,
            hard_threshold=overlay.hard_threshold,
            order_rate_per_minute=overlay.order_rate_per_minute,
            poll_interval_seconds=overlay.poll_interval_seconds,
            app_key=os.environ.get("SCHWAB_APP_KEY", ""),
            app_secret=os.environ.get("SCHWAB_APP_SECRET", ""),
            refresh_token=os.environ.get("SCHWAB_REFRESH_TOKEN", ""),
            account_hash=os.environ.get("SCHWAB_ACCOUNT_HASH", ""),
            account_number=os.environ.get("SCHWAB_ACCOUNT_NUMBER", ""),
            access_token=os.environ.get("SCHWAB_ACCESS_TOKEN", ""),
        )

    def build_token_manager(self):
        """Imported lazily so this module stays light when Schwab is unused."""
        from trade_engine.brokers.schwab_auth import SchwabTokenManager
        return SchwabTokenManager(
            app_key=self.app_key,
            app_secret=self.app_secret,
            refresh_token=self.refresh_token,
            access_token=self.access_token or None,
            token_store_path=self.token_store_path or None,
        )


@dataclass(slots=True)
class EngineConfig:
    symbols: list[str] = field(default_factory=lambda: ["AAPL"])
    broker: str = "SCHWAB"
    sqlite_path: str | None = "state/trade_engine.sqlite3"
    session: SessionConfig = field(default_factory=SessionConfig)
    ibkr: IBKRConfig = field(default_factory=IBKRConfig)
    schwab: SchwabConfig = field(default_factory=SchwabConfig)
    recorder: RecorderConfig = field(default_factory=RecorderConfig)
    l2_metrics: L2MetricsConfig = field(default_factory=L2MetricsConfig)

    @property
    def market_data_symbols(self) -> list[str]:
        return _unique_symbols(self.symbols)

    @classmethod
    def from_env(cls) -> "EngineConfig":
        global_config = _load_global_config()

        broker = str(global_config.get("broker", cls.__dataclass_fields__["broker"].default)).upper()
        if broker not in {"SCHWAB", "IBKR"}:
            raise ValueError("global_config.json broker must be SCHWAB or IBKR")

        sqlite = global_config.get("sqlite_path", cls.__dataclass_fields__["sqlite_path"].default)
        return cls(
            symbols=_symbols_from_config(global_config.get("symbols"), default=["AAPL"]),
            broker=broker,
            sqlite_path=str(sqlite) if sqlite else None,
            session=_overlay(SessionConfig, global_config.get("session")),
            ibkr=_overlay(IBKRConfig, global_config.get("ibkr")),
            schwab=SchwabConfig.from_global(global_config),
            recorder=_overlay(RecorderConfig, global_config.get("recorder")),
            l2_metrics=_overlay(L2MetricsConfig, global_config.get("l2_metrics")),
        )

    def build_schwab_token_manager(self):
        """Build a SchwabTokenManager from this config."""
        return self.schwab.build_token_manager()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _overlay(cls: type[T], raw: dict | None) -> T:
    """
    Build a dataclass from its own field defaults, overriding only the keys
    present in `raw`. Unknown keys (other than `_`-prefixed comments) log a
    warning so config typos never fail silently.
    """
    if not is_dataclass(cls):
        raise TypeError(f"{cls!r} is not a dataclass")
    if not raw:
        return cls()  # type: ignore[call-arg]
    valid = {f.name for f in fields(cls)}
    unknown = [str(k) for k in raw if k not in valid and not str(k).startswith("_")]
    if unknown:
        log.warning(
            "Ignoring unknown config key(s) for %s: %s",
            cls.__name__,
            ", ".join(sorted(unknown)),
        )
    kwargs = {k: v for k, v in raw.items() if k in valid}
    return cls(**kwargs)  # type: ignore[call-arg]


def _load_global_config() -> dict:
    configured = os.environ.get("GLOBAL_CONFIG_PATH")
    if configured:
        path = Path(configured)
        if not path.is_absolute():
            path = Path.cwd() / path
    else:
        path = Path(__file__).resolve().parents[1] / "global_config.json"
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"global_config.json at {path} is not valid JSON: {exc}") from exc


def _symbols_from_config(value: object, *, default: list[str] | None = None) -> list[str]:
    if default is None:
        default = ["AAPL"]
    if value is None:
        return list(default)
    if isinstance(value, str):
        return _unique_symbols((s.strip().upper() for s in value.split(",") if s.strip()), default=default)
    if isinstance(value, list):
        return _unique_symbols((str(s).strip().upper() for s in value if str(s).strip()), default=default)
    return list(default)


def _unique_symbols(values, *, default: list[str] | None = None) -> list[str]:
    seen: set[str] = set()
    symbols: list[str] = []
    for value in values:
        symbol = str(value).strip().upper()
        if not symbol or symbol in seen:
            continue
        seen.add(symbol)
        symbols.append(symbol)
    return symbols or (list(default) if default is not None else [])
