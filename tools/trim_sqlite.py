"""
trim_sqlite.py - reclaim the space book_snapshots take in trade_engine.sqlite3.

The IBKR feed can persist every Nth book snapshot into SQLite
(`ibkr.store_book_snapshots`, off by default). The TickRecorder Parquet files
hold EVERY snapshot at roughly 10x better compression, so the SQLite copy is
a strictly worse duplicate that grows quickly. This tool deletes it.
`order_updates` (the audit trail) is never touched.

Safety model
============
- DRY RUN by default: prints row counts and sizes, changes nothing.
- With --execute: optionally cold-copies the whole DB file to --backup-dest
  first (skip with --no-backup), then DELETEs book_snapshots (all rows, or
  only rows older than --keep-days), then VACUUMs to return the space to the
  filesystem. VACUUM needs free disk roughly equal to the post-delete DB size.
- Refuses to run if another process holds a write lock (stop the feed first).

Run
===
    python -m tools.trim_sqlite                                        # dry run
    python -m tools.trim_sqlite --backup-dest /path/to/backups --execute
    python -m tools.trim_sqlite --keep-days 7 --no-backup --execute
"""
from __future__ import annotations

import argparse
import shutil
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path


def _size_mb(path: Path) -> float:
    return path.stat().st_size / 1e6 if path.exists() else 0.0


def main() -> int:
    p = argparse.ArgumentParser(description="Trim book_snapshots from the SQLite store")
    p.add_argument("--db", default="state/trade_engine.sqlite3")
    p.add_argument("--keep-days", type=int, default=0,
                   help="Keep snapshots newer than N days (0 = delete all; recordings have them anyway)")
    p.add_argument("--backup-dest", default=None,
                   help="Directory for a cold copy of the DB before trimming")
    p.add_argument("--no-backup", action="store_true")
    p.add_argument("--execute", action="store_true", help="Actually trim (default is dry run)")
    args = p.parse_args()

    db_path = Path(args.db)
    if not db_path.exists():
        print(f"{db_path} does not exist", file=sys.stderr)
        return 2

    before_mb = _size_mb(db_path)
    conn = sqlite3.connect(db_path, timeout=3.0)
    try:
        try:
            conn.execute("BEGIN IMMEDIATE")     # fails if another writer is live
            conn.rollback()
        except sqlite3.OperationalError:
            print("Database is locked by another process (feed running?). "
                  "Stop it and rerun.", file=sys.stderr)
            return 1

        total = conn.execute("SELECT COUNT(*) FROM book_snapshots").fetchone()[0]
        cutoff = None
        doomed = total
        if args.keep_days > 0:
            cutoff = (datetime.now(timezone.utc) - timedelta(days=args.keep_days)).isoformat()
            doomed = conn.execute(
                "SELECT COUNT(*) FROM book_snapshots WHERE ts_utc < ?", (cutoff,)).fetchone()[0]
        orders = conn.execute("SELECT COUNT(*) FROM order_updates").fetchone()[0]

        print(f"{db_path}: {before_mb:,.0f} MB")
        print(f"  book_snapshots: {total:,} rows -> deleting {doomed:,}"
              + (f" (older than {args.keep_days}d)" if cutoff else " (all)"))
        print(f"  order_updates:  {orders:,} rows (kept - audit trail)")

        if not args.execute:
            print("\nDRY RUN - nothing changed. Re-run with --execute to trim.")
            return 0

        if not args.no_backup:
            if not args.backup_dest:
                print("Provide --backup-dest (or pass --no-backup explicitly - the "
                      "same period exists in the parquet recordings).", file=sys.stderr)
                return 2
            dest = Path(args.backup_dest)
            dest.mkdir(parents=True, exist_ok=True)
            stamp = datetime.now().strftime("%Y%m%d")
            target = dest / f"trade_engine_{stamp}.sqlite3"
            print(f"backing up to {target} ...")
            shutil.copy2(db_path, target)
            if abs(target.stat().st_size - db_path.stat().st_size) > 0:
                print("backup size mismatch - aborting before any delete", file=sys.stderr)
                return 1

        if cutoff:
            conn.execute("DELETE FROM book_snapshots WHERE ts_utc < ?", (cutoff,))
        else:
            conn.execute("DELETE FROM book_snapshots")
        conn.commit()
        print("vacuuming (this rewrites the file; can take a while) ...")
        conn.execute("VACUUM")
        conn.commit()
    finally:
        conn.close()

    after_mb = _size_mb(db_path)
    print(f"done: {before_mb:,.0f} MB -> {after_mb:,.0f} MB "
          f"(reclaimed {before_mb - after_mb:,.0f} MB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
