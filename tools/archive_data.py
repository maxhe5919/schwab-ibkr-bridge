"""
archive_data.py - move old recording partitions to another drive.

The TickRecorder writes date-partitioned parquet under state/recordings
(trades/, books/, metrics/ - books is by far the heaviest). This tool moves
every partition older than --keep-days to --dest, PRESERVING the exact
symbol=X/date=Y layout, so any reader works on the archive unchanged: just
point it at the archive directory instead.

Safety model
============
- DRY RUN by default: prints what would move and how much. Nothing happens
  without --execute.
- Copy -> verify -> delete, per partition. Verification compares parquet row
  counts (footer metadata only, no full read) between source and destination.
  The source is deleted only after every file in the partition verifies.
- Already-archived partitions (dest exists and verifies) just get their source
  deleted; a mismatched destination is reported and SKIPPED - never
  overwritten, source never deleted.
- Today's and recent partitions (within --keep-days) are never touched, so the
  live recorder keeps its hot data on the fast drive.

Run
===
    python -m tools.archive_data --dest /path/to/archive                # dry run
    python -m tools.archive_data --dest /path/to/archive --execute      # move
    python -m tools.archive_data --dest /path/to/archive --keep-days 30 --execute

Schedule it daily after the close with cron or Windows Task Scheduler.
"""
from __future__ import annotations

import argparse
import shutil
import sys
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

_DATASETS = ("trades", "books", "metrics")


@dataclass
class Plan:
    partitions: list[tuple[Path, Path]] = field(default_factory=list)  # (src, dest)
    total_bytes: int = 0
    skipped: list[str] = field(default_factory=list)


def _partition_date(part_dir: Path) -> str | None:
    name = part_dir.name
    return name.split("=", 1)[1] if name.startswith("date=") else None


def _dir_bytes(d: Path) -> int:
    return sum(f.stat().st_size for f in d.glob("*.parquet"))


def build_plan(src: Path, dest: Path, keep_days: int,
               datasets: tuple[str, ...]) -> Plan:
    cutoff = (date.today() - timedelta(days=keep_days)).isoformat()
    plan = Plan()
    for ds in datasets:
        ds_root = src / ds
        if not ds_root.exists():
            continue
        for sym_dir in sorted(ds_root.glob("symbol=*")):
            for part in sorted(sym_dir.glob("date=*")):
                day = _partition_date(part)
                if day is None or day >= cutoff:
                    continue
                if not any(part.glob("*.parquet")):
                    plan.skipped.append(f"{part} (no parquet files)")
                    continue
                plan.partitions.append((part, dest / ds / sym_dir.name / part.name))
                plan.total_bytes += _dir_bytes(part)
    return plan


def _row_count(f: Path) -> int:
    import pyarrow.parquet as pq
    return pq.ParquetFile(f).metadata.num_rows


def _verify(src_part: Path, dest_part: Path) -> bool:
    """Every source parquet must exist at dest with the same row count."""
    for sf in src_part.glob("*.parquet"):
        df = dest_part / sf.name
        if not df.exists():
            return False
        if sf.stat().st_size != df.stat().st_size or _row_count(sf) != _row_count(df):
            return False
    return True


def archive_partition(src_part: Path, dest_part: Path) -> str:
    """Copy -> verify -> delete one partition. Returns 'moved' | 'deduped' | 'conflict'."""
    if dest_part.exists() and any(dest_part.glob("*.parquet")):
        if _verify(src_part, dest_part):
            shutil.rmtree(src_part)
            return "deduped"          # was already archived; source removed
        return "conflict"             # dest differs - do NOT touch anything
    dest_part.mkdir(parents=True, exist_ok=True)
    for sf in sorted(src_part.glob("*.parquet")):
        shutil.copy2(sf, dest_part / sf.name)
    if not _verify(src_part, dest_part):
        return "conflict"             # copy did not verify - keep the source
    shutil.rmtree(src_part)
    return "moved"


def _cleanup_empty_dirs(src: Path, datasets: tuple[str, ...]) -> None:
    for ds in datasets:
        ds_root = src / ds
        if not ds_root.exists():
            continue
        for sym_dir in ds_root.glob("symbol=*"):
            if not any(sym_dir.iterdir()):
                sym_dir.rmdir()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Archive old recording partitions to another drive")
    parser.add_argument("--src", default="state/recordings")
    parser.add_argument("--dest", required=True,
                        help="Archive root (recordings land in <dest>/<dataset>/symbol=../date=..)")
    parser.add_argument("--keep-days", type=int, default=14,
                        help="Partitions newer than this many days stay in --src (default 14)")
    parser.add_argument("--datasets", default=",".join(_DATASETS),
                        help=f"Comma list from {_DATASETS}")
    parser.add_argument("--execute", action="store_true",
                        help="Actually move data (default is a dry run)")
    args = parser.parse_args()

    src = Path(args.src).resolve()
    dest = Path(args.dest).resolve()
    if not src.exists():
        print(f"src {src} does not exist", file=sys.stderr)
        return 2
    if src in dest.parents or dest in src.parents or src == dest:
        print("src and dest must not contain each other", file=sys.stderr)
        return 2
    datasets = tuple(d.strip() for d in args.datasets.split(",") if d.strip())

    plan = build_plan(src, dest, args.keep_days, datasets)
    gb = plan.total_bytes / 1e9
    for s in plan.skipped:
        print(f"skip: {s}")
    if not plan.partitions:
        print(f"Nothing older than {args.keep_days} days under {src}. Done.")
        return 0

    if not args.execute:
        for sp, dp in plan.partitions:
            print(f"would move {sp}  ->  {dp}")
        print(f"\nDRY RUN: {len(plan.partitions)} partitions, {gb:.2f} GB. "
              f"Re-run with --execute to move.")
        return 0

    moved = deduped = conflicts = 0
    for sp, dp in plan.partitions:
        outcome = archive_partition(sp, dp)
        print(f"{outcome:8s} {sp}")
        if outcome == "moved":
            moved += 1
        elif outcome == "deduped":
            deduped += 1
        else:
            conflicts += 1
    _cleanup_empty_dirs(src, datasets)
    print(f"\n{moved} moved, {deduped} already archived (source removed), "
          f"{conflicts} conflicts, {gb:.2f} GB planned.")
    if conflicts:
        print("Conflicting partitions were left untouched at both ends - "
              "inspect them manually before re-running.", file=sys.stderr)
    return 1 if conflicts else 0


if __name__ == "__main__":
    raise SystemExit(main())
