#!/usr/bin/env python3
"""
Command-line entry point for verified, resumable bulk file transfer.

Moves data from a source tree to a destination tree with per-file SHA-256,
atomic writes, SQLite journaling, and threaded concurrency.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

import checksum
from engine import TransferEngine
from journal import Journal


def configure_logging() -> logging.Logger:
    """
    Configure root logger with file and console handlers.

    Returns:
        The named logger used by the transfer engine.
    """
    log = logging.getLogger("transfer")
    log.setLevel(logging.INFO)
    log.propagate = False
    fmt = logging.Formatter(
        "%(asctime)s %(levelname)s [%(threadName)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    fh = logging.FileHandler("transfer.log", encoding="utf-8")
    fh.setFormatter(fmt)
    ch = logging.StreamHandler(sys.stderr)
    ch.setFormatter(fmt)
    log.handlers.clear()
    log.addHandler(fh)
    log.addHandler(ch)
    return log


def snapshot_journal_sendfile(
    journal_path: Path,
    dest_root: Path,
    max_chunk_bytes: int,
    logger: logging.Logger,
) -> None:
    """
    Best-effort copy of the SQLite journal to the destination using sendfile.

    On Linux this exercises ``os.sendfile`` for a zero-copy auxiliary copy.
    The main data path still hashes during user-visible reads; this snapshot is
    unhashed metadata backup only.

    Args:
        journal_path: Path to ``transfer_journal.sqlite``.
        dest_root: Destination root directory.
        max_chunk_bytes: Upper bound for each ``sendfile`` call.
        logger: Logger for diagnostics.
    """
    if sys.platform != "linux" or not hasattr(os, "sendfile"):
        return
    try:
        if not journal_path.is_file():
            return
        dest_root.mkdir(parents=True, exist_ok=True)
        snap = dest_root / ".transfer_journal.snapshot.sqlite"
        n = checksum.sendfile_copy_linux(
            str(journal_path),
            str(snap),
            max_chunk_bytes,
        )
        logger.info("journal snapshot via sendfile: %s bytes -> %s", n, snap)
    except OSError as exc:
        logger.debug("journal sendfile snapshot skipped: %s", exc)
    except PermissionError as exc:
        logger.debug("journal sendfile snapshot permission: %s", exc)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Build and parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description=(
            "Production-grade verified file transfer with SQLite journal, "
            "SHA-256, atomic writes, and threaded I/O."
        )
    )
    parser.add_argument(
        "--source",
        default="/source_ssd/",
        help="Source directory root (default: /source_ssd/)",
    )
    parser.add_argument(
        "--dest",
        default="/destination_hdd/",
        help="Destination directory root (default: /destination_hdd/)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Thread pool size (default: 4, max: 16)",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=32,
        metavar="MB",
        help="Chunk size in MB, raised to >=8 MiB and 8 MiB-aligned (default: 32)",
    )
    parser.add_argument(
        "--rate-limit",
        type=float,
        default=None,
        metavar="MB/s",
        help="Optional throughput cap in MiB/s (token bucket)",
    )
    parser.add_argument(
        "--journal",
        type=str,
        default="transfer_journal.sqlite",
        help="SQLite journal path relative to CWD unless absolute (default: transfer_journal.sqlite)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Scan source and report counts; no journal writes from scan, no transfers",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Re-verify destination files for rows marked done in the journal",
    )
    args = parser.parse_args(argv)
    if args.dry_run and args.verify_only:
        parser.error("--dry-run and --verify-only are mutually exclusive")
    if args.workers < 1 or args.workers > 16:
        parser.error("--workers must be between 1 and 16")
    if args.chunk_size < 1:
        parser.error("--chunk-size must be at least 1")
    return args


def main(argv: list[str] | None = None) -> int:
    """
    Program entry point.

    Args:
        argv: Optional argument list (defaults to ``sys.argv[1:]``).

    Returns:
        0 if all work succeeded, 1 if any file failed or fatal error.
    """
    args = parse_args(argv)
    logger = configure_logging()
    source = Path(args.source)
    dest = Path(args.dest)
    journal_path = Path(args.journal)
    if not journal_path.is_absolute():
        journal_path = Path.cwd() / journal_path

    workers = max(1, min(16, int(args.workers)))
    chunk_bytes = checksum.aligned_chunk_bytes(int(args.chunk_size))
    sendfile_chunk = min(chunk_bytes, 256 * 1024 * 1024)

    if not args.verify_only:
        try:
            if not source.is_dir():
                logger.error("source is not a directory: %s", source)
                return 1
        except OSError as exc:
            logger.error("cannot access source %s: %s", source, exc)
            return 1
        except PermissionError as exc:
            logger.error("permission denied on source %s: %s", source, exc)
            return 1

    if not args.dry_run and not args.verify_only:
        try:
            dest.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            logger.error("cannot create destination %s: %s", dest, exc)
            return 1
        except PermissionError as exc:
            logger.error("permission denied on destination %s: %s", dest, exc)
            return 1

    if args.dry_run:
        journal = Journal(Path(":memory:"))
    else:
        journal = Journal(journal_path)
    engine = TransferEngine(
        source_root=source,
        dest_root=dest,
        journal=journal,
        workers=workers,
        chunk_mb=int(args.chunk_size),
        rate_limit_mbps=args.rate_limit,
        logger=logger,
        dry_run=bool(args.dry_run),
        verify_only=bool(args.verify_only),
    )
    exit_code = 0
    try:
        try:
            engine.run()
        except OSError as exc:
            logger.error("fatal OSError: %s", exc)
            exit_code = 1
        except PermissionError as exc:
            logger.error("fatal PermissionError: %s", exc)
            exit_code = 1
        except IOError as exc:
            logger.error("fatal IOError: %s", exc)
            exit_code = 1
        if engine.failure_count > 0:
            exit_code = 1
        logger.info(
            "finished failures=%s exit=%s",
            engine.failure_count,
            exit_code,
        )
    finally:
        if not args.dry_run and not args.verify_only:
            snapshot_journal_sendfile(journal_path, dest, sendfile_chunk, logger)
        journal.close()
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
