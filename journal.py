"""SQLite-backed transfer journal for resume and crash recovery."""

from __future__ import annotations

import sqlite3
import threading
import time
from enum import Enum
from pathlib import Path
from typing import Any, Iterable, List, Optional, Tuple


class TransferStatus(str, Enum):
    """Lifecycle states for a file in the journal."""

    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    DONE = "done"
    FAILED = "failed"


class Journal:
    """
    Thread-safe SQLite journal tracking per-file transfer state.

    A single sqlite connection is guarded by a lock because workers run in
    different threads.
    """

    def __init__(self, db_path: Path) -> None:
        """
        Open or create the journal database.

        Args:
            db_path: Path to the SQLite file (created if missing).
        """
        self._path = Path(db_path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(
            str(self._path),
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._init_schema()

    def _init_schema(self) -> None:
        """Create tables and indexes if they do not exist."""
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS transfers (
                relpath TEXT NOT NULL PRIMARY KEY,
                file_size INTEGER NOT NULL,
                status TEXT NOT NULL,
                checksum_hex TEXT,
                error_message TEXT,
                updated_at REAL NOT NULL
            );
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_transfers_status ON transfers(status);"
        )

    @property
    def path(self) -> Path:
        """Filesystem path of the SQLite database."""
        return self._path

    def close(self) -> None:
        """Close the database connection."""
        with self._lock:
            self._conn.close()

    def upsert_pending(
        self,
        relpath: str,
        file_size: int,
    ) -> None:
        """
        Insert or refresh a row as pending (scan phase).

        Does not downgrade completed rows.
        """
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO transfers (relpath, file_size, status, checksum_hex,
                    error_message, updated_at)
                VALUES (?, ?, ?, NULL, NULL, ?)
                ON CONFLICT(relpath) DO UPDATE SET
                    file_size = excluded.file_size,
                    updated_at = excluded.updated_at
                WHERE transfers.status NOT IN ('done');
                """,
                (relpath, file_size, TransferStatus.PENDING.value, now),
            )

    def mark_in_progress(self, relpath: str) -> None:
        """Mark a file as actively being transferred."""
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                UPDATE transfers SET status = ?, updated_at = ?
                WHERE relpath = ?;
                """,
                (TransferStatus.IN_PROGRESS.value, now, relpath),
            )

    def mark_done(self, relpath: str, checksum_hex: str) -> None:
        """Persist successful completion and checksum."""
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                UPDATE transfers SET
                    status = ?,
                    checksum_hex = ?,
                    error_message = NULL,
                    updated_at = ?
                WHERE relpath = ?;
                """,
                (TransferStatus.DONE.value, checksum_hex, now, relpath),
            )

    def mark_failed(self, relpath: str, message: str) -> None:
        """Record a terminal failure for a file."""
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                UPDATE transfers SET
                    status = ?,
                    error_message = ?,
                    updated_at = ?
                WHERE relpath = ?;
                """,
                (TransferStatus.FAILED.value, message[:2048], now, relpath),
            )

    def get_row(self, relpath: str) -> Optional[sqlite3.Row]:
        """Return a single row or None."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT * FROM transfers WHERE relpath = ?;", (relpath,)
            )
            return cur.fetchone()

    def list_work_queue(self) -> List[sqlite3.Row]:
        """
        Return rows that need processing: pending, failed, or in_progress.

        ``done`` entries are omitted (resume skip).
        """
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT * FROM transfers
                WHERE status IN (?, ?, ?)
                ORDER BY file_size DESC;
                """,
                (
                    TransferStatus.PENDING.value,
                    TransferStatus.FAILED.value,
                    TransferStatus.IN_PROGRESS.value,
                ),
            )
            return list(cur.fetchall())

    def list_done(self) -> List[sqlite3.Row]:
        """Return all completed rows (for verify-only)."""
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT * FROM transfers WHERE status = ?
                ORDER BY file_size DESC;
                """,
                (TransferStatus.DONE.value,),
            )
            return list(cur.fetchall())

    def count_by_status(self) -> Tuple[int, int, int, int]:
        """Return counts for pending, in_progress, failed, done."""
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT status, COUNT(*) FROM transfers GROUP BY status;
                """
            )
            counts = {row[0]: row[1] for row in cur.fetchall()}
        return (
            counts.get(TransferStatus.PENDING.value, 0),
            counts.get(TransferStatus.IN_PROGRESS.value, 0),
            counts.get(TransferStatus.FAILED.value, 0),
            counts.get(TransferStatus.DONE.value, 0),
        )

    def clear_non_done(self) -> None:
        """Remove rows that are not done (optional maintenance)."""
        with self._lock:
            self._conn.execute(
                "DELETE FROM transfers WHERE status != ?;",
                (TransferStatus.DONE.value,),
            )

    def execute_many(self, sql: str, seq_of_params: Iterable[Any]) -> None:
        """Run executemany under the journal lock."""
        with self._lock:
            self._conn.executemany(sql, seq_of_params)

    def vacuum(self) -> None:
        """Reclaim space in the SQLite file."""
        with self._lock:
            self._conn.execute("VACUUM;")
