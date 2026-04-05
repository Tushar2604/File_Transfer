"""Concurrent transfer engine with journal, retries, and rate limiting."""

from __future__ import annotations

import io
import logging
import os
import stat
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import TYPE_CHECKING, Dict, Optional, Tuple

from journal import Journal

if TYPE_CHECKING:
    from progress import ProgressTracker

import checksum


class TokenBucket:
    """Thread-safe token bucket for byte-rate throttling."""

    def __init__(self, rate_bytes_per_sec: float, burst_seconds: float = 1.0) -> None:
        """
        Args:
            rate_bytes_per_sec: Sustained throughput cap (bytes per second).
            burst_seconds: Initial burst capacity multiplier.
        """
        self._rate = max(0.0, float(rate_bytes_per_sec))
        self._capacity = self._rate * max(0.1, float(burst_seconds))
        self._tokens = self._capacity
        self._last = time.monotonic()
        self._lock = threading.Lock()

    def consume(self, num_bytes: int) -> None:
        """
        Block until ``num_bytes`` worth of tokens are available, then deduct.

        Args:
            num_bytes: Bytes about to be read or written.
        """
        if self._rate <= 0 or num_bytes <= 0:
            return
        remaining = int(num_bytes)
        while remaining > 0:
            sleep_for: float
            with self._lock:
                now = time.monotonic()
                elapsed = now - self._last
                self._last = now
                self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
                if self._tokens >= remaining:
                    self._tokens -= remaining
                    return
                need = remaining - int(self._tokens)
                self._tokens = 0.0
                sleep_for = need / self._rate if self._rate > 0 else 0.0
            time.sleep(min(max(sleep_for, 0.0), 0.25))


class TransferEngine:
    """
    Orchestrates recursive file transfer with hashing, verification, and journal state.

    Workers are threads (``ThreadPoolExecutor``). Files are processed largest-first
    using the journal's ordering.
    """

    def __init__(
        self,
        source_root: Path,
        dest_root: Path,
        journal: Journal,
        workers: int,
        chunk_mb: int,
        rate_limit_mbps: Optional[float],
        logger: logging.Logger,
        dry_run: bool,
        verify_only: bool,
    ) -> None:
        """
        Args:
            source_root: Root directory to read from.
            dest_root: Root directory to write under.
            journal: Persistent ``Journal`` instance.
            workers: Thread pool size (1..16).
            chunk_mb: Requested chunk size in MB (aligned to 8 MiB minimum).
            rate_limit_mbps: Optional cap in MiB/s.
            logger: Configured logger.
            dry_run: If True, scan only; no transfers or journal mutations from scan.
            verify_only: If True, verify ``done`` rows against destination only.
        """
        self._source_root = Path(source_root)
        self._dest_root = Path(dest_root)
        self._journal = journal
        self._workers = max(1, min(16, workers))
        self._chunk_bytes = checksum.aligned_chunk_bytes(chunk_mb)
        self._logger = logger
        self._dry_run = dry_run
        self._verify_only = verify_only
        self._bucket: Optional[TokenBucket] = None
        if rate_limit_mbps is not None and rate_limit_mbps > 0:
            rate_bps = float(rate_limit_mbps) * 1024.0 * 1024.0
            self._bucket = TokenBucket(rate_bps, burst_seconds=1.0)
        self._failures: int = 0
        self._fail_lock = threading.Lock()

    def _throttle(self, n: int) -> None:
        if self._bucket is not None:
            self._bucket.consume(n)

    def _record_failure(self) -> None:
        with self._fail_lock:
            self._failures += 1

    @property
    def failure_count(self) -> int:
        """Number of files that failed after all retries."""
        return self._failures

    def scan_tree(self) -> Tuple[int, int]:
        """
        Walk the source tree, optionally recording pending rows in the journal.

        Returns:
            ``(file_count, total_bytes)`` for regular files.

        Raises:
            OSError, PermissionError: If the tree cannot be read.
        """
        count = 0
        total_bytes = 0
        for dirpath, dirnames, filenames in os.walk(
            self._source_root, followlinks=False
        ):
            for name in filenames:
                full = Path(dirpath) / name
                try:
                    st = full.lstat()
                except OSError as exc:
                    self._logger.warning("stat failed for %s: %s", full, exc)
                    continue
                except PermissionError as exc:
                    self._logger.warning("permission denied stat %s: %s", full, exc)
                    continue
                if not stat.S_ISREG(st.st_mode):
                    continue
                try:
                    rel = full.relative_to(self._source_root).as_posix()
                except ValueError:
                    continue
                size = int(st.st_size)
                count += 1
                total_bytes += size
                if not self._dry_run and not self._verify_only:
                    self._journal.upsert_pending(rel, size)
        return count, total_bytes

    def _abs_src(self, relpath: str) -> Path:
        return self._source_root / Path(relpath)

    def _abs_dst(self, relpath: str) -> Path:
        return self._dest_root / Path(relpath)

    def _fsync_path(self, path: Path) -> None:
        """Ensure directory data for a regular file is flushed to stable storage."""
        try:
            fd = os.open(str(path), os.O_RDWR)
        except OSError:
            return
        except PermissionError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        except PermissionError:
            pass
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def _safe_unlink(self, path: Path) -> None:
        try:
            if path.exists():
                path.unlink()
        except OSError:
            pass
        except PermissionError:
            pass

    def _verify_one(self, relpath: str, expected_hex: Optional[str]) -> None:
        """Verify an already-transferred file on disk."""
        dst = self._abs_dst(relpath)
        if not expected_hex:
            self._logger.error("verify skip relpath=%s (no checksum in journal)", relpath)
            self._record_failure()
            return
        self._logger.info("verify-only relpath=%s", relpath)
        try:
            if not dst.is_file():
                self._logger.error("verify missing dest %s", dst)
                self._record_failure()
                return
            ok = checksum.verify_written_file(
                str(dst),
                expected_hex,
                self._chunk_bytes,
                use_mmap_verify=sys.platform == "linux",
                throttle=self._throttle,
            )
        except PermissionError as exc:
            self._logger.error("verify permission %s: %s", dst, exc)
            self._record_failure()
            return
        except OSError as exc:
            self._logger.error("verify I/O %s: %s", dst, exc)
            self._record_failure()
            return
        except IOError as exc:
            self._logger.error("verify I/O %s: %s", dst, exc)
            self._record_failure()
            return
        if ok:
            self._logger.info(
                "verify ok relpath=%s checksum=%s", relpath, expected_hex
            )
        else:
            self._logger.error(
                "verify failed relpath=%s expected=%s", relpath, expected_hex
            )
            self._record_failure()

    def run(self) -> None:
        """
        Execute verify-only mode or full transfer using the thread pool.

        Raises:
            OSError, PermissionError: Propagated from scan if applicable.
        """
        if self._verify_only:
            rows = self._journal.list_done()
            total_files = len(rows)
            total_bytes = sum(int(r["file_size"]) for r in rows)
            from progress import ProgressTracker

            prog = ProgressTracker(total_files, total_bytes)
            try:
                with ThreadPoolExecutor(
                    max_workers=self._workers,
                    thread_name_prefix="xfer",
                ) as ex:
                    futures: Dict[object, int] = {}
                    for row in rows:
                        rel = str(row["relpath"])
                        hx = row["checksum_hex"]
                        if hx is not None:
                            hx = str(hx)
                        size = int(row["file_size"])
                        fut = ex.submit(self._verify_one, rel, hx)
                        futures[fut] = size
                    for fut in as_completed(futures):
                        fut.result()
                        prog.update(futures[fut])
            finally:
                prog.close()
            return

        file_count, byte_total = self.scan_tree()

        if self._dry_run:
            self._logger.info(
                "dry-run: %s files, %s bytes (no transfers)",
                file_count,
                byte_total,
            )
            return

        rows = self._journal.list_work_queue()
        total_files = len(rows)
        total_bytes = sum(int(r["file_size"]) for r in rows)

        from progress import ProgressTracker

        prog = ProgressTracker(total_files, total_bytes)
        try:
            with ThreadPoolExecutor(
                max_workers=self._workers,
                thread_name_prefix="xfer",
            ) as ex:
                futs = [
                    ex.submit(self._transfer_and_track, str(r["relpath"]), int(r["file_size"]), prog)
                    for r in rows
                ]
                for fut in as_completed(futs):
                    fut.result()
        finally:
            prog.close()

    def _transfer_and_track(
        self,
        relpath: str,
        file_size: int,
        prog: "ProgressTracker",
    ) -> None:
        """Wrapper to update progress after each file."""
        try:
            digest = self._transfer_file_compute_digest(relpath, file_size)
            if digest is not None:
                self._journal.mark_done(relpath, digest)
                self._logger.info(
                    "success relpath=%s checksum=%s", relpath, digest
                )
            prog.update(file_size)
        except Exception as exc:
            self._logger.exception("unexpected error relpath=%s: %s", relpath, exc)
            self._journal.mark_failed(relpath, str(exc))
            self._record_failure()
            prog.update(file_size)

    def _transfer_file_compute_digest(self, relpath: str, file_size: int) -> Optional[str]:
        """
        Transfer file with retries; return checksum hex on success, else None.

        Replaces ``_transfer_file`` logic without double mark_done.
        """
        self._logger.info("start file relpath=%s size=%s", relpath, file_size)
        self._journal.mark_in_progress(relpath)
        last_err = ""
        digest_ok: Optional[str] = None
        for attempt in range(1, 4):
            if attempt > 1:
                self._logger.warning(
                    "retry relpath=%s attempt=%s/3", relpath, attempt
                )
            ok, err, digest = self._transfer_one_attempt_with_digest(relpath, file_size)
            if ok and digest is not None:
                digest_ok = digest
                return digest_ok
            last_err = err or "unknown"
            self._logger.error(
                "failure relpath=%s attempt=%s err=%s", relpath, attempt, last_err
            )
            partial = self._abs_dst(relpath)
            self._safe_unlink(partial)

        self._journal.mark_failed(relpath, last_err)
        self._record_failure()
        self._logger.error(
            "gave up relpath=%s after 3 attempts: %s", relpath, last_err
        )
        return None

    def _transfer_one_attempt_with_digest(
        self,
        relpath: str,
        expected_size: int,
    ) -> Tuple[bool, str, Optional[str]]:
        """Like ``_transfer_one_attempt`` but returns digest for journaling."""
        src_path = self._abs_src(relpath)
        dst_final = self._abs_dst(relpath)
        tmp_name = f".{dst_final.name}.tmp.{os.getpid()}.{uuid.uuid4().hex}"
        dst_tmp = dst_final.with_name(tmp_name)

        try:
            if not src_path.is_file():
                return False, f"source missing or not a file: {src_path}", None
        except OSError as exc:
            return False, f"source check failed: {exc}", None

        try:
            dst_final.parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            return False, f"mkdir dest failed: {exc}", None
        except PermissionError as exc:
            return False, f"mkdir dest permission: {exc}", None

        digest_src: str
        try:
            if sys.platform == "linux":
                digest_src = checksum.hash_and_copy_mmap_linux(
                    str(src_path),
                    str(dst_tmp),
                    self._chunk_bytes,
                    self._throttle,
                )
            else:
                with open(src_path, "rb", buffering=0) as raw_in, open(
                    dst_tmp, "wb", buffering=0
                ) as raw_out:
                    buf_in = io.BufferedReader(raw_in, buffer_size=self._chunk_bytes)
                    buf_out = io.BufferedWriter(raw_out, buffer_size=self._chunk_bytes)
                    try:
                        digest_src = checksum.hash_and_copy_stream(
                            buf_in,
                            buf_out,
                            self._chunk_bytes,
                            self._throttle,
                        )
                    finally:
                        buf_out.flush()
        except PermissionError as exc:
            self._safe_unlink(dst_tmp)
            return False, f"read/write permission: {exc}", None
        except OSError as exc:
            self._safe_unlink(dst_tmp)
            return False, f"I/O error during copy: {exc}", None
        except IOError as exc:
            self._safe_unlink(dst_tmp)
            return False, f"I/O error during copy: {exc}", None

        self._fsync_path(dst_tmp)

        try:
            os.replace(str(dst_tmp), str(dst_final))
        except OSError as exc:
            self._safe_unlink(dst_tmp)
            return False, f"atomic replace failed: {exc}", None
        except PermissionError as exc:
            self._safe_unlink(dst_tmp)
            return False, f"atomic replace permission: {exc}", None

        try:
            st = os.stat(dst_final)
            if int(st.st_size) != expected_size:
                self._safe_unlink(dst_final)
                return (
                    False,
                    f"size mismatch after write: got {st.st_size}, expected "
                    f"{expected_size}",
                    None,
                )
        except OSError as exc:
            self._safe_unlink(dst_final)
            return False, f"stat destination failed: {exc}", None

        use_mmap = sys.platform == "linux"
        try:
            ok = checksum.verify_written_file(
                str(dst_final),
                digest_src,
                self._chunk_bytes,
                use_mmap_verify=use_mmap,
                throttle=self._throttle,
            )
        except PermissionError as exc:
            self._safe_unlink(dst_final)
            return False, f"verify read permission: {exc}", None
        except OSError as exc:
            self._safe_unlink(dst_final)
            return False, f"verify read failed: {exc}", None
        except IOError as exc:
            self._safe_unlink(dst_final)
            return False, f"verify read failed: {exc}", None

        if not ok:
            self._safe_unlink(dst_final)
            return False, "checksum mismatch after write", None

        try:
            os.unlink(str(src_path))
        except PermissionError as exc:
            return False, f"source delete permission (dest committed): {exc}", None
        except OSError as exc:
            return False, f"source delete failed (dest committed): {exc}", None

        return True, "", digest_src
