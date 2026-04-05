"""Progress reporting with tqdm when installed, else a simple text fallback."""

from __future__ import annotations

import sys
import time
from typing import Optional


class ProgressTracker:
    """
    Aggregate progress: file counts, bytes, speed, ETA.

    Uses ``tqdm`` if importable; otherwise prints periodic status lines.
    """

    def __init__(self, total_files: int, total_bytes: int) -> None:
        """
        Args:
            total_files: Number of files to process.
            total_bytes: Total logical bytes across those files.
        """
        self._total_files = max(0, total_files)
        self._total_bytes = max(0, total_bytes)
        self._done_files = 0
        self._done_bytes = 0
        self._start = time.perf_counter()
        self._last_print = self._start
        self._pbar: Optional[object] = None
        self._use_tqdm = False
        try:
            from tqdm import tqdm  # type: ignore

            self._pbar = tqdm(
                total=self._total_bytes,
                unit="B",
                unit_scale=True,
                unit_divisor=1024,
                desc="Transfer",
                file=sys.stderr,
                smoothing=0.05,
                bar_format=(
                    "{desc}: {percentage:3.0f}%|{bar}| "
                    "{n_fmt}/{total_fmt} [{elapsed}<{remaining}, {rate_fmt}]"
                ),
            )
            self._use_tqdm = True
        except Exception:
            self._pbar = None
            self._use_tqdm = False

    def update(self, file_bytes: int) -> None:
        """
        Record completion of one file.

        Args:
            file_bytes: Size in bytes of the completed file.
        """
        self._done_files += 1
        self._done_bytes += file_bytes
        if self._use_tqdm and self._pbar is not None:
            self._pbar.update(file_bytes)
            self._pbar.set_postfix(
                files=f"{self._done_files}/{self._total_files}",
                refresh=False,
            )
        else:
            self._fallback_maybe_print()

    def _fallback_maybe_print(self) -> None:
        """Print a line every ~2s with speed and ETA when tqdm is unavailable."""
        now = time.perf_counter()
        if now - self._last_print < 2.0 and self._done_files < self._total_files:
            return
        self._last_print = now
        elapsed = max(now - self._start, 1e-6)
        mb_s = (self._done_bytes / (1024 * 1024)) / elapsed
        if self._total_bytes > 0 and self._done_bytes > 0:
            remaining = self._total_bytes - self._done_bytes
            eta_s = remaining / (self._done_bytes / elapsed)
        else:
            eta_s = 0.0
        print(
            f"[progress] files {self._done_files}/{self._total_files} | "
            f"bytes {self._done_bytes}/{self._total_bytes} | "
            f"{mb_s:.2f} MiB/s | ETA ~{eta_s/60:.1f} min",
            file=sys.stderr,
            flush=True,
        )

    def close(self) -> None:
        """Release progress UI resources."""
        if self._use_tqdm and self._pbar is not None:
            self._pbar.close()
            self._pbar = None
