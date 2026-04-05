"""Checksum helpers, Linux sendfile utilities, and destination verification."""

from __future__ import annotations

import hashlib
import mmap
import os
import sys
from typing import BinaryIO, Callable, Optional, Tuple


def aligned_chunk_bytes(chunk_mb: int) -> int:
    """
    Return chunk size in bytes, at least 8 MiB and aligned to 8 MiB.

    Args:
        chunk_mb: Requested chunk size in megabytes.

    Returns:
        Chunk size in bytes (multiple of 8 MiB, minimum 8 MiB).
    """
    mb = max(8, ((chunk_mb + 7) // 8) * 8)
    return mb * 1024 * 1024


def hash_and_copy_mmap_linux(
    src_path: str,
    dst_path: str,
    chunk_bytes: int,
    throttle: Optional[Callable[[int], None]] = None,
) -> str:
    """
    Linux: mmap the source file, hash and write each aligned slice to destination.

    Uses a single logical pass over source pages (often efficient from page cache).
    Falls back to :func:`hash_and_copy_stream` on failure or non-Linux.

    Args:
        src_path: Source file path.
        dst_path: Destination path (file will be created/truncated).
        chunk_bytes: Stride for mmap slices and writes.
        throttle: Optional per-chunk byte callback.

    Returns:
        Lowercase hex SHA-256 of source content.

    Raises:
        OSError, PermissionError: From I/O or mmap errors.
    """
    if sys.platform != "linux":
        with open(src_path, "rb", buffering=chunk_bytes) as src, open(
            dst_path, "wb", buffering=chunk_bytes
        ) as dst:
            return hash_and_copy_stream(src, dst, chunk_bytes, throttle)
    try:
        import mmap as mmap_mod

        with open(src_path, "rb", buffering=0) as src_f, open(
            dst_path, "wb", buffering=0
        ) as dst_f:
            try:
                st = os.fstat(src_f.fileno())
            except OSError:
                with open(src_path, "rb", buffering=chunk_bytes) as src, open(
                    dst_path, "wb", buffering=chunk_bytes
                ) as dst:
                    return hash_and_copy_stream(src, dst, chunk_bytes, throttle)
            size = int(st.st_size)
            out_fd = dst_f.fileno()
            in_fd = src_f.fileno()
            hasher = hashlib.sha256()
            if size == 0:
                try:
                    os.fsync(out_fd)
                except OSError:
                    pass
                return hasher.hexdigest()
            try:
                mm = mmap_mod.mmap(src_f.fileno(), 0, access=mmap_mod.ACCESS_READ)
            except OSError:
                with open(src_path, "rb", buffering=chunk_bytes) as src, open(
                    dst_path, "wb", buffering=chunk_bytes
                ) as dst:
                    return hash_and_copy_stream(src, dst, chunk_bytes, throttle)
            try:
                offset = 0
                mv = memoryview(mm)
                try:
                    use_sendfile = hasattr(os, "sendfile")
                    while offset < size:
                        end = min(offset + chunk_bytes, size)
                        n = end - offset
                        sl = mv[offset:end]
                        hasher.update(sl)
                        try:
                            if use_sendfile:
                                cur = offset
                                remain = n
                                try:
                                    while remain > 0:
                                        sent = os.sendfile(out_fd, in_fd, cur, remain)
                                        if sent == 0:
                                            raise OSError(
                                                f"sendfile stalled at offset {cur}"
                                            )
                                        cur += sent
                                        remain -= sent
                                except OSError:
                                    os.write(out_fd, sl)
                            else:
                                os.write(out_fd, sl)
                        except OSError as exc:
                            raise OSError(
                                f"write failed at offset {offset}: {exc}"
                            ) from exc
                        if throttle is not None:
                            throttle(n)
                        offset = end
                    try:
                        os.fsync(out_fd)
                    except OSError:
                        pass
                    return hasher.hexdigest()
                finally:
                    mv.release()
            finally:
                mm.close()
    except (OSError, PermissionError):
        with open(src_path, "rb", buffering=chunk_bytes) as src, open(
            dst_path, "wb", buffering=chunk_bytes
        ) as dst:
            return hash_and_copy_stream(src, dst, chunk_bytes, throttle)


def hash_and_copy_stream(
    src: BinaryIO,
    dst: BinaryIO,
    chunk_bytes: int,
    throttle: Optional[Callable[[int], None]] = None,
) -> str:
    """
    Read from ``src`` in chunks, update SHA-256, write to ``dst``.

    Single pass over the source stream in userspace (required for hashing).

    Args:
        src: Readable binary source.
        dst: Writable binary destination.
        chunk_bytes: Read/write buffer size (should be 8 MiB-aligned).
        throttle: Optional callback invoked with each chunk's byte count.

    Returns:
        Lowercase hex digest of SHA-256 over bytes read from ``src``.

    Raises:
        OSError: Propagated from I/O operations.
        IOError: Alias of OSError on Python 3; same as OSError.
    """
    hasher = hashlib.sha256()
    while True:
        try:
            block = src.read(chunk_bytes)
        except (OSError, PermissionError) as exc:
            raise OSError(f"read failed: {exc}") from exc
        if not block:
            break
        hasher.update(block)
        try:
            dst.write(block)
        except (OSError, PermissionError) as exc:
            raise OSError(f"write failed: {exc}") from exc
        if throttle is not None:
            throttle(len(block))
    return hasher.hexdigest()


def verify_file_sha256(path: str, expected_hex: str, chunk_bytes: int) -> bool:
    """
    Compute SHA-256 of ``path`` and compare (constant-time friendly via lengths).

    Args:
        path: File to read.
        expected_hex: Expected lowercase hex digest.
        chunk_bytes: Read buffer size.

    Returns:
        True if digests match.

    Raises:
        OSError, PermissionError: From file access errors.
    """
    hasher = hashlib.sha256()
    try:
        with open(path, "rb", buffering=chunk_bytes) as f:
            while True:
                block = f.read(chunk_bytes)
                if not block:
                    break
                hasher.update(block)
    except PermissionError:
        raise
    except OSError:
        raise
    got = hasher.hexdigest()
    return got == expected_hex


def hash_file_mmap_linux(
    path: str,
    chunk_bytes: int,
    throttle: Optional[Callable[[int], None]] = None,
) -> str:
    """
    Linux-only: hash a file using mmap for efficient page-cache access.

    Falls back to streaming read on non-Linux or on mmap failure.

    Args:
        path: File path.
        chunk_bytes: Slice stride (should be 8 MiB-aligned).
        throttle: Optional per-slice byte callback.

    Returns:
        Lowercase hex SHA-256 digest.
    """
    if sys.platform != "linux":
        return hash_file_stream(path, chunk_bytes, throttle)
    try:
        with open(path, "rb", buffering=0) as f:
            try:
                st = os.fstat(f.fileno())
            except OSError:
                return hash_file_stream(path, chunk_bytes, throttle)
            size = int(st.st_size)
            if size == 0:
                return hashlib.sha256().hexdigest()
            try:
                mm = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
            except OSError:
                return hash_file_stream(path, chunk_bytes, throttle)
            try:
                hasher = hashlib.sha256()
                offset = 0
                while offset < size:
                    end = min(offset + chunk_bytes, size)
                    chunk = mm[offset:end]
                    hasher.update(chunk)
                    if throttle is not None:
                        throttle(len(chunk))
                    offset = end
                return hasher.hexdigest()
            finally:
                mm.close()
    except (OSError, PermissionError):
        return hash_file_stream(path, chunk_bytes, throttle)


def hash_file_stream(
    path: str,
    chunk_bytes: int,
    throttle: Optional[Callable[[int], None]] = None,
) -> str:
    """Stream-read a file and return SHA-256 hex digest."""
    hasher = hashlib.sha256()
    with open(path, "rb", buffering=chunk_bytes) as f:
        while True:
            block = f.read(chunk_bytes)
            if not block:
                break
            hasher.update(block)
            if throttle is not None:
                throttle(len(block))
    return hasher.hexdigest()


def sendfile_copy_linux(
    src_path: str,
    dst_path: str,
    max_chunk_bytes: int,
) -> int:
    """
    Copy a regular file using ``os.sendfile`` on Linux (zero-copy in kernel).

    This does **not** compute a digest; use for auxiliary copies (e.g. journal
    snapshots) where hashing is not required on the same read pass.

    Args:
        src_path: Source file path.
        dst_path: Destination file path (truncated if exists).
        max_chunk_bytes: Maximum bytes per ``sendfile`` call.

    Returns:
        Total bytes copied.

    Raises:
        OSError, PermissionError: If the platform lacks sendfile or I/O fails.
    """
    if sys.platform != "linux" or not hasattr(os, "sendfile"):
        raise OSError("os.sendfile is not available on this platform")
    total = 0
    with open(src_path, "rb", buffering=0) as src_f, open(
        dst_path, "wb", buffering=0
    ) as dst_f:
        in_fd = src_f.fileno()
        out_fd = dst_f.fileno()
        try:
            st = os.fstat(in_fd)
        except OSError as exc:
            raise OSError(f"fstat source failed: {exc}") from exc
        size = int(st.st_size)
        offset = 0
        while offset < size:
            to_send = min(max_chunk_bytes, size - offset)
            try:
                sent = os.sendfile(out_fd, in_fd, offset, to_send)
            except OSError as exc:
                raise OSError(f"sendfile failed at offset {offset}: {exc}") from exc
            if sent == 0:
                raise OSError("sendfile stalled (sent 0 bytes)")
            offset += sent
            total += sent
    return total


def verify_written_file(
    path: str,
    expected_hex: str,
    chunk_bytes: int,
    use_mmap_verify: bool,
    throttle: Optional[Callable[[int], None]] = None,
) -> bool:
    """
    Re-hash a written file and compare to the digest computed during transfer.

    On Linux, optional mmap-based verification reduces memcpy overhead.

    Args:
        path: Destination file path.
        expected_hex: Expected digest from the source read pass.
        chunk_bytes: Buffer / mmap slice size.
        use_mmap_verify: If True and on Linux, prefer mmap verification.

    Returns:
        True if hashes match.
    """
    if use_mmap_verify and sys.platform == "linux":
        got = hash_file_mmap_linux(path, chunk_bytes, throttle)
    else:
        got = hash_file_stream(path, chunk_bytes, throttle)
    return got == expected_hex
