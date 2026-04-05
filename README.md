# High-performance verified file transfer (Python)

This tool recursively moves a large tree (for example ~4 TB from fast SSD to slower HDD) while computing SHA-256 during a single read pass over each source file, verifying the written payload, deleting the source only after a match, and persisting state in SQLite for resume and crash recovery.

## Requirements

- Python 3.10+ (uses `list[str] | None` style hints; adjust if you must run on 3.9)
- Standard library only for core logic (`sqlite3`, `hashlib`, `logging`, `concurrent.futures`, …)
- Optional: `tqdm` for a richer progress bar (`pip install tqdm`). If `tqdm` is not installed, progress falls back to periodic stderr lines.

## How to run

From the directory that contains `transfer.py` (so `transfer.log` and the default journal land where you expect):

```bash
python transfer.py --source /source_ssd/ --dest /destination_hdd/ --workers 4 --chunk-size 32
```

Useful flags:

| Flag | Meaning |
|------|--------|
| `--source` | Source root (default `/source_ssd/`) |
| `--dest` | Destination root (default `/destination_hdd/`) |
| `--workers` | Thread pool size, default `4`, maximum `16` |
| `--chunk-size` | Chunk size in **MB**; internally raised to at least **8 MiB** and aligned to **8 MiB** |
| `--rate-limit` | Optional cap in **MiB/s** (token bucket over read/write/verify bytes) |
| `--journal` | SQLite path (default `transfer_journal.sqlite` in the current working directory) |
| `--dry-run` | Walk the source tree and print file/byte counts; **no** transfers and **no** on-disk journal (uses an in-memory SQLite DB for that run only) |
| `--verify-only` | For rows already `done` in the journal, re-hash files under `--dest` and compare to stored checksums (does not delete sources) |

Exit codes:

- `0` — no per-file failures recorded for this run
- `1` — at least one file failed after retries, or a fatal error (bad paths, permissions, etc.)

Logs go to **`transfer.log`** in the current working directory and to **stderr**, with timestamps and **thread names** on every record.


## Tuning guide: workers vs HDD speed

- **HDD sequential throughput** is often in the **150–250 MiB/s** range for a single device; **random** or **mixed** workloads are far lower.
- **Too many workers** on one HDD can increase **seeking** and **reduce** aggregate throughput. Start with **`--workers 2–4`** and watch sustained MiB/s in the progress output.
- **SSD source** can usually feed multiple readers; the **bottleneck** is typically the **destination** or **USB/SATA** link.
- **`--chunk-size`**: larger chunks (still 8 MiB-aligned) reduce syscall overhead; **32 MiB** default is a reasonable balance. Very large chunks increase peak RAM **per buffer** (not per file) but threads reuse their own stack and buffers through the executor’s tasks sequentially per thread.

Use **`--rate-limit`** when you must share bandwidth with other traffic (token bucket applies to bytes moved during read, write, and verify phases).

## Example benchmark methodology

1. **Warm-up**: run a short transfer or `dd` to populate OS cache if you care about **cold** vs **warm** behavior; for migration realism, **drop caches** on Linux (`sync; echo 3 > /proc/sys/vm/drop_caches`) between trials **only if** you understand the impact and have sudo.
2. **Fixed dataset**: use a tree with known **file count** and **total bytes** (record `dry-run` output).
3. **Sweep workers**: for each `W in {2,4,8}`, run:

   ```bash
   /usr/bin/time -v python transfer.py --source ... --dest ... --workers $W --chunk-size 32
   ```

4. **Metrics**: wall time, **elapsed** from the tool, average **MiB/s** from progress logs, and **`Maximum resident set size`** from `time -v` if available.
5. **Integrity**: spot-check with `--verify-only` after a run.

## Module layout

| File | Role |
|------|------|
| `transfer.py` | CLI, logging setup, journal snapshot hook |
| `engine.py` | `TransferEngine`, `ThreadPoolExecutor`, retries, rate limiter |
| `journal.py` | `Journal` SQLite API |
| `checksum.py` | Chunk alignment, mmap copy+hash (Linux), streaming hash, `sendfile` helper, verify |
| `progress.py` | `tqdm` or stderr fallback |

## Safety notes

- This tool **deletes the source file** only after **destination checksum** matches the digest computed during the read pass. Keep **backups** and test on a **copy** first.
- Destination paths mirror **relative** paths from the source root; absolute symlinks under the source are not followed (`followlinks=False` on the directory walk).
- On **Windows**, POSIX default paths like `/source_ssd/` may not point where you expect; pass explicit drive paths (for example `D:\source_ssd`).

## License

Use and modify freely for your environment; no warranty is implied.
