# Local library benchmark

Use Linux with the project's Python environment installed. Choose a temporary
filesystem with room for 100,000 files and an SQLite database. The benchmark
creates an isolated directory under `TMPDIR` and removes it on exit.

1. Run a small check from the repository root.

   ```sh
   .venv/bin/python -m scripts.bench_library --files 300
   ```

   The last line should read `Verified 200 files`.

2. Run the full benchmark when you want to measure a large library.

   ```sh
   TMPDIR=/tmp nice -n 15 taskset -c 0,1 prlimit --as=2900000000 .venv/bin/python -m scripts.bench_library
   ```

   The last line should read `Verified 99900 files`. The command lowers
   scheduling priority, limits execution to two processors and caps virtual
   memory at 2.9 billion bytes. Adjust the processor numbers if necessary.

## Workload and timing

The script creates ten groups of 100 folders with 100 numbered text files
per folder. Each file contains its number prefixed by `file ` and ends with
a newline. Generation and local mutations happen outside the timed intervals.

- Initial indexing lists the tree, hashes each file and writes paired local
  and synthetic Drive records in one database transaction.
- Restart reopens the account database and runs the local scan planner
  against the unchanged tree. The planner should report no operations.
- The final scan follows 100 edits, 100 moves to a parent folder and 100
  deletions. The script applies the planner's operations directly to the
  temporary database in a batch.

Each measurement includes opening and closing the account database. Status
latency measures a single offline status report and text rendering after each
phase, excluding interpreter startup and terminal output. Peak memory is the
process's cumulative resident high-water mark from Linux `VmHWM`, sampled
after status. Earlier verification passes can contribute to later peaks.

After each phase the script checks operation counts, disk and index paths,
file contents and indexed Drive checksums against the manifest. Verification
time is excluded. Failures appear on standard error and produce a nonzero
exit code. Routine tests use small trees only.

## Example results

A single run on Linux 7.3.9 with Python 3.12.16 used two logical processors
and a memory-backed temporary filesystem (`tmpfs`).

| Phase | Elapsed | Peak memory | Offline status | Verified files |
| --- | ---: | ---: | ---: | ---: |
| Initial indexing | 3.154 s | 51.5 MiB | 0.92 ms | 100,000 |
| Unchanged restart | 1.326 s | 231.5 MiB | 0.90 ms | 100,000 |
| Changes | 1.344 s | 231.5 MiB | 0.89 ms | 99,900 |

These figures measure local scanning and database work. The benchmark skips
daemon startup, filesystem notifications and network transfers. Disk-backed
storage can change the timings substantially. Use the same filesystem when
comparing runs. Real Drive throughput requires a separate measurement.
