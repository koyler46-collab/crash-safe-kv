# Crash-safe local key-value database

A local persistent store for small developer tools and offline data. It stores string keys and values, supports sorted prefix scans, and reclaims space through compaction. It uses Python 3.11 or later and the standard library.

## Try it

Run the commands from this directory. On Windows, use `py -3` in place of `python` if needed. Choose a database directory dedicated to this tool.

```console
python -m crashkv --db demo-db put note/1 "hello world"
python -m crashkv --db demo-db get note/1
python -m crashkv --db demo-db scan note/
python -m crashkv --db demo-db delete note/1
python -m crashkv --db demo-db compact
```

Commands emit JSON. A missing key returns `null`, a delete reports whether it removed a key, and a scan returns sorted key-value pairs. Errors go to standard error and return exit status 1. Python callers can use `from crashkv import Store` and open it with `with Store("demo-db") as db:`.

## Storage and recovery

- Each update appends a length, checksum, and operation to `records.log`. The operation returns only after the log is flushed and synced.
- Opening the store replays the log into memory and trims an incomplete final record. A complete record with a bad checksum causes open to fail, preserving the log for inspection.
- Compaction writes the live records to a temporary file in the same directory, syncs it, and atomically replaces the log. If the process dies before replacement, the next open uses the old log and removes the staging file.
- The lock file gives one process exclusive access for the lifetime of an open store. Within a process, call methods serially. The live dataset must fit in memory, and individual records are limited to 16 MiB after encoding.

The recovery guarantee covers process termination on a local filesystem. A complete write may be visible on reopen even if the process died before acknowledging it. The project makes no power-loss durability guarantee.

## Verify offline

```console
python -m unittest discover -s tests -v
```

The test suite compares 10,000 seeded operations against a reference dictionary, including repeated opens and compactions. It kills child processes at seven controlled points spanning partial appends, acknowledged writes, and compaction. It also checks CLI behavior, exclusive access, and corruption handling.
