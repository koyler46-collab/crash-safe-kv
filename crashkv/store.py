import errno
import json
import os
import struct
import zlib
from pathlib import Path

if os.name == "nt":
    import msvcrt
else:
    import fcntl


# The header stores the payload length and its CRC32 as big-endian integers.
HEADER = struct.Struct(">II")
MAX_PAYLOAD = 16 * 1024 * 1024


class BusyError(RuntimeError):
    """The database is already open."""


class CorruptionError(RuntimeError):
    """The log contains an invalid record."""


def _encode(record):
    payload = json.dumps(record, separators=(",", ":")).encode("ascii")
    if len(payload) > MAX_PAYLOAD:
        raise ValueError("Record exceeds the 16 MiB encoded payload limit")
    return HEADER.pack(len(payload), zlib.crc32(payload)) + payload


def _sync(file):
    file.flush()
    os.fsync(file.fileno())


def _decode(payload, offset):
    try:
        record = json.loads(payload)
    except (ValueError, RecursionError) as error:
        raise CorruptionError(f"Invalid JSON at log byte {offset}") from error
    if isinstance(record, list) and all(isinstance(part, str) for part in record):
        if len(record) == 3 and record[0] == "put":
            return record
        if len(record) == 2 and record[0] == "delete":
            return record
    raise CorruptionError(f"Invalid operation at log byte {offset}")


def _lock(file):
    try:
        if os.name == "nt":
            file.seek(0)
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        if isinstance(error, BlockingIOError) or (
            os.name == "nt" and error.errno == errno.EACCES
        ):
            raise BusyError("Database is already open") from error
        raise


class Store:
    """A local string-to-string database with one open handle at a time."""

    def __init__(self, directory):
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        self._log_path = directory / "records.log"
        self._staging_path = directory / "compact.tmp"
        self._lock_file = (directory / "store.lock").open("a+b")
        self._data = {}
        self._failed = False
        try:
            _lock(self._lock_file)
            self._recover()
            self._staging_path.unlink(missing_ok=True)
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        self._check_open()
        return self

    def __exit__(self, *exc_info):
        self.close()

    def close(self):
        self._lock_file.close()

    def _check_open(self):
        if self._lock_file.closed:
            raise RuntimeError("Database is closed")
        if self._failed:
            raise RuntimeError("Reopen the database after the failed write")

    def _recover(self):
        # Append mode creates the file if needed. Reads begin at byte zero.
        with self._log_path.open("a+b") as log:
            log.seek(0)
            while True:
                offset = log.tell()
                header = log.read(HEADER.size)
                if not header:
                    return
                if len(header) < HEADER.size:
                    break
                length, checksum = HEADER.unpack(header)
                if not 0 < length <= MAX_PAYLOAD:
                    raise CorruptionError(f"Invalid payload size at log byte {offset}")
                payload = log.read(length)
                if len(payload) < length:
                    break
                if zlib.crc32(payload) != checksum:
                    raise CorruptionError(f"Checksum mismatch at log byte {offset}")
                operation, key, *values = _decode(payload, offset)
                if operation == "put":
                    self._data[key] = values[0]
                else:
                    self._data.pop(key, None)

            # A partial record can only be at the end of an append-only log.
            log.truncate(offset)
            _sync(log)

    def _append(self, record):
        encoded = _encode(record)
        try:
            with self._log_path.open("ab") as log:
                log.write(encoded)
                _sync(log)
        except BaseException:
            # The record may have reached disk even though the caller saw an error.
            self._failed = True
            raise

    def get(self, key):
        self._check_open()
        if not isinstance(key, str):
            raise TypeError("Key must be a string")
        return self._data.get(key)

    def put(self, key, value):
        self._check_open()
        if not isinstance(key, str) or not isinstance(value, str):
            raise TypeError("Key and value must be strings")
        self._append(["put", key, value])
        self._data[key] = value

    def delete(self, key):
        if self.get(key) is None:
            return False
        self._append(["delete", key])
        del self._data[key]
        return True

    def scan(self, prefix=""):
        self._check_open()
        if not isinstance(prefix, str):
            raise TypeError("Prefix must be a string")
        return sorted(
            (key, value) for key, value in self._data.items() if key.startswith(prefix)
        )

    def compact(self):
        self._check_open()
        try:
            with self._staging_path.open("wb") as staging:
                for key, value in self._data.items():
                    staging.write(_encode(["put", key, value]))
                _sync(staging)
            os.replace(self._staging_path, self._log_path)
        finally:
            self._staging_path.unlink(missing_ok=True)
