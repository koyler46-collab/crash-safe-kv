import json
import queue
import random
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from crashkv import BusyError, CorruptionError, Store
from crashkv.store import HEADER, _encode


PROJECT_ROOT = Path(__file__).resolve().parents[1]
CRASH_SCENARIO = """
import sys
import time
from unittest.mock import patch
from crashkv import Store
from crashkv import store as implementation

directory, scenario = sys.argv[1:]
encode = implementation._encode
replace = implementation.os.replace

def wait_for_kill():
    print("ready", flush=True)
    time.sleep(60)
    raise RuntimeError("Parent did not stop child")

def flush_and_wait(file):
    file.flush()
    wait_for_kill()

def replace_and_wait(source, target):
    if scenario == "after-replace":
        replace(source, target)
    wait_for_kill()

with Store(directory) as database:
    if scenario in {"partial-header", "partial-payload", "unacknowledged-write"}:
        cutoff = {"partial-header": 3, "partial-payload": -1}
        def encode_incomplete(record):
            encoded = encode(record)
            return encoded[:cutoff.get(scenario)]

        with patch.object(implementation, "_encode", encode_incomplete):
            with patch.object(implementation, "_sync", flush_and_wait):
                database.put("new", "value")
    elif scenario == "acknowledged-write":
        database.put("new", "value")
        wait_for_kill()
    elif scenario == "partial-compaction":
        with patch.object(implementation, "_encode", lambda record: encode(record)[:3]):
            with patch.object(implementation, "_sync", flush_and_wait):
                database.compact()
    else:
        with patch.object(implementation.os, "replace", replace_and_wait):
            database.compact()
"""


class StoreTests(unittest.TestCase):
    def setUp(self):
        temporary = self.enterContext(tempfile.TemporaryDirectory())
        self.database = Path(temporary) / "db"

    def test_seeded_reference_model(self):
        randomizer = random.Random(2341)
        prefixes = ["", "a/", "b/", "🌲/", "missing"]
        keys = [""] + [f"{prefix}{n}" for prefix in prefixes[1:4] for n in range(20)]
        expected = {}
        for batch in range(20):
            with Store(self.database) as store:
                for step in range(500):
                    operation = randomizer.randrange(4)
                    key = randomizer.choice(keys)
                    if operation == 0:
                        value = "" if step % 11 == 0 else f"{batch}:{step} Ω"
                        store.put(key, value)
                        expected[key] = value
                    elif operation == 1:
                        self.assertEqual(store.delete(key), key in expected)
                        expected.pop(key, None)
                    elif operation == 2:
                        self.assertEqual(store.get(key), expected.get(key))
                    else:
                        prefix = randomizer.choice(prefixes)
                        self.assertEqual(
                            store.scan(prefix),
                            sorted((k, v) for k, v in expected.items() if k.startswith(prefix)),
                        )
                if batch % 3 == 0:
                    store.compact()
                self.assertEqual(store.scan(), sorted(expected.items()))
        with Store(self.database) as reopened:
            self.assertEqual(reopened.scan(), sorted(expected.items()))

    def test_compaction_reclaims_space_and_keeps_empty_state(self):
        with Store(self.database) as store:
            for step in range(20):
                store.put("key", str(step))
            log = self.database / "records.log"
            original_size = log.stat().st_size
            store.compact()
            self.assertLess(log.stat().st_size, original_size)
            self.assertEqual(store.get("key"), "19")
            store.delete("key")
            store.compact()
        with Store(self.database) as reopened:
            self.assertEqual(reopened.scan(), [])

    def test_lock_blocks_another_process_then_releases(self):
        with Store(self.database):
            with self.assertRaises(BusyError):
                Store(self.database)
            blocked = self.run_cli("scan")
            self.assertEqual(blocked.returncode, 1)
            self.assertIn("already open", blocked.stderr)
        self.assertEqual(json.loads(self.run_cli("scan").stdout), [])

    def test_corruption_preserves_log(self):
        with Store(self.database) as store:
            store.put("first", "value")
            store.put("second", "value")
        log = self.database / "records.log"
        damaged = bytearray(log.read_bytes())
        damaged[HEADER.size] ^= 1
        log.write_bytes(damaged)
        with self.assertRaisesRegex(CorruptionError, "Checksum mismatch"):
            Store(self.database)
        self.assertEqual(log.read_bytes(), damaged)

    def test_write_error_requires_reopen(self):
        with Store(self.database) as store:
            store.put("saved", "value")
            with patch("crashkv.store._sync", side_effect=OSError("write failed")):
                with self.assertRaisesRegex(OSError, "write failed"):
                    store.put("uncertain", "value")
            with self.assertRaisesRegex(RuntimeError, "Reopen"):
                store.scan()
        with Store(self.database) as reopened:
            self.assertEqual(reopened.get("saved"), "value")

    def test_recovery_after_process_kill(self):
        scenarios = (
            "partial-header",
            "partial-payload",
            "unacknowledged-write",
            "acknowledged-write",
            "partial-compaction",
            "before-replace",
            "after-replace",
        )
        for scenario in scenarios:
            with self.subTest(scenario=scenario):
                directory = self.database / scenario
                with Store(directory) as store:
                    store.put("keep", "old")
                    store.put("remove", "old")
                    store.put("keep", "latest")
                    store.delete("remove")

                self.kill_at_scenario(directory, scenario)

                with Store(directory) as recovered:
                    self.assertEqual(recovered.get("keep"), "latest")
                    self.assertIsNone(recovered.get("remove"))
                    if scenario == "acknowledged-write":
                        self.assertEqual(recovered.get("new"), "value")
                    elif scenario == "unacknowledged-write":
                        self.assertIn(recovered.get("new"), (None, "value"))
                    else:
                        self.assertIsNone(recovered.get("new"))
                    self.assertFalse((directory / "compact.tmp").exists())
                    recovered.put("after", "successful")
                with Store(directory) as reopened:
                    self.assertEqual(reopened.get("after"), "successful")

    def test_cli(self):
        self.assertEqual(json.loads(self.run_cli("put", "note/1", "hello").stdout), {"ok": True})
        self.assertEqual(json.loads(self.run_cli("get", "note/1").stdout), "hello")
        self.assertEqual(json.loads(self.run_cli("scan", "note/").stdout), [["note/1", "hello"]])
        self.assertTrue(json.loads(self.run_cli("delete", "note/1").stdout))
        self.assertIsNone(json.loads(self.run_cli("get", "note/1").stdout))
        self.assertEqual(json.loads(self.run_cli("compact").stdout), {"ok": True})

    def run_cli(self, *arguments):
        return subprocess.run(
            [sys.executable, "-B", "-m", "crashkv", "--db", str(self.database), *arguments],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def kill_at_scenario(self, directory, scenario):
        with subprocess.Popen(
            [sys.executable, "-B", "-c", CRASH_SCENARIO, str(directory), scenario],
            cwd=PROJECT_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        ) as child:
            output = queue.Queue()
            reader = threading.Thread(target=lambda: output.put(child.stdout.readline()))
            reader.start()
            try:
                ready = output.get(timeout=10).strip()
            finally:
                child.kill()
                child.wait(timeout=10)
                reader.join(timeout=10)
            self.assertEqual(ready, "ready", child.stderr.read())
            self.assertNotEqual(child.returncode, 0)


if __name__ == "__main__":
    unittest.main()
