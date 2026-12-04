"""Threaded write contention through one shared Database handle.

Every commit reloads the catalog under the process RLock + cross-process flock,
so concurrent autocommit inserts must not lose updates or corrupt the catalog.
"""

import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from pfdb import Database


class TestThreadedWrites(unittest.TestCase):
    def test_concurrent_inserts_all_land(self):
        tmp = tempfile.mkdtemp(prefix="pfdb-threads-")
        root = Path(tmp) / "db"
        db = Database.create(root)
        db.create_table(
            "counter",
            [{"name": "id", "type": "int"}, {"name": "n", "type": "int"}],
            primary_key="id",
        )

        n_workers = 8
        per_worker = 25

        def worker(w):
            for i in range(per_worker):
                db.insert("counter", {"id": w * 1000 + i, "n": w * per_worker + i})
            return w

        with ThreadPoolExecutor(max_workers=n_workers) as pool:
            results = list(pool.map(worker, range(n_workers)))
        self.assertEqual(sorted(results), list(range(n_workers)))

        snap = db.snapshot()
        self.assertEqual(snap.count("counter"), n_workers * per_worker)
        # Every committed row is retrievable and the catalog version equals the
        # number of commits (1 DDL + 200 inserts).
        self.assertEqual(db.current_catalog()["version"], 1 + n_workers * per_worker)
        for w in range(n_workers):
            for i in range(per_worker):
                row = snap.get("counter", w * 1000 + i)
                self.assertIsNotNone(row, f"missing {w*1000+i}")
                self.assertEqual(row["n"], w * per_worker + i)

        # Reopen and verify durability / consistency.
        db2 = Database.open(root)
        self.assertEqual(db2.snapshot().count("counter"), 200)
        self.assertEqual(db2.recovered_txids, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
