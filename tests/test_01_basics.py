"""Basic library behavior: schema, time partitioning, CRUD, persistence."""

import json
import tempfile
import unittest
from pathlib import Path

from pfdb import Database, PFDBError
from pfdb.codec import partition_id


def fresh_db():
    tmp = tempfile.mkdtemp(prefix="pfdb-test-")
    return Database.create(Path(tmp) / "db"), Path(tmp) / "db"


class TestPartitioning(unittest.TestCase):
    def setUp(self):
        self.db, self.root = fresh_db()
        self.db.create_table(
            "events",
            [
                {"name": "id", "type": "int"},
                {"name": "ts", "type": "ts"},
                {"name": "title", "type": "text"},
            ],
            primary_key="id",
            partition_key="ts",
            granularity="month",
        )

    def test_partition_id_derivation(self):
        self.assertEqual(partition_id("2026-01-15T10:00:00", "month"), "2026-01")
        self.assertEqual(partition_id("2026-01-15T10:00:00", "day"), "2026-01-15")
        self.assertEqual(partition_id("2026-02", "month"), "2026-02")
        self.assertEqual(partition_id(1767225600, "month"), "2026-01")  # 2026-01-01 UTC

    def test_rows_route_to_month_partitions(self):
        self.db.insert_many(
            "events",
            [
                {"id": 1, "ts": "2026-01-02T00:00:00", "title": "a"},
                {"id": 2, "ts": "2026-01-20T00:00:00", "title": "b"},
                {"id": 3, "ts": "2026-02-01T00:00:00", "title": "c"},
            ],
        )
        snap = self.db.snapshot()
        self.assertEqual(snap.count("events"), 3)
        self.assertEqual([r["id"] for r in snap.scan("events", partition="2026-01")], [1, 2])
        self.assertEqual([r["id"] for r in snap.scan("events", partition="2026-02")], [3])
        self.assertEqual(snap.get("events", 2)["title"], "b")
        # Partition directories exist on disk.
        self.assertTrue((self.root / "data/events/partitions/2026-01").is_dir())
        self.assertTrue((self.root / "data/events/partitions/2026-02").is_dir())
        catalog = json.loads((self.root / "catalog.json").read_text())
        self.assertEqual(set(catalog["tables"]["events"]["partitions"]), {"2026-01", "2026-02"})

    def test_day_granularity(self):
        self.db.create_table(
            "daily",
            [{"name": "id", "type": "int"}, {"name": "ts", "type": "ts"}],
            primary_key="id",
            partition_key="ts",
            granularity="day",
        )
        self.db.insert("daily", {"id": 1, "ts": "2026-03-04T08:00:00"})
        snap = self.db.snapshot()
        self.assertEqual(snap.scan("daily", partition="2026-03-04")[0]["id"], 1)

    def test_persistence_and_reopen(self):
        self.db.insert_many(
            "events",
            [
                {"id": 1, "ts": "2026-01-01T00:00:00", "title": "x"},
                {"id": 2, "ts": "2026-02-01T00:00:00", "title": "y"},
            ],
        )
        del self.db
        db2 = Database.open(self.root)
        snap = db2.snapshot()
        self.assertEqual(snap.count("events"), 2)
        self.assertEqual(snap.get("events", 1)["title"], "x")
        # create() initialises version 0; DDL is txid 1; one insert_many is txid 2.
        self.assertEqual(db2.current_catalog()["version"], 2)


class TestCrudAndConstraints(unittest.TestCase):
    def setUp(self):
        self.db, self.root = fresh_db()
        self.db.create_table(
            "items",
            [
                {"name": "id", "type": "int"},
                {"name": "name", "type": "text"},
                {"name": "qty", "type": "int"},
            ],
            primary_key="id",
        )

    def test_duplicate_primary_key_rejected(self):
        self.db.insert("items", {"id": 1, "name": "a", "qty": 1})
        with self.assertRaises(PFDBError):
            self.db.insert("items", {"id": 1, "name": "dup", "qty": 2})
        self.assertEqual(self.db.snapshot().get("items", 1)["name"], "a")

    def test_update_and_delete(self):
        self.db.insert("items", {"id": 1, "name": "a", "qty": 1})
        self.db.update("items", 1, {"qty": 42})
        row = self.db.snapshot().get("items", 1)
        self.assertEqual(row["qty"], 42)
        self.assertEqual(row["name"], "a")  # untouched columns preserved
        self.db.delete("items", 1)
        self.assertIsNone(self.db.snapshot().get("items", 1))
        self.assertEqual(self.db.snapshot().count("items"), 0)

    def test_delete_missing_raises(self):
        with self.assertRaises(PFDBError):
            self.db.delete("items", 999)

    def test_unknown_column_and_bad_type(self):
        with self.assertRaises(PFDBError):
            self.db.insert("items", {"id": 1, "name": "a", "qty": "not-int"})
        with self.assertRaises(PFDBError):
            self.db.insert("items", {"id": 1, "name": "a", "bogus": 1})

    def test_primary_key_immutable(self):
        self.db.insert("items", {"id": 1, "name": "a", "qty": 1})
        with self.assertRaises(PFDBError):
            self.db.update("items", 1, {"id": 2})

    def test_update_partition_key_moves_row(self):
        self.db.create_table(
            "parts",
            [{"name": "id", "type": "int"}, {"name": "ts", "type": "ts"}],
            primary_key="id",
            partition_key="ts",
            granularity="month",
        )
        self.db.insert("parts", {"id": 1, "ts": "2026-01-10T00:00:00"})
        self.db.update("parts", 1, {"ts": "2026-05-10T00:00:00"})
        snap = self.db.snapshot()
        self.assertEqual([r["id"] for r in snap.scan("parts", partition="2026-01")], [])
        self.assertEqual([r["id"] for r in snap.scan("parts", partition="2026-05")], [1])
        self.assertEqual(snap.count("parts"), 1)  # no duplicate after move

    def test_ddl_validation(self):
        with self.assertRaises(PFDBError):
            self.db.create_table("bad", [{"name": "id", "type": "int"}],
                                 primary_key="nope", partition_key="id", granularity="month")
        with self.assertRaises(PFDBError):
            self.db.create_table("bad2", [{"name": "id", "type": "int"}],
                                 partition_key="id")  # missing granularity


if __name__ == "__main__":
    unittest.main(verbosity=2)
