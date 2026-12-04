"""Foreign-key enforcement and the location-independent reference index."""

import tempfile
import unittest
from pathlib import Path

from pfdb import Database, IntegrityViolation, ArchiveConfig, archive
from pfdb.scenarios import build_schema


def fresh_db():
    tmp = tempfile.mkdtemp(prefix="pfdb-fk-")
    db = Database.create(Path(tmp) / "db")
    build_schema(db)
    return db


class TestForeignKeys(unittest.TestCase):
    def setUp(self):
        self.db = fresh_db()
        self.db.insert_many(
            "events",
            [
                {"id": 1, "ts": "2026-01-01T00:00:00", "label": "e1", "score": 1},
                {"id": 2, "ts": "2026-02-01T00:00:00", "label": "e2", "score": 2},
            ],
        )

    def test_valid_reference_records_edge(self):
        self.db.insert("comments", {"id": 10, "event_id": 1, "body": "ok"})
        refs = self.db.current_refs()
        edges = refs.edges_for("events", 1)
        self.assertEqual(len(edges), 1)
        self.assertEqual(edges[0]["src_table"], "comments")
        self.assertEqual(edges[0]["src_pk"], 10)
        self.assertEqual(refs.referenced_pk_keys("events", ["comments"]), {"1"})
        joined = self.db.snapshot().join("comments", "event_id", "events")
        self.assertEqual(len(joined), 1)
        self.assertEqual(joined[0]["_parent"]["label"], "e1")

    def test_missing_parent_rejected(self):
        with self.assertRaises(IntegrityViolation):
            self.db.insert("comments", {"id": 11, "event_id": 999, "body": "bad"})
        # The failed transaction left no comment and no edge.
        self.assertEqual(self.db.snapshot().count("comments"), 0)
        self.assertEqual(self.db.current_refs().edge_count(), 0)

    def test_multi_statement_txn_is_atomic(self):
        with self.db.transaction() as txn:
            txn.insert("events", {"id": 3, "ts": "2026-03-01T00:00:00",
                                  "label": "e3", "score": 3})
            txn.insert("comments", {"id": 20, "event_id": 3, "body": "in-txn"})
        snap = self.db.snapshot()
        self.assertIsNotNone(snap.get("events", 3))
        self.assertIsNotNone(snap.get("comments", 20))
        self.assertEqual(self.db.current_refs().edge_count(), 1)

        # A failing statement rolls back the whole transaction.
        with self.assertRaises(IntegrityViolation):
            with self.db.transaction() as txn:
                txn.insert("events", {"id": 4, "ts": "2026-04-01T00:00:00",
                                      "label": "e4", "score": 4})
                txn.insert("comments", {"id": 21, "event_id": -1, "body": "bad-parent"})
        self.assertIsNone(self.db.snapshot().get("events", 4))
        self.assertIsNone(self.db.snapshot().get("comments", 21))

    def test_exception_in_txn_body_rolls_back(self):
        with self.assertRaises(RuntimeError):
            with self.db.transaction() as txn:
                txn.insert("comments", {"id": 30, "event_id": 1, "body": "will-rollback"})
                raise RuntimeError("user failure")
        self.assertIsNone(self.db.snapshot().get("comments", 30))
        self.assertEqual(self.db.current_refs().edge_count(), 0)

    def test_restrict_delete_referenced_parent(self):
        self.db.insert("comments", {"id": 40, "event_id": 1, "body": "keep"})
        with self.assertRaises(IntegrityViolation):
            self.db.delete("events", 1)
        self.assertIsNotNone(self.db.snapshot().get("events", 1))

    def test_remove_child_then_delete_parent(self):
        self.db.insert("comments", {"id": 41, "event_id": 1, "body": "x"})
        self.db.delete("comments", 41)
        self.assertEqual(self.db.current_refs().edge_count(), 0)
        self.db.delete("events", 1)  # now allowed
        self.assertIsNone(self.db.snapshot().get("events", 1))

    def test_update_fk_column_moves_edge(self):
        self.db.insert("comments", {"id": 50, "event_id": 1, "body": "move"})
        self.db.update("comments", 50, {"event_id": 2})
        refs = self.db.current_refs()
        self.assertEqual(refs.edges_for("events", 1), [])
        self.assertEqual(len(refs.edges_for("events", 2)), 1)
        # The comment now joins to event 2.
        joined = self.db.snapshot().join("comments", "event_id", "events")
        self.assertEqual(joined[0]["_parent"]["id"], 2)

    def test_nullable_fk_value_creates_no_edge(self):
        # The schema has no NOT NULL; a NULL FK is allowed and unindexed.
        self.db.insert("comments", {"id": 60, "event_id": None, "body": "orphan"})
        self.assertEqual(self.db.current_refs().edge_count(), 0)
        self.assertEqual(self.db.snapshot().count("comments"), 1)

    def test_fk_resolves_through_archive_routing(self):
        """A reference added after the parent row was archived still validates
        and joins through the transparent retained/archive shard routing."""
        self.db.insert_many(
            "events",
            [
                {"id": 10, "ts": "2025-12-01T00:00:00", "label": "old", "score": 0},
                {"id": 11, "ts": "2025-12-02T00:00:00", "label": "old2", "score": 0},
            ],
        )
        cfg = ArchiveConfig(
            task_id="fk-transparent",
            ref_table="events",
            strategy="pointwise",
            partitions=["2025-12"],
            active_ref_tables=["comments"],
            archive_name="fktest",
            segment_rows=100,
        )
        archive(self.db, cfg)
        snap = self.db.snapshot()
        loc = snap.locate_map("events", partition="2025-12")
        # No references existed at archive time -> both rows went to archive.
        self.assertEqual({loc[str(10)]["role"], loc[str(11)]["role"]}, {"archive"})

        # New FK pointing at an archived row must pass enforcement.
        self.db.insert("comments", {"id": 70, "event_id": 10, "body": "late-ref"})
        joined = self.db.snapshot().join("comments", "event_id", "events")
        self.assertEqual(len(joined), 1)
        self.assertEqual(joined[0]["_parent"]["id"], 10)
        self.assertEqual(self.db.current_refs().edges_for("events", 10)[0]["src_pk"], 70)


if __name__ == "__main__":
    unittest.main(verbosity=2)
