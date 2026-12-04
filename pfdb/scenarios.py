"""Deterministic scenario builders used by tests, the CLI driver and the
strategy comparison.  All data is generated from fixed seeds so the two
strategies are evaluated on byte-identical logical inputs.
"""

from __future__ import annotations

import random
from pathlib import Path
from typing import Any

from .archive import ArchiveConfig
from .codec import canon_key
from .engine import Database


EVENT_COLUMNS = [
    {"name": "id", "type": "int"},
    {"name": "ts", "type": "ts"},
    {"name": "label", "type": "text"},
    {"name": "score", "type": "int"},
]

COMMENT_COLUMNS = [
    {"name": "id", "type": "int"},
    {"name": "event_id", "type": "int"},
    {"name": "body", "type": "text"},
]

EVENT_FK = [
    {
        "name": "fk_comments_event",
        "table": "comments",
        "column": "event_id",
        "ref_table": "events",
        "ref_column": "id",
        "on_delete": "restrict",
    }
]


def build_schema(db: Database) -> None:
    db.create_table(
        "events",
        EVENT_COLUMNS,
        primary_key="id",
        partition_key="ts",
        granularity="month",
    )
    db.create_table(
        "comments",
        COMMENT_COLUMNS,
        primary_key="id",
        foreign_keys=EVENT_FK,
    )


def build_race_fixture(root: str | Path) -> Database:
    """Small deterministic fixture for the reference-race tests.

    Layout (month partitions of ``events``):

    * 2026-01 ids 1..6: 1,2 referenced; 3..6 unreferenced.
    * 2026-02 ids 101..104: only 101 referenced (single comment).
    * 2026-03 ids 201..204: only 201 referenced (single comment).
    * 2026-04 ids 301..302: 301 referenced (outside archive cutoff).

    Race hooks mutate exactly the anchor rows::

        after 2026-01: add comment -> event 3   (archived row gains reference)
        after 2026-02: delete comment 2001     (101 loses its last reference)
        after 2026-03: add comment -> event 202; delete comment 3001 (201)
    """
    db = Database.create(root)
    build_schema(db)

    events: list[dict[str, Any]] = []
    jan = [1, 2, 3, 4, 5, 6]
    for i, eid in enumerate(jan, start=1):
        events.append(
            {"id": eid, "ts": f"2026-01-{i:02d}T09:00:00", "label": f"jan-{eid}", "score": eid}
        )
    for i, eid in enumerate([101, 102, 103, 104], start=1):
        events.append(
            {"id": eid, "ts": f"2026-02-{i:02d}T09:00:00", "label": f"feb-{eid}", "score": eid}
        )
    for i, eid in enumerate([201, 202, 203, 204], start=1):
        events.append(
            {"id": eid, "ts": f"2026-03-{i:02d}T09:00:00", "label": f"mar-{eid}", "score": eid}
        )
    for i, eid in enumerate([301, 302], start=1):
        events.append(
            {"id": eid, "ts": f"2026-04-{i:02d}T09:00:00", "label": f"apr-{eid}", "score": eid}
        )
    db.insert_many("events", events)

    comments = [
        {"id": 1001, "event_id": 1, "body": "c-1"},
        {"id": 1002, "event_id": 2, "body": "c-2"},
        {"id": 2001, "event_id": 101, "body": "c-101"},
        {"id": 3001, "event_id": 201, "body": "c-201"},
        {"id": 4001, "event_id": 301, "body": "c-301"},
    ]
    db.insert_many("comments", comments)
    return db


def race_config(task_id: str = "race-demo", **overrides: Any) -> ArchiveConfig:
    params: dict[str, Any] = dict(
        task_id=task_id,
        ref_table="events",
        strategy="pointwise",
        partitions=["2026-01", "2026-02", "2026-03"],
        active_ref_tables=["comments"],
        archive_name="race",
        segment_rows=1000,
        reconcile=True,
    )
    params.update(overrides)
    return ArchiveConfig(**params)


def race_hooks(db: Database):
    """Build the deterministic add/remove-reference race hooks for the fixture."""
    from .archive import ArchiveHooks

    def after_archived(db_, task, pid, stats):
        if pid == "2026-01":
            # A row moved to archive (id=3) gains a reference mid-archive.
            db_.insert("comments", {"id": 9001, "event_id": 3, "body": "late-add-jan"})
        elif pid == "2026-02":
            # The only reference to retained row 101 is removed.
            db_.delete("comments", 2001)
        elif pid == "2026-03":
            db_.insert("comments", {"id": 9002, "event_id": 202, "body": "late-add-mar"})
            db_.delete("comments", 3001)

    return ArchiveHooks(after_archived=after_archived)


def build_restart_scenario(root: str | Path) -> Database:
    """Four monthly partitions x 50 events with 10 referenced per month."""
    db = Database.create(root)
    build_schema(db)
    events: list[dict[str, Any]] = []
    for month in range(1, 5):
        base = (month - 1) * 100 + 1
        for i in range(50):
            eid = base + i
            day = (i % 28) + 1
            events.append(
                {
                    "id": eid,
                    "ts": f"2026-{month:02d}-{day:02d}T{(i % 24):02d}:00:00",
                    "label": f"e-{eid}",
                    "score": i,
                }
            )
    db.insert_many("events", events)

    comments: list[dict[str, Any]] = []
    cid = 1
    for month in range(1, 5):
        base = (month - 1) * 100 + 1
        for j in range(10):  # first 10 events of each month are referenced
            eid = base + j
            comments.append({"id": cid, "event_id": eid, "body": f"ref-{cid}"})
            cid += 1
    db.insert_many("comments", comments)
    return db


def build_comparison_scenario(root: str | Path, seed: int = 20261205) -> dict[str, Any]:
    """Large deterministic scenario for the strategy comparison.

    6 monthly partitions (Jan-Jun 2026), 200 events each = 1200 rows.
    The archive window is Jan-Mar (600 old rows).  120 comments explicitly
    reference the first 40 events of each old month; a seeded RNG adds 360
    more comments across all months.
    """
    root = Path(root)
    db = Database.create(root)
    build_schema(db)

    events: list[dict[str, Any]] = []
    for month in range(1, 7):
        for i in range(1, 201):
            eid = (month - 1) * 200 + i
            day = (i % 28) + 1
            events.append(
                {
                    "id": eid,
                    "ts": f"2026-{month:02d}-{day:02d}T{(i % 24):02d}:00:00",
                    "label": f"event-{eid}",
                    "score": i % 100,
                }
            )
    db.insert_many("events", events)

    comments: list[dict[str, Any]] = []
    cid = 1
    # Deterministic anchor references into every archived month.
    for month in (1, 2, 3):
        base = (month - 1) * 200
        for j in range(1, 41):
            comments.append(
                {"id": cid, "event_id": base + j, "body": f"anchor-{cid}"}
            )
            cid += 1

    rng = random.Random(seed)
    all_event_ids = list(range(1, 1201))
    for _ in range(360):
        eid = rng.choice(all_event_ids)
        comments.append(
            {"id": cid, "event_id": eid, "body": f"rand-{cid}-{rng.randint(0, 10**6)}"}
        )
        cid += 1
    db.insert_many("comments", comments)

    snap = db.snapshot()
    info = {
        "seed": seed,
        "n_events": len(events),
        "n_comments": len(comments),
        "months": [f"2026-{m:02d}" for m in range(1, 7)],
        "archive_pids": ["2026-01", "2026-02", "2026-03"],
        "expected_event_signature": None,  # filled by caller via row_signature
    }
    old_rows = []
    for pid in info["archive_pids"]:
        old_rows.extend(snap.scan("events", partition=pid))
    info["old_window_rows"] = len(old_rows)
    info["old_referenced_pks"] = sorted(
        db.current_refs().referenced_pk_keys("events", ["comments"])
    )
    ref_keys = set(info["old_referenced_pks"])
    info["old_referenced_count"] = sum(
        1 for r in old_rows if canon_key(r["id"]) in ref_keys
    )
    return {"db": db, "info": info}
