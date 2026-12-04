#!/usr/bin/env python3
"""Subprocess restart driver for the archive task crash test.

Phases:
  seed   <root>   build restart fixture, run pointwise archive, hard-exit(7)
                   right after archiving the partition named by PFDB_CRASH_PID
                   (default 2026-02) - a real process death with no cleanup
  resume <root>   open the database fresh and resume the durable task
  verify <root>    open and print a final invariant summary

The unittest ``tests/test_restart_subprocess.py`` drives these phases.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from pfdb import ArchiveConfig, ArchiveHooks, Database, archive, resume_archive  # noqa: E402
from pfdb.codec import canon_key, partition_id, row_signature  # noqa: E402
from pfdb.scenarios import build_restart_scenario  # noqa: E402

TASK_ID = "restart-demo"
PIDS = ["2026-01", "2026-02", "2026-03", "2026-04"]


def _config() -> ArchiveConfig:
    return ArchiveConfig(
        task_id=TASK_ID,
        ref_table="events",
        strategy="pointwise",
        partitions=PIDS,
        active_ref_tables=["comments"],
        archive_name="restart",
        segment_rows=1000,
        reconcile=True,
    )


def _invariant_summary(db: Database) -> dict:
    snap = db.snapshot()
    rows = snap.scan("events")
    loc = snap.locate_map("events")
    refs = db.current_refs()
    ref_keys = refs.referenced_pk_keys("events", ["comments"])
    bad_location = []
    for r in rows:
        pid = partition_id(r["ts"], "month")
        if pid not in PIDS:
            continue
        k = canon_key(r["id"])
        want = "retained" if k in ref_keys else "archive"
        got = loc.get(k, {}).get("role")
        if got != want:
            bad_location.append({"id": r["id"], "pid": pid, "role": got, "want": want})
    comments = snap.scan("comments")
    unresolved = [c["id"] for c in comments if snap.get("events", c["event_id"]) is None]
    cat = db.current_catalog()
    task = cat["archive_tasks"].get(TASK_ID)
    return {
        "events_total": len(rows),
        "comments_total": len(comments),
        "visible_signature": row_signature(rows),
        "bad_location": bad_location,
        "unresolved_fk_comments": unresolved,
        "task_status": task["status"] if task else None,
        "progress": task["progress"] if task else None,
        "catalog_version": cat["version"],
    }


def main() -> int:
    phase = sys.argv[1]
    root = Path(sys.argv[2])

    if phase == "seed":
        build_restart_scenario(root)
        db = Database.open(root)
        crash_pid = os.environ.get("PFDB_CRASH_PID", "2026-02")

        def after_archived(db_, task, pid, stats):
            if pid == crash_pid:
                sys.stderr.write(
                    f"[restart-driver] hard crash (os._exit) after {pid} "
                    f"stats={stats}\n"
                )
                sys.stderr.flush()
                os._exit(7)

        report = archive(db, _config(), hooks=ArchiveHooks(after_archived=after_archived))
        print("SEED_UNEXPECTED_COMPLETION " + json.dumps(report.to_dict()))
        return 0

    if phase == "resume":
        db = Database.open(root)
        report = resume_archive(db, TASK_ID)
        summary = _invariant_summary(db)
        summary["report"] = report.to_dict()
        print("RESULT_JSON " + json.dumps(summary, ensure_ascii=False, default=str))
        return 0

    if phase == "verify":
        db = Database.open(root)
        summary = _invariant_summary(db)
        print("RESULT_JSON " + json.dumps(summary, ensure_ascii=False, default=str))
        ok = (
            summary["task_status"] == "completed"
            and not summary["bad_location"]
            and not summary["unresolved_fk_comments"]
            and summary["events_total"] == 200
            and summary["comments_total"] == 40
        )
        return 0 if ok else 2

    print(f"unknown phase {phase!r}", file=sys.stderr)
    return 64


if __name__ == "__main__":
    raise SystemExit(main())
