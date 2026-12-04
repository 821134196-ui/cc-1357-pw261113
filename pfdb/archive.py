"""Archive task orchestration.

Two strategies share the same partition-directory catalog, reference index and
transaction commit machinery:

* ``pointwise`` - per-row reference decisions.  Referenced rows are rewritten
  into a ``retained`` shard that stays in the table's local data area;
  unreferenced rows are rewritten into an ``archive`` shard under the archive
  root.  Each partition switch is one atomic commit that swaps the catalog view
  and records durable task progress.  A follow-up *reconcile* pass re-applies
  the reference predicate after hooks / concurrent reference changes, so
  references added or removed while archiving converge to the correct location.
* ``coarse`` - "keep a small number of old partitions".  The newest
  ``keep_partitions`` candidate partitions are left whole and untouched as a
  retention window; every older candidate partition is relocated as an intact
  bundle (segment files copied into the archive area) and the catalog repoints
  the partition view at the archive directory.  No per-row filtering.

In both cases reads go through the catalog's shard list, so the physical
destination is transparent to snapshots and FK resolution.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .codec import canon_key, now_iso
from .engine import CommitPlan, Database
from .errors import ArchiveError, NotFound
from .refs import RefIndex
from .snapshot import Snapshot
from .store import read_jsonl


# ---------------------------------------------------------------------------
# Configuration / report / hooks
# ---------------------------------------------------------------------------


@dataclass
class ArchiveConfig:
    task_id: str
    ref_table: str
    strategy: str = "pointwise"  # "pointwise" | "coarse"
    partitions: list[str] | None = None
    cutoff: str | None = None
    active_ref_tables: list[str] | None = None
    archive_name: str = "archive"
    keep_partitions: int = 0
    segment_rows: int = 512
    reconcile: bool = True

    def __post_init__(self) -> None:
        if self.strategy not in ("pointwise", "coarse"):
            raise ArchiveError(f"unknown archive strategy {self.strategy!r}")
        if not self.task_id or not self.ref_table:
            raise ArchiveError("task_id and ref_table are required")
        if self.keep_partitions < 0:
            raise ArchiveError("keep_partitions must be >= 0")
        if self.segment_rows < 1:
            raise ArchiveError("segment_rows must be >= 1")

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "ref_table": self.ref_table,
            "strategy": self.strategy,
            "partitions": self.partitions,
            "cutoff": self.cutoff,
            "active_ref_tables": self.active_ref_tables,
            "archive_name": self.archive_name,
            "keep_partitions": self.keep_partitions,
            "segment_rows": self.segment_rows,
            "reconcile": self.reconcile,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "ArchiveConfig":
        return cls(**{k: d[k] for k in cls.__dataclass_fields__ if k in d})


@dataclass
class ArchiveHooks:
    """Observability / injection points.

    Callbacks receive ``(db, task_state, pid, stats)`` and run *after* a
    partition's batch transaction is durable and *before* the reconcile phase.
    Tests use them to add/remove references mid-archive or to simulate a hard
    crash (raise :class:`~pfdb.errors.SimulatedCrash` or ``os._exit``).
    """

    after_archived: Callable[[Database, dict[str, Any], str, dict[str, Any]], None] | None = None
    after_reconciled: Callable[[Database, dict[str, Any], str, dict[str, Any]], None] | None = None


@dataclass
class ArchiveReport:
    task_id: str
    strategy: str
    status: str
    partitions: list[str] = field(default_factory=list)
    per_partition: dict[str, dict[str, Any]] = field(default_factory=dict)
    txids: list[int] = field(default_factory=list)
    resumed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "strategy": self.strategy,
            "status": self.status,
            "partitions": self.partitions,
            "per_partition": self.per_partition,
            "txids": self.txids,
            "resumed": self.resumed,
        }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def resolve_partitions(catalog: dict[str, Any], cfg: ArchiveConfig) -> list[str]:
    tdef = catalog.get("tables", {}).get(cfg.ref_table)
    if tdef is None:
        raise NotFound(f"archive target table {cfg.ref_table!r} does not exist")
    if tdef.get("kind") != "partitioned":
        raise ArchiveError(f"archive target {cfg.ref_table!r} is not partitioned")
    all_pids = sorted(tdef.get("partitions", {}).keys())
    if cfg.partitions is not None:
        missing = [p for p in cfg.partitions if p not in tdef["partitions"]]
        if missing:
            raise ArchiveError(f"partitions do not exist: {missing}")
        return sorted(set(cfg.partitions))
    if cfg.cutoff is not None:
        return [p for p in all_pids if p <= cfg.cutoff]
    return list(all_pids)


def active_tables_for(catalog: dict[str, Any], cfg: ArchiveConfig) -> list[str]:
    if cfg.active_ref_tables is not None:
        return list(cfg.active_ref_tables)
    return sorted(
        {
            fk["table"]
            for fk in catalog.get("foreign_keys", [])
            if fk.get("ref_table") == cfg.ref_table
        }
    )


def referenced_keys(
    refs: RefIndex, catalog: dict[str, Any], cfg: ArchiveConfig
) -> set[str]:
    return refs.referenced_pk_keys(
        cfg.ref_table, active_tables_for(catalog, cfg)
    )


def _chunks(items: list[Any], size: int) -> list[list[Any]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------


class _ArchiveRunner:
    def __init__(self, db: Database, cfg: ArchiveConfig, hooks: ArchiveHooks | None):
        self.db = db
        self.cfg = cfg
        self.hooks = hooks or ArchiveHooks()
        self.txids: list[int] = []
        self.per_partition: dict[str, dict[str, Any]] = {}

    # ------------------------------------------------------------- task setup
    def ensure_task(self) -> dict[str, Any]:
        cat = self.db.current_catalog()
        existing = cat.get("archive_tasks", {}).get(self.cfg.task_id)
        if existing is not None:
            self.cfg = ArchiveConfig.from_dict(existing["config"])
            return existing

        pids = resolve_partitions(cat, self.cfg)
        if not pids:
            raise ArchiveError(
                f"no partitions match archive selection for {self.cfg.ref_table!r}"
            )
        task = {
            "task_id": self.cfg.task_id,
            "strategy": self.cfg.strategy,
            "ref_table": self.cfg.ref_table,
            "archive_name": self.cfg.archive_name,
            "config": self.cfg.to_dict(),
            "status": "running",
            "created_ts": now_iso(),
            "updated_ts": now_iso(),
            "partition_order": pids,
            "progress": {},
            "summary": {},
        }

        def build(cat0: dict[str, Any], refs: RefIndex, txid: int) -> CommitPlan:
            cat2 = copy.deepcopy(cat0)
            cat2.setdefault("archive_tasks", {})[self.cfg.task_id] = task
            return CommitPlan(cat2, refs.copy(), [])

        txid = self.db._commit(build)
        self.txids.append(txid)
        return self.db.current_catalog()["archive_tasks"][self.cfg.task_id]

    # ------------------------------------------------------------ pointwise
    def _pointwise_archive_builder(self, pid: str):
        cfg = self.cfg
        holder: dict[str, Any] = {}

        def build(cat: dict[str, Any], refs: RefIndex, txid: int) -> CommitPlan:
            snap = Snapshot(self.db.root, cat)
            tdef = cat["tables"][cfg.ref_table]
            pk_col = tdef["primary_key"]
            rows = snap.scan(cfg.ref_table, partition=pid)
            ref_keys = referenced_keys(refs, cat, cfg)

            kept = [r for r in rows if canon_key(r[pk_col]) in ref_keys]
            moved = [r for r in rows if canon_key(r[pk_col]) not in ref_keys]
            holder["stats"] = {
                "pid": pid,
                "total_rows": len(rows),
                "kept_rows": len(kept),
                "moved_rows": len(moved),
            }

            cat2 = copy.deepcopy(cat)
            pv = cat2["tables"][cfg.ref_table]["partitions"][pid]
            file_writes: list[tuple[str, list[dict[str, Any]]]] = []
            new_shards: list[dict[str, Any]] = []

            if kept:
                dir_rel = f"data/{cfg.ref_table}/_retained/{pid}"
                files = self._write_role_files(
                    kept, pk_col, dir_rel, "ret", txid, file_writes
                )
                new_shards.append(
                    {"role": "retained", "dir": dir_rel, "files": files, "rows": len(kept)}
                )
            if moved:
                dir_rel = f"archive/{cfg.archive_name}/{cfg.ref_table}/{pid}"
                files = self._write_role_files(
                    moved, pk_col, dir_rel, "arc", txid, file_writes
                )
                new_shards.append(
                    {"role": "archive", "dir": dir_rel, "files": files, "rows": len(moved)}
                )

            pv["shards"] = new_shards
            pv["state"] = "archived-pointwise"
            pv["strategy"] = "pointwise"
            pv["archived_tx"] = txid

            prog = cat2["archive_tasks"][cfg.task_id].setdefault("progress", {})[pid] = {
                "phase": "archived",
                "txid": txid,
                "total_rows": len(rows),
                "kept_rows": len(kept),
                "moved_rows": len(moved),
            }
            cat2["archive_tasks"][cfg.task_id]["updated_ts"] = now_iso()
            return CommitPlan(cat2, refs.copy(), file_writes)

        return build, holder

    def _reconcile_builder(self, pid: str):
        cfg = self.cfg
        holder: dict[str, Any] = {}

        def build(cat: dict[str, Any], refs: RefIndex, txid: int) -> CommitPlan:
            snap = Snapshot(self.db.root, cat)
            tdef = cat["tables"][cfg.ref_table]
            pk_col = tdef["primary_key"]
            rows = snap.scan(cfg.ref_table, partition=pid)
            locations = snap.locate_map(cfg.ref_table, partition=pid)
            ref_keys = referenced_keys(refs, cat, cfg)

            desired: dict[str, str] = {}
            for r in rows:
                k = canon_key(r[pk_col])
                desired[k] = "retained" if k in ref_keys else "archive"

            drift = [k for k, role in desired.items() if locations.get(k, {}).get("role") != role]
            holder["stats"] = {"pid": pid, "changed": bool(drift), "drift_rows": len(drift)}

            cat2 = copy.deepcopy(cat)
            task = cat2["archive_tasks"][cfg.task_id]
            prog = task.setdefault("progress", {}).setdefault(pid, {})

            if not drift:
                prog.update({"phase": "reconciled", "reconcile_tx": txid, "changed": False})
                task["updated_ts"] = now_iso()
                return CommitPlan(cat2, refs.copy(), [])

            kept = [r for r in rows if desired[canon_key(r[pk_col])] == "retained"]
            moved = [r for r in rows if desired[canon_key(r[pk_col])] == "archive"]

            pv = cat2["tables"][cfg.ref_table]["partitions"][pid]
            file_writes: list[tuple[str, list[dict[str, Any]]]] = []
            new_shards: list[dict[str, Any]] = []
            if kept:
                dir_rel = f"data/{cfg.ref_table}/_retained/{pid}"
                files = self._write_role_files(
                    kept, pk_col, dir_rel, "ret", txid, file_writes
                )
                new_shards.append(
                    {"role": "retained", "dir": dir_rel, "files": files, "rows": len(kept)}
                )
            if moved:
                dir_rel = f"archive/{cfg.archive_name}/{cfg.ref_table}/{pid}"
                files = self._write_role_files(
                    moved, pk_col, dir_rel, "arc", txid, file_writes
                )
                new_shards.append(
                    {"role": "archive", "dir": dir_rel, "files": files, "rows": len(moved)}
                )
            pv["shards"] = new_shards
            pv["state"] = "archived-pointwise"
            pv["strategy"] = "pointwise"

            prog.update(
                {
                    "phase": "reconciled",
                    "reconcile_tx": txid,
                    "changed": True,
                    "drift_rows": len(drift),
                    "kept_rows": len(kept),
                    "moved_rows": len(moved),
                }
            )
            task["updated_ts"] = now_iso()
            return CommitPlan(cat2, refs.copy(), file_writes)

        return build, holder

    def _write_role_files(
        self,
        rows: list[dict[str, Any]],
        pk_col: str,
        dir_rel: str,
        prefix: str,
        txid: int,
        file_writes: list[tuple[str, list[dict[str, Any]]]],
    ) -> list[str]:
        rels: list[str] = []
        for i, chunk in enumerate(_chunks(rows, self.cfg.segment_rows)):
            rel = f"{dir_rel}/{prefix}-tx{txid:010d}-{i}.jsonl"
            records = [
                {"op": "put", "pk": r[pk_col], "row": r, "tx": txid} for r in chunk
            ]
            file_writes.append((rel, records))
            rels.append(rel)
        return rels

    # --------------------------------------------------------------- coarse
    def _coarse_keep_builder(self, pid: str):
        cfg = self.cfg

        def build(cat: dict[str, Any], refs: RefIndex, txid: int) -> CommitPlan:
            cat2 = copy.deepcopy(cat)
            pv = cat2["tables"][cfg.ref_table]["partitions"][pid]
            pv["state"] = "live"
            pv["retention_window"] = True
            task = cat2["archive_tasks"][cfg.task_id]
            task.setdefault("progress", {})[pid] = {
                "phase": "kept-window",
                "txid": txid,
                "reason": f"newest {cfg.keep_partitions} candidate partitions kept whole",
            }
            task["updated_ts"] = now_iso()
            return CommitPlan(cat2, refs.copy(), [])

        return build

    def _coarse_move_builder(self, pid: str):
        cfg = self.cfg
        holder: dict[str, Any] = {}

        def build(cat: dict[str, Any], refs: RefIndex, txid: int) -> CommitPlan:
            cat2 = copy.deepcopy(cat)
            pv = cat2["tables"][cfg.ref_table]["partitions"][pid]
            dst_dir = f"archive/{cfg.archive_name}/{cfg.ref_table}/{pid}"
            file_writes: list[tuple[str, list[dict[str, Any]]]] = []
            new_shards: list[dict[str, Any]] = []
            total_files = 0
            total_records = 0
            for shard in pv.get("shards", []):
                new_files: list[str] = []
                shard_records = 0
                for rel in shard.get("files", []):
                    records = read_jsonl(self.db.root / rel)
                    dst_rel = f"{dst_dir}/{Path(rel).name}"
                    file_writes.append((dst_rel, records))
                    new_files.append(dst_rel)
                    total_files += 1
                    shard_records += len(records)
                total_records += shard_records
                new_shards.append(
                    {"role": "archive", "dir": dst_dir, "files": new_files,
                     "rows": shard_records or shard.get("rows")}
                )
            pv["shards"] = new_shards
            pv["state"] = "archived-coarse"
            pv["strategy"] = "coarse"
            pv["moved_tx"] = txid

            cat2["archive_tasks"][cfg.task_id].setdefault("progress", {})[pid] = {
                "phase": "moved",
                "txid": txid,
                "files": total_files,
                "records": total_records,
            }
            cat2["archive_tasks"][cfg.task_id]["updated_ts"] = now_iso()
            holder["stats"] = {"pid": pid, "files": total_files, "records": total_records}
            return CommitPlan(cat2, refs.copy(), file_writes)

        return build, holder

    # ----------------------------------------------------------------- loop
    def _task_view(self) -> dict[str, Any]:
        return self.db.current_catalog()["archive_tasks"][self.cfg.task_id]

    def _fire(self, name: str, task: dict[str, Any], pid: str, stats: dict[str, Any]) -> None:
        cb = getattr(self.hooks, name, None)
        if cb is not None:
            cb(self.db, task, pid, stats)

    def _finish(self) -> ArchiveReport:
        task = self._task_view()
        if task.get("status") != "completed":
            summary = {
                "partitions": task.get("partition_order", []),
                "progress": task.get("progress", {}),
                "txids": self.txids,
                "finished_ts": now_iso(),
            }

            def build(cat: dict[str, Any], refs: RefIndex, txid: int) -> CommitPlan:
                cat2 = copy.deepcopy(cat)
                t = cat2["archive_tasks"][self.cfg.task_id]
                t["status"] = "completed"
                t["finished_ts"] = now_iso()
                t["summary"] = summary
                return CommitPlan(cat2, refs.copy(), [])

            self.txids.append(self.db._commit(build))
            task = self._task_view()

        return ArchiveReport(
            task_id=self.cfg.task_id,
            strategy=self.cfg.strategy,
            status=task["status"],
            partitions=list(task.get("partition_order", [])),
            per_partition=self.per_partition,
            txids=list(self.txids),
            resumed=bool(getattr(self, "_resumed", False)),
        )

    def run(self, resumed: bool = False) -> ArchiveReport:
        self._resumed = resumed  # type: ignore[attr-defined]
        task = self.ensure_task()
        pids = list(task["partition_order"])
        keep_set: set[str] = set()
        if self.cfg.strategy == "coarse" and self.cfg.keep_partitions > 0:
            keep_set = set(pids[-self.cfg.keep_partitions :])

        for pid in pids:
            prog = task.get("progress", {}).get(pid) or {}
            phase = prog.get("phase")

            if self.cfg.strategy == "pointwise":
                if phase not in ("archived", "reconciled"):
                    builder, holder = self._pointwise_archive_builder(pid)
                    self.txids.append(self.db._commit(builder))
                    stats = holder.get("stats", {})
                    self.per_partition[pid] = {"archive": stats}
                    task = self._task_view()
                    self._fire("after_archived", task, pid, stats)
                    # Reload progress in case the hook committed reference changes.
                    prog = task.get("progress", {}).get(pid) or {}

                if prog.get("phase") != "reconciled" and self.cfg.reconcile:
                    builder, holder = self._reconcile_builder(pid)
                    self.txids.append(self.db._commit(builder))
                    rstats = holder.get("stats", {})
                    self.per_partition.setdefault(pid, {})["reconcile"] = rstats
                    task = self._task_view()
                    self._fire("after_reconciled", task, pid, rstats)

            else:  # coarse
                if phase in ("moved", "kept-window"):
                    continue
                if pid in keep_set:
                    self.txids.append(self.db._commit(self._coarse_keep_builder(pid)))
                    stats = {"pid": pid, "kept_whole": True}
                else:
                    builder, holder = self._coarse_move_builder(pid)
                    self.txids.append(self.db._commit(builder))
                    stats = holder.get("stats", {})
                self.per_partition[pid] = {"coarse": stats}
                task = self._task_view()
                self._fire("after_archived", task, pid, stats)

        return self._finish()


def archive(
    db: Database,
    config: ArchiveConfig,
    hooks: ArchiveHooks | None = None,
) -> ArchiveReport:
    """Create (or resume, if ``config.task_id`` already exists) an archive task."""
    runner = _ArchiveRunner(db, config, hooks)
    return runner.run(resumed=False)


def resume_archive(
    db: Database,
    task_id: str,
    hooks: ArchiveHooks | None = None,
) -> ArchiveReport:
    """Resume a durable archive task after a restart / crash."""
    cat = db.current_catalog()
    task = cat.get("archive_tasks", {}).get(task_id)
    if task is None:
        raise ArchiveError(f"no archive task {task_id!r} in catalog")
    config = ArchiveConfig.from_dict(task["config"])
    runner = _ArchiveRunner(db, config, hooks)
    runner.txids = []
    return runner.run(resumed=True)
