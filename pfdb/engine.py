"""The embedded database engine.

Commit protocol (single writer per root, serialised by a process RLock and a
cross-process ``flock``)::

    1. reload the committed catalog + reference index from disk
    2. run the transaction planner: validate, compute the next catalog image
       and reference-index image, and produce immutable segment files
    3. write segment files (unique txid-prefixed names; inert until catalog
       references them)
    4. write ``journal/<txid>.json`` containing the full after-images
    5. append the COMMIT marker to ``commit.log`` + fsync   <- commit point
    6. install immutable ``catalogs/catalog-<txid>.json``, atomically replace
       ``catalog.json`` / ``refs.json`` (+ versioned refs image)

Recovery on open replays every journal whose txid has a commit marker but whose
catalog image has not been installed yet.  A transaction that died before its
commit marker leaves no committed state; its orphan files/journal are harmless
and can be garbage collected.
"""

from __future__ import annotations

import copy
import json
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .codec import canon_key, check_column_value, now_iso, partition_id
from .errors import IntegrityViolation, NotFound, SchemaError, SimulatedCrash  # noqa: F401
from .refs import RefIndex
from .snapshot import Snapshot
from .store import (
    atomic_write_json,
    ensure_dir,
    fsync_dir,
    get_lock_manager,
    read_json,
    write_jsonl_atomic,
)

CATALOG_FORMAT = "pfdb-catalog/1"

_MISSING = object()


@dataclass
class CommitPlan:
    """Everything a commit needs to publish."""

    catalog: dict[str, Any]
    refs: RefIndex
    file_writes: list[tuple[str, list[dict[str, Any]]]] = field(default_factory=list)


class Txn:
    """A staged write transaction.  Changes become visible only on clean exit."""

    def __init__(self, db: "Database"):
        self.db = db
        self.ops: list[tuple] = []
        self._committed = False
        self.txid: int | None = None

    def insert(self, table: str, row: dict[str, Any]) -> "Txn":
        self.ops.append(("insert", table, dict(row)))
        return self

    def insert_many(self, table: str, rows: list[dict[str, Any]]) -> "Txn":
        for row in rows:
            self.ops.append(("insert", table, dict(row)))
        return self

    def update(self, table: str, pk: Any, patch: dict[str, Any]) -> "Txn":
        self.ops.append(("update", table, pk, dict(patch)))
        return self

    def delete(self, table: str, pk: Any) -> "Txn":
        self.ops.append(("delete", table, pk))
        return self

    def __enter__(self) -> "Txn":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc_type is None and not self._committed:
            self._committed = True
            self.txid = self.db._commit_ops(self.ops)
        return False


def initial_catalog() -> dict[str, Any]:
    return {
        "format": CATALOG_FORMAT,
        "db_id": uuid.uuid4().hex,
        "version": 0,
        "created_at": now_iso(),
        "tables": {},
        "foreign_keys": [],
        "archive_tasks": {},
    }


# ---------------------------------------------------------------------------
# Mutation planning
# ---------------------------------------------------------------------------


def _table_colnames(tdef: dict[str, Any]) -> set[str]:
    return {c["name"] for c in tdef.get("columns", [])}


def _validate_row(tdef: dict[str, Any], row: dict[str, Any]) -> None:
    cols = {c["name"]: c for c in tdef.get("columns", [])}
    for name, value in row.items():
        if name not in cols:
            raise SchemaError(f"table {tdef['name']!r} has no column {name!r}")
        check_column_value(name, value, cols[name].get("type", "any"))


def _hot_location(tdef: dict[str, Any], row: dict[str, Any]) -> tuple[str, str, str]:
    """Return ``(pid, dir_rel, pid_for_catalog)`` for a hot write."""
    name = tdef["name"]
    if tdef.get("kind") == "regular":
        return "_all", f"data/{name}/regular", "_all"
    pk_col = tdef["partition_key"]
    pid = partition_id(row[pk_col], tdef["granularity"])
    return pid, f"data/{name}/partitions/{pid}", pid


def plan_mutations(
    root: Path,
    cat: dict[str, Any],
    refs: RefIndex,
    txid: int,
    ops: list[tuple],
) -> CommitPlan:
    """Build the after-images and segment files for a list of row operations."""
    if not ops:
        return CommitPlan(cat, refs.copy(), [])

    snap = Snapshot(root, cat)
    cat2 = copy.deepcopy(cat)
    refs2 = refs.copy()

    fks_by_table: dict[str, list[dict[str, Any]]] = {}
    incoming_by_table: dict[str, list[dict[str, Any]]] = {}
    for fk in cat2.get("foreign_keys", []):
        fks_by_table.setdefault(fk["table"], []).append(fk)
        incoming_by_table.setdefault(fk["ref_table"], []).append(fk)

    # Overlay of this transaction: (table, canon(pk)) -> row dict | None(deleted)
    overlay: dict[tuple[str, str], Any] = {}
    # buckets[(table, pid, dir_rel)] = record list
    buckets: dict[tuple[str, str, str], list[dict[str, Any]]] = {}

    def effective_row(table: str, pk: Any) -> dict[str, Any] | None:
        key = (table, canon_key(pk))
        if key in overlay:
            return overlay[key]
        return snap.get(table, pk)

    def validate_parent(ref_table: str, ref_column: str, value: Any) -> None:
        tdef = cat2["tables"].get(ref_table)
        if tdef is None:
            raise IntegrityViolation(f"foreign key target table {ref_table!r} missing")
        pk_col = tdef["primary_key"]
        if ref_column == pk_col:
            ov = overlay.get((ref_table, canon_key(value)), _MISSING)
            if ov is not _MISSING:
                if ov is None:
                    raise IntegrityViolation(
                        f"foreign key violation: {ref_table}.{ref_column}={value!r} "
                        "was deleted in this transaction"
                    )
                return
        if snap.get_by_column(ref_table, ref_column, value) is None:
            raise IntegrityViolation(
                f"foreign key violation: {ref_table}.{ref_column}={value!r} does not exist"
            )

    def stage_record(table: str, pid: str, dir_rel: str, record: dict[str, Any]) -> None:
        buckets.setdefault((table, pid, dir_rel), []).append(record)

    def add_outgoing_edges(table: str, row: dict[str, Any]) -> None:
        pk_col = cat2["tables"][table]["primary_key"]
        src_pk = row[pk_col]
        for fk in fks_by_table.get(table, []):
            col = fk["column"]
            value = row.get(col)
            if value is None:
                continue
            validate_parent(fk["ref_table"], fk.get("ref_column", "id"), value)
            refs2.add_edge(
                fk["ref_table"], value, table, src_pk, col
            )

    def change_outgoing_edges(
        table: str, old_row: dict[str, Any], new_row: dict[str, Any]
    ) -> None:
        pk_col = cat2["tables"][table]["primary_key"]
        src_pk = old_row[pk_col]
        for fk in fks_by_table.get(table, []):
            col = fk["column"]
            old_v = old_row.get(col)
            new_v = new_row.get(col)
            if canon_key(old_v) == canon_key(new_v):
                continue
            if old_v is not None:
                refs2.remove_edge(fk["ref_table"], old_v, table, src_pk, col)
            if new_v is not None:
                validate_parent(fk["ref_table"], fk.get("ref_column", "id"), new_v)
                refs2.add_edge(fk["ref_table"], new_v, table, src_pk, col)

    def process_insert(table: str, row: dict[str, Any]) -> None:
        if table not in cat2["tables"]:
            raise NotFound(f"unknown table {table!r}")
        tdef = cat2["tables"][table]
        _validate_row(tdef, row)
        pk_col = tdef["primary_key"]
        if pk_col not in row:
            raise SchemaError(f"insert into {table!r} missing primary key {pk_col!r}")
        pk = row[pk_col]
        pk_key = canon_key(pk)
        prior = overlay.get((table, pk_key), _MISSING)
        if prior is not _MISSING and prior is not None:
            raise IntegrityViolation(f"duplicate primary key {pk!r} in table {table!r}")
        if prior is _MISSING and snap.get(table, pk) is not None:
            raise IntegrityViolation(f"duplicate primary key {pk!r} in table {table!r}")
        overlay[(table, pk_key)] = dict(row)
        pid, dir_rel, _pid = _hot_location(tdef, row)
        stage_record(
            table, pid, dir_rel,
            {"op": "put", "pk": pk, "row": dict(row), "tx": txid},
        )
        add_outgoing_edges(table, row)

    def process_update(table: str, pk: Any, patch: dict[str, Any]) -> None:
        if table not in cat2["tables"]:
            raise NotFound(f"unknown table {table!r}")
        tdef = cat2["tables"][table]
        pk_col = tdef["primary_key"]
        if pk_col in patch and canon_key(patch[pk_col]) != canon_key(pk):
            raise SchemaError("primary key is immutable")
        old = effective_row(table, pk)
        if old is None:
            raise NotFound(f"row {pk!r} not found in table {table!r}")
        _validate_row(tdef, patch)
        merged = {**old, **patch}
        overlay[(table, canon_key(pk))] = dict(merged)

        old_pid, old_dir, _ = _hot_location(tdef, old)
        new_pid, new_dir, _ = _hot_location(tdef, merged)
        stage_record(
            table, new_pid, new_dir,
            {"op": "put", "pk": pk, "row": dict(merged), "tx": txid},
        )
        if old_dir != new_dir:
            # The partition key moved: tombstone the old partition location.
            stage_record(
                table, old_pid, old_dir,
                {"op": "del", "pk": pk, "tx": txid},
            )
        change_outgoing_edges(table, old, merged)

    def process_delete(table: str, pk: Any, queue: list[tuple]) -> None:
        if table not in cat2["tables"]:
            raise NotFound(f"unknown table {table!r}")
        tdef = cat2["tables"][table]
        pk_col = tdef["primary_key"]
        old = effective_row(table, pk)
        if old is None:
            raise NotFound(f"row {pk!r} not found in table {table!r}")
        overlay[(table, canon_key(pk))] = None

        pid, dir_rel, _ = _hot_location(tdef, old)
        stage_record(
            table, pid, dir_rel,
            {"op": "del", "pk": pk, "tx": txid},
        )
        # Remove this row's own outgoing FK edges.
        for fk in fks_by_table.get(table, []):
            value = old.get(fk["column"])
            if value is not None:
                refs2.remove_edge(
                    fk["ref_table"], value, table, old[pk_col], fk["column"]
                )
        # Enforce / cascade incoming references.
        for fk in incoming_by_table.get(table, []):
            ref_col = fk.get("ref_column", "id")
            parent_value = old.get(ref_col, pk)
            for edge in refs2.edges_for(table, parent_value):
                if edge.get("col") != fk["column"]:
                    continue
                if fk.get("on_delete", "restrict") == "cascade":
                    queue.append(("delete", edge["src_table"], edge["src_pk"]))
                else:
                    raise IntegrityViolation(
                        f"cannot delete {table!r} row {pk!r}: still referenced by "
                        f"{edge['src_table']!r} row {edge['src_pk']!r} via "
                        f"foreign key {fk.get('name', fk['column'])!r}"
                    )

    queue = list(ops)
    idx = 0
    while idx < len(queue):
        op = queue[idx]
        idx += 1
        kind = op[0]
        if kind == "insert":
            process_insert(op[1], op[2])
        elif kind == "update":
            process_update(op[1], op[2], op[3])
        elif kind == "delete":
            process_delete(op[1], op[2], queue)
        else:  # pragma: no cover - internal bug
            raise SchemaError(f"unknown operation {kind!r}")

    # Materialise one immutable segment file per (table, partition, directory).
    file_writes: list[tuple[str, list[dict[str, Any]]]] = []
    for seg_index, ((table, pid, dir_rel), records) in enumerate(buckets.items()):
        rel = f"{dir_rel}/seg-tx{txid:010d}-{seg_index}.jsonl"
        pv = cat2["tables"][table].get("partitions", {}).setdefault(
            pid, {"id": pid, "state": "live", "shards": []}
        )
        target_shard = None
        for shard in pv.get("shards", []):
            if shard.get("role") == "hot" and shard.get("dir") == dir_rel:
                target_shard = shard
                break
        if target_shard is None:
            target_shard = {"role": "hot", "dir": dir_rel, "files": []}
            pv.setdefault("shards", []).append(target_shard)
        target_shard["files"].append(rel)
        file_writes.append((rel, records))

    return CommitPlan(cat2, refs2, file_writes)


# ---------------------------------------------------------------------------
# Database handle
# ---------------------------------------------------------------------------


class Database:
    """A handle to a local pfdb database root directory."""

    def __init__(self, root: str | Path, faults: dict[str, Callable[[int], None]] | None = None):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.locks = get_lock_manager(self.root)
        self.faults: dict[str, Callable[[int], None]] = faults or {}
        self.recovered_txids = self._recover()

    # ------------------------------------------------------------- lifecycle
    @classmethod
    def create(
        cls, root: str | Path, faults: dict[str, Callable[[int], None]] | None = None
    ) -> "Database":
        root = Path(root)
        ensure_dir(root)
        for sub in ("journal", "catalogs", "refs", "data", "archive"):
            ensure_dir(root / sub)
        if not (root / "catalog.json").exists():
            atomic_write_json(root / "catalog.json", initial_catalog())
            atomic_write_json(root / "refs.json", RefIndex.empty().to_dict())
            (root / "commit.log").touch()
            fsync_dir(root)
        return cls(root, faults=faults)

    @classmethod
    def open(
        cls, root: str | Path, faults: dict[str, Callable[[int], None]] | None = None
    ) -> "Database":
        return cls(root, faults=faults)

    def _fault(self, name: str, txid: int) -> None:
        fn = self.faults.get(name)
        if fn is not None:
            fn(txid)

    def _recover(self) -> list[int]:
        """Redo committed-but-not-installed transactions (crash recovery)."""
        with self.locks.exclusive():
            for sub in ("journal", "catalogs", "refs", "data", "archive"):
                ensure_dir(self.root / sub)
            cat_path = self.root / "catalog.json"
            cat = read_json(cat_path, default=initial_catalog())

            committed: list[int] = []
            log_path = self.root / "commit.log"
            if log_path.exists():
                for line in log_path.read_text(encoding="utf-8").splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        committed.append(int(json.loads(line)["txid"]))
                    except (ValueError, KeyError):
                        continue

            installed: list[int] = []
            for txid in sorted(set(committed)):
                jpath = self.root / "journal" / f"{txid:010d}.json"
                if not jpath.exists():
                    continue
                journal = read_json(jpath)
                if int(cat.get("version", 0)) >= txid:
                    continue
                cat2 = journal.get("catalog")
                refs2 = journal.get("refs") or {}
                if cat2 is None:
                    continue
                atomic_write_json(self.root / "catalogs" / f"catalog-{txid:010d}.json", cat2)
                atomic_write_json(cat_path, cat2)
                atomic_write_json(self.root / "refs.json", refs2)
                atomic_write_json(self.root / "refs" / f"refs-{txid:010d}.json", refs2)
                fsync_dir(self.root)
                cat = cat2
                installed.append(txid)
            return installed

    # ----------------------------------------------------------------- state
    def current_catalog(self) -> dict[str, Any]:
        return read_json(self.root / "catalog.json")

    def current_refs(self) -> RefIndex:
        return RefIndex.from_dict(read_json(self.root / "refs.json", default={}))

    def snapshot(self) -> Snapshot:
        """A read-only snapshot pinned to the current catalog version."""
        return Snapshot(self.root, self.current_catalog())

    # ---------------------------------------------------------------- commit
    def _commit(self, builder: Callable[[dict[str, Any], RefIndex, int], CommitPlan]) -> int:
        with self.locks.exclusive():
            cat = read_json(self.root / "catalog.json")
            refs = RefIndex.from_dict(read_json(self.root / "refs.json", default={}))
            txid = int(cat.get("version", 0)) + 1

            plan = builder(cat, refs, txid)
            cat2 = plan.catalog
            refs2 = plan.refs
            cat2["version"] = txid

            # 1. durable immutable segment files (inert until catalog points at them)
            for rel, records in plan.file_writes:
                write_jsonl_atomic(self.root / rel, records)

            # 2. journal with full after-images
            journal = {
                "txid": txid,
                "ts": now_iso(),
                "catalog": cat2,
                "refs": refs2.to_dict(),
                "files": [rel for rel, _ in plan.file_writes],
            }
            atomic_write_json(self.root / "journal" / f"{txid:010d}.json", journal)
            self._fault("after_journal", txid)

            # 3. commit marker = the atomic commit point
            with (self.root / "commit.log").open("a", encoding="utf-8") as f:
                f.write(
                    json.dumps({"txid": txid, "ts": now_iso()}, separators=(",", ":"))
                    + "\n"
                )
                f.flush()
                os.fsync(f.fileno())
            self._fault("after_commit_marker", txid)

            # 4. publish catalog + reference index atomically via rename
            atomic_write_json(
                self.root / "catalogs" / f"catalog-{txid:010d}.json", cat2
            )
            atomic_write_json(self.root / "catalog.json", cat2)
            atomic_write_json(
                self.root / "refs" / f"refs-{txid:010d}.json", refs2.to_dict()
            )
            atomic_write_json(self.root / "refs.json", refs2.to_dict())
            fsync_dir(self.root)
            self._fault("after_catalog_install", txid)
            return txid

    def _commit_ops(self, ops: list[tuple]) -> int:
        def builder(cat: dict[str, Any], refs: RefIndex, txid: int) -> CommitPlan:
            return plan_mutations(self.root, cat, refs, txid, ops)

        return self._commit(builder)

    # ------------------------------------------------------------------ DDL
    def create_table(
        self,
        name: str,
        columns: list[Any],
        primary_key: str = "id",
        partition_key: str | None = None,
        granularity: str | None = None,
        foreign_keys: list[dict[str, Any]] | None = None,
    ) -> int:
        col_specs: list[dict[str, Any]] = []
        for c in columns:
            if isinstance(c, str):
                col_specs.append({"name": c, "type": "any"})
            else:
                if "name" not in c:
                    raise SchemaError("column spec must include 'name'")
                col_specs.append({"type": "any", **c})
        col_names = {c["name"] for c in col_specs}
        if primary_key not in col_names:
            raise SchemaError(f"primary key {primary_key!r} must be a declared column")
        if partition_key is not None and partition_key not in col_names:
            raise SchemaError(f"partition key {partition_key!r} must be a declared column")
        if granularity is not None and granularity not in ("day", "month"):
            raise SchemaError("granularity must be 'day' or 'month'")
        if (partition_key is None) != (granularity is None):
            raise SchemaError("partition_key and granularity must be given together")

        def builder(cat: dict[str, Any], refs: RefIndex, txid: int) -> CommitPlan:
            if name in cat.get("tables", {}):
                raise SchemaError(f"table {name!r} already exists")
            cat2 = copy.deepcopy(cat)
            fk_specs: list[dict[str, Any]] = []
            for i, fk in enumerate(foreign_keys or []):
                fk = dict(fk)
                child_col = fk.get("column")
                ref_table = fk.get("ref_table")
                ref_col = fk.get("ref_column", "id")
                if child_col not in col_names:
                    raise SchemaError(f"FK column {child_col!r} not in table {name!r}")
                target = cat2.get("tables", {}).get(ref_table)
                if target is None:
                    raise SchemaError(f"FK target table {ref_table!r} does not exist")
                target_cols = {c["name"] for c in target.get("columns", [])}
                if ref_col not in target_cols:
                    raise SchemaError(
                        f"FK target column {ref_col!r} not in table {ref_table!r}"
                    )
                fk.setdefault("name", f"fk_{name}_{child_col}_{i}")
                fk.setdefault("on_delete", "restrict")
                if fk["on_delete"] not in ("restrict", "cascade"):
                    raise SchemaError("on_delete must be 'restrict' or 'cascade'")
                fk_specs.append(fk)

            cat2["tables"][name] = {
                "name": name,
                "kind": "partitioned" if partition_key else "regular",
                "columns": col_specs,
                "primary_key": primary_key,
                "partition_key": partition_key,
                "granularity": granularity,
                "partitions": {},
            }
            cat2.setdefault("foreign_keys", []).extend(fk_specs)
            return CommitPlan(cat2, refs.copy(), [])

        return self._commit(builder)

    # ------------------------------------------------------------ DML sugar
    def transaction(self) -> Txn:
        return Txn(self)

    def insert(self, table: str, row: dict[str, Any]) -> int:
        return self._commit_ops([("insert", table, dict(row))])

    def insert_many(self, table: str, rows: list[dict[str, Any]]) -> int:
        return self._commit_ops([("insert", table, dict(r)) for r in rows])

    def update(self, table: str, pk: Any, patch: dict[str, Any]) -> int:
        return self._commit_ops([("update", table, pk, dict(patch))])

    def delete(self, table: str, pk: Any) -> int:
        return self._commit_ops([("delete", table, pk)])
