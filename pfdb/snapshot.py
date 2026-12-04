"""Snapshot reads over an immutable catalog image.

A :class:`Snapshot` is bound to one catalog version.  Catalog images and
segment files are immutable once published (commits only add new files and
atomically swap ``catalog.json``), so a snapshot taken before an archive keeps
seeing the original hot partitions even after the archive has rewritten rows
into retained/archive shards and after the process restarts.

Reads merge all segment records referenced by the catalog's partition views
using last-write-wins per primary key (records carry the committing txid and
file order preserves operation order within one transaction).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .codec import canon_key
from .errors import NotFound
from .store import read_jsonl


class Snapshot:
    def __init__(self, root: str | Path, catalog: dict[str, Any]):
        self.root = Path(root)
        self.catalog = catalog
        self.version = int(catalog.get("version", 0))

    # ------------------------------------------------------------------ schema
    def table_def(self, table: str) -> dict[str, Any]:
        t = self.catalog.get("tables", {}).get(table)
        if t is None:
            raise NotFound(f"unknown table {table!r}")
        return t

    def has_table(self, table: str) -> bool:
        return table in self.catalog.get("tables", {})

    def _partition_ids(self, table: str, partition: str | None) -> list[str]:
        parts = self.table_def(table).get("partitions", {})
        if partition is not None:
            if partition not in parts:
                raise NotFound(f"partition {partition!r} of table {table!r} not found")
            return [partition]
        return list(parts.keys())

    # ----------------------------------------------------------------- records
    def _iter_records(self, table: str, partition: str | None = None):
        """Yield ``(pid, shard, rel_path, record)`` for every live segment."""
        t = self.table_def(table)
        for pid in self._partition_ids(table, partition):
            pv = t["partitions"][pid]
            for shard in pv.get("shards", []):
                for rel in shard.get("files", []):
                    for rec in read_jsonl(self.root / rel):
                        yield pid, shard, rel, rec

    def reduce(
        self, table: str, partition: str | None = None
    ) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        """Return ``(rows_by_pk_key, location_by_pk_key)``.

        ``rows_by_pk_key`` holds the winning full row for every live key;
        tombstones remove keys.  ``location_by_pk_key`` records which shard
        currently supplies the winning record (used by archive invariants and
        fragmentation diagnostics).
        """
        winners: dict[str, tuple[int, dict[str, Any], tuple[str, str, str]]] = {}
        for pid, shard, rel, rec in self._iter_records(table, partition):
            pk_key = canon_key(rec.get("pk"))
            tx = int(rec.get("tx", 0))
            current = winners.get(pk_key)
            if current is None or tx >= current[0]:
                winners[pk_key] = (
                    tx,
                    rec,
                    {"pid": pid, "role": shard.get("role", "hot"), "file": rel},
                )
        rows: dict[str, dict[str, Any]] = {}
        locations: dict[str, dict[str, Any]] = {}
        for pk_key, (_tx, rec, loc) in winners.items():
            locations[pk_key] = loc
            if rec.get("op") == "put":
                rows[pk_key] = rec.get("row") or {}
        return rows, locations

    # -------------------------------------------------------------------- reads
    def scan(self, table: str, partition: str | None = None) -> list[dict[str, Any]]:
        """All live rows of a table (or one partition), in arbitrary order."""
        rows, _ = self.reduce(table, partition)
        return list(rows.values())

    def scan_partition(self, table: str, partition: str) -> list[dict[str, Any]]:
        return self.scan(table, partition=partition)

    def get(self, table: str, pk: Any) -> dict[str, Any] | None:
        rows, _ = self.reduce(table)
        return rows.get(canon_key(pk))

    def get_by_column(self, table: str, column: str, value: Any) -> dict[str, Any] | None:
        """Point lookup by any column (used for non-PK foreign keys)."""
        for row in self.scan(table):
            if canon_key(row.get(column)) == canon_key(value):
                return row
        return None

    def locate_map(
        self, table: str, partition: str | None = None
    ) -> dict[str, dict[str, Any]]:
        _rows, locations = self.reduce(table, partition)
        return locations

    def count(self, table: str, partition: str | None = None) -> int:
        return len(self.scan(table, partition=partition))

    def join(
        self,
        child_table: str,
        fk_column: str,
        parent_table: str,
        parent_column: str = "id",
    ) -> list[dict[str, Any]]:
        """Inner join child rows to parent rows through transparent routing.

        The parent is read through this snapshot's catalog view, so rows that
        were moved to the archive or retained shards are joined exactly like
        hot rows.
        """
        parent_rows = self.scan(parent_table)
        parent_by_key = {canon_key(r.get(parent_column)): r for r in parent_rows}
        result: list[dict[str, Any]] = []
        for child in self.scan(child_table):
            key = canon_key(child.get(fk_column))
            parent = parent_by_key.get(key)
            if parent is not None:
                item = dict(child)
                item["_parent"] = parent
                result.append(item)
        return result
