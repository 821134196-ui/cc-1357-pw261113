"""The foreign-key reference index.

The index is keyed by referenced (parent) row and stores every edge from a
referencing (child) row::

    edges[ref_table][canonical(ref_pk)] = [
        {"src_table": ..., "src_pk": ..., "col": ..., "ref_pk": <raw value>}, ...
    ]

It is persisted as a full JSON image alongside each committed transaction
(and embedded in the transaction journal), so reference-index updates commit
atomically together with row data and the partition catalog.  The index is
location-independent: it records *which* rows are referenced, never where the
rows physically live (hot / retained / archive) - that is the catalog's job.
"""

from __future__ import annotations

import copy
from typing import Any, Iterable

from .codec import canon_key


class RefIndex:
    def __init__(self, edges: dict[str, dict[str, list[dict[str, Any]]]] | None = None):
        self.edges: dict[str, dict[str, list[dict[str, Any]]]] = edges or {}

    @classmethod
    def empty(cls) -> "RefIndex":
        return cls({})

    def to_dict(self) -> dict[str, dict[str, list[dict[str, Any]]]]:
        return self.edges

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "RefIndex":
        return cls(copy.deepcopy(data or {}))

    def copy(self) -> "RefIndex":
        return RefIndex.from_dict(self.edges)

    @staticmethod
    def _same_edge(e: dict[str, Any], src_table: str, src_pk: Any, col: str) -> bool:
        return (
            e.get("src_table") == src_table
            and e.get("col") == col
            and canon_key(e.get("src_pk")) == canon_key(src_pk)
        )

    def add_edge(
        self,
        ref_table: str,
        ref_pk: Any,
        src_table: str,
        src_pk: Any,
        col: str,
    ) -> bool:
        """Add an edge. Returns True if a new edge was inserted."""
        key = canon_key(ref_pk)
        bucket = self.edges.setdefault(ref_table, {}).setdefault(key, [])
        if any(self._same_edge(e, src_table, src_pk, col) for e in bucket):
            return False
        bucket.append(
            {
                "src_table": src_table,
                "src_pk": src_pk,
                "col": col,
                "ref_pk": ref_pk,
            }
        )
        return True

    def remove_edge(
        self,
        ref_table: str,
        ref_pk: Any,
        src_table: str,
        src_pk: Any,
        col: str,
    ) -> bool:
        """Remove the exact edge. Returns True if an edge was removed."""
        key = canon_key(ref_pk)
        bucket = self.edges.get(ref_table, {}).get(key)
        if not bucket:
            return False
        before = len(bucket)
        bucket[:] = [
            e for e in bucket if not self._same_edge(e, src_table, src_pk, col)
        ]
        if not bucket:
            del self.edges[ref_table][key]
            if not self.edges[ref_table]:
                del self.edges[ref_table]
        return len(bucket) != before

    def edges_for(self, ref_table: str, ref_pk: Any) -> list[dict[str, Any]]:
        return list(self.edges.get(ref_table, {}).get(canon_key(ref_pk), []))

    def referenced_pk_keys(
        self,
        ref_table: str,
        active_tables: Iterable[str] | None = None,
    ) -> set[str]:
        """Canonical PK keys of parent rows that have at least one edge.

        When ``active_tables`` is given, only edges originating in those
        (still-active) tables count - this is the archive retention predicate.
        """
        active = set(active_tables) if active_tables is not None else None
        out: set[str] = set()
        for key, bucket in self.edges.get(ref_table, {}).items():
            if active is None or any(e.get("src_table") in active for e in bucket):
                out.add(key)
        return out

    def edge_count(self) -> int:
        return sum(
            len(bucket)
            for table in self.edges.values()
            for bucket in table.values()
        )
