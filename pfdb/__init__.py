"""pfdb - a local embedded database with time partitioning and foreign keys.

The package is intentionally implemented with the Python standard library only.
On-disk layout::

    <root>/
        LOCK                     # process + cross-process advisory lock
        catalog.json             # current partition directory / table catalog
        catalogs/catalog-<tx>.json   # immutable per-commit catalog images (snapshot pins)
        refs.json                # current foreign-key reference index
        refs/refs-<tx>.json      # per-commit reference index images
        commit.log               # append-only commit markers (commit point)
        journal/<tx>.json        # transaction journal (full after-images)
        data/<table>/...         # hot / retained partition segment files
        archive/<name>/<table>/  # archived partition bundle / shard files
"""

from .errors import (
    PFDBError,
    SchemaError,
    IntegrityViolation,
    NotFound,
    SnapshotError,
    ArchiveError,
    SimulatedCrash,
)
from .codec import canon_key, partition_id, now_iso, row_signature
from .refs import RefIndex
from .snapshot import Snapshot
from .engine import Database, Txn, CommitPlan
from .archive import ArchiveConfig, ArchiveHooks, ArchiveReport, archive, resume_archive
from . import scenarios
from .compare import build_and_compare, collect_metrics

__all__ = [
    "PFDBError",
    "SchemaError",
    "IntegrityViolation",
    "NotFound",
    "SnapshotError",
    "ArchiveError",
    "SimulatedCrash",
    "canon_key",
    "partition_id",
    "now_iso",
    "row_signature",
    "RefIndex",
    "Snapshot",
    "Database",
    "Txn",
    "CommitPlan",
    "ArchiveConfig",
    "ArchiveHooks",
    "ArchiveReport",
    "archive",
    "resume_archive",
    "scenarios",
    "build_and_compare",
    "collect_metrics",
]

__version__ = "1.0.0"
