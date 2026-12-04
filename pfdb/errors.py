"""Exception types for pfdb."""


class PFDBError(Exception):
    """Base class for all pfdb errors."""


class SchemaError(PFDBError):
    """Table / column / partition schema is invalid."""


class IntegrityViolation(PFDBError):
    """Primary-key or foreign-key integrity violation."""


class NotFound(PFDBError):
    """Table, partition or row does not exist."""


class SnapshotError(PFDBError):
    """A snapshot cannot be served (e.g. its catalog image is gone)."""


class ArchiveError(PFDBError):
    """Archive task configuration or state is invalid."""


class SimulatedCrash(Exception):
    """Test-only fault used to simulate a process kill at a durable point.

    It is deliberately *not* a PFDBError so it can never be swallowed by
    ordinary ``except PFDBError`` handling inside the library.
    """
