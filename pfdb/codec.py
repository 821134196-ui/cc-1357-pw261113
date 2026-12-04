"""Value encoding, partition-key derivation and deterministic signatures."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from typing import Any, Iterable

from .errors import SchemaError

_ISO_PREFIX = re.compile(r"^(\d{4})-(\d{2})(?:-(\d{2}))?")


def now_iso() -> str:
    """UTC timestamp used for durable metadata."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def canon_key(value: Any) -> str:
    """Deterministic string key for a JSON-style scalar / value.

    Used as the internal map key for primary keys and foreign-key values so
    that ``1`` and ``1.0`` are treated consistently where JSON semantics
    allow, while ordering of dict keys cannot matter.
    """
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=_json_default,
    )


def _json_default(obj: Any) -> Any:  # pragma: no cover - defensive
    if isinstance(obj, (datetime,)):
        return obj.isoformat()
    raise TypeError(f"value of type {type(obj).__name__} is not JSON serializable")


def partition_id(value: Any, granularity: str) -> str:
    """Derive the partition id (``YYYY-MM`` or ``YYYY-MM-DD``) for a key.

    Accepts ISO-ish strings (``2026-01-15T10:00:00``, ``2026-01-15`` or
    ``2026-01``) and numeric epoch seconds (interpreted as UTC).
    """
    if granularity not in ("month", "day"):
        raise SchemaError(f"unsupported partition granularity: {granularity!r}")

    if isinstance(value, bool):
        raise SchemaError(f"cannot partition by boolean value {value!r}")
    if isinstance(value, (int, float)):
        dt = datetime.fromtimestamp(float(value), tz=timezone.utc)
        return dt.strftime("%Y-%m" if granularity == "month" else "%Y-%m-%d")

    if isinstance(value, str):
        m = _ISO_PREFIX.match(value.strip())
        if not m:
            raise SchemaError(
                f"partition key {value!r} is not an ISO date / timestamp or epoch number"
            )
        year, month, day = m.group(1), m.group(2), m.group(3)
        if not (1 <= int(month) <= 12):
            raise SchemaError(f"invalid month in partition key {value!r}")
        if granularity == "month":
            return f"{year}-{month}"
        if day is None:
            day = "01"
        if not (1 <= int(day) <= 31):
            raise SchemaError(f"invalid day in partition key {value!r}")
        return f"{year}-{month}-{day}"

    raise SchemaError(f"cannot derive partition id from value of type {type(value).__name__}")


def row_signature(rows: Iterable[dict[str, Any]]) -> str:
    """Stable SHA-256 signature of a logical row set (order independent)."""
    payload = "\n".join(sorted(canon_key(r) for r in rows))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def check_column_value(name: str, value: Any, type_name: str) -> None:
    """Lightweight declared-type validation. ``any`` / ``ts`` accept anything."""
    if value is None or type_name in ("any", "ts"):
        return
    if type_name == "int":
        if not isinstance(value, int) or isinstance(value, bool):
            raise SchemaError(f"column {name!r} expects int, got {type(value).__name__}")
    elif type_name == "float":
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise SchemaError(f"column {name!r} expects float, got {type(value).__name__}")
    elif type_name in ("text", "str", "string"):
        if not isinstance(value, str):
            raise SchemaError(f"column {name!r} expects text, got {type(value).__name__}")
    elif type_name == "bool":
        if not isinstance(value, bool):
            raise SchemaError(f"column {name!r} expects bool, got {type(value).__name__}")
    # unknown type names are accepted as "any" forward-compatibility
