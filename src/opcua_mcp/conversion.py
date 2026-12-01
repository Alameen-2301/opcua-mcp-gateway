"""Convert OPC UA / asyncua values into JSON-safe Python structures.

OPC UA variants carry types JSON cannot express directly (datetimes, byte
strings, enums, node ids).  The gateway returns every value to the agent through
:meth:`to_jsonable` so tool results always serialize cleanly.
"""

from __future__ import annotations

import base64
import datetime as _dt
from enum import Enum
from typing import Any
from uuid import UUID


def _get(obj: Any, *names: str, default: Any = None) -> Any:
    """Read an attribute trying several naming conventions (camel/snake)."""
    for name in names:
        if obj is not None and hasattr(obj, name):
            return getattr(obj, name)
    return default


def to_jsonable(value: Any) -> Any:
    """Recursively convert a value to something ``json.dumps`` can handle."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, _dt.datetime):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Enum):
        return to_jsonable(value.value)
    if isinstance(value, dict):
        return {str(k): to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [to_jsonable(v) for v in value]
    # asyncuaQualifiedName, NodeId, ExpandedNodeId, StatusCode, DataValue, ...
    text = _get(value, "Text", "text")
    if isinstance(text, str):
        return text
    node_id = _get(value, "NodeId", "nodeid", "node_id")
    if node_id is not None and not isinstance(node_id, (bool, int, float, str)):
        return str(value)
    for name in ("Identifier", "identifier"):
        ident = _get(value, name)
        if isinstance(ident, (bool, int, float, str)):
            return ident
    return str(value)


def variant_type_name(variant_type: Any) -> str:
    """Return a readable name for a ua.VariantType."""
    return getattr(variant_type, "name", None) or str(variant_type)


def status_ok(status_code: Any) -> bool:
    """Best-effort 'is good' check across asyncua naming conventions."""
    if status_code is None:
        return True
    if isinstance(status_code, bool):
        return status_code
    checker = _get(status_code, "is_good")
    if callable(checker):
        try:
            return bool(checker())
        except Exception:  # pragma: no cover - defensive
            return True
    return True


def status_name(status_code: Any) -> str:
    """Human-readable status ('Good', 'Bad...', or numeric fallback)."""
    if status_code is None:
        return "Good"
    name = _get(status_code, "name")
    if name:
        return name
    checker = _get(status_code, "is_good")
    if callable(checker):
        try:
            return "Good" if checker() else "Bad"
        except Exception:  # pragma: no cover - defensive
            pass
    return str(status_code)
