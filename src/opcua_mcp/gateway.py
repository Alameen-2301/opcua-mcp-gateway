"""OPC UA gateway core: connections, operations, buffered subscriptions.

This module owns all OPC UA state.  The MCP layer (``server.py``) is a thin,
stateless adapter over :class:`OpcUaGateway`, so the gateway can be tested
directly without any MCP machinery.
"""

from __future__ import annotations

import asyncio
import datetime as _dt
import logging
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from asyncua import Client, ua

from .conversion import (
    _get,
    status_name,
    status_ok,
    to_jsonable,
    variant_type_name,
)

logger = logging.getLogger(__name__)


def _node_id_string(node_id: Any) -> str | None:
    """Standard 'ns=2;s=Name' string form of a NodeId/ExpandedNodeId."""
    if node_id is None:
        return None
    if hasattr(node_id, "to_string"):
        try:
            return node_id.to_string()
        except Exception:  # pragma: no cover - defensive
            pass
    return str(node_id)

#: Hard upper bound so one call cannot dump the entire address space.
MAX_BROWSE_RESULTS = 500
MAX_METHOD_ARGUMENTS = 32
MAX_MONITORED_NODES = 256


class GatewayError(Exception):
    """Structured, agent-readable gateway failure."""


@dataclass
class _Notification:
    value: Any
    status: str
    source_timestamp: str | None
    server_timestamp: str | None
    received_at: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "value": self.value,
            "status": self.status,
            "source_timestamp": self.source_timestamp,
            "server_timestamp": self.server_timestamp,
            "received_at": self.received_at,
        }


@dataclass
class _Subscription:
    id: str
    connection_id: str
    subscription: Any
    buffer: dict[str, list[_Notification]] = field(default_factory=dict)

    def record(self, node_id: str, notification: _Notification, queue_size: int) -> None:
        entries = self.buffer.setdefault(node_id, [])
        entries.append(notification)
        # Bounded per-node FIFO, mirroring the OPC UA queue policy.
        if len(entries) > max(1, queue_size):
            del entries[: len(entries) - max(1, queue_size)]


class _ChangeHandler:
    """asyncua subscription callback -> per-node buffered notifications."""

    def __init__(self, sub: _Subscription, queue_size: int) -> None:
        self._sub = sub
        self._queue_size = queue_size
        self._lock = asyncio.Lock()

    def datachange_notification(self, node: Any, val: Any, raw: Any) -> None:
        entry = _Notification(
            value=to_jsonable(val),
            status=status_name(_get(raw, "StatusCode", "status_code")),
            source_timestamp=_isoformat(_get(raw, "SourceTimestamp", "source_timestamp")),
            server_timestamp=_isoformat(_get(raw, "ServerTimestamp", "server_timestamp")),
            received_at=_dt.datetime.now(_dt.timezone.utc).isoformat(),
        )
        node_id = self._node_id_string(node)
        # Callbacks arrive on the event loop; schedule the append safely.
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # pragma: no cover - asyncua is asyncio-only
            self._append(node_id, entry)
            return
        loop.call_soon(self._append, node_id, entry)

    @staticmethod
    def _node_id_string(node: Any) -> str:
        node_id = _get(node, "nodeid", "NodeId")
        if node_id is not None and hasattr(node_id, "to_string"):
            try:
                return node_id.to_string()
            except Exception:  # pragma: no cover - defensive
                pass
        return str(node_id if node_id is not None else node)

    def _append(self, node_id: str, entry: _Notification) -> None:
        self._sub.record(node_id, entry, self._queue_size)


def _isoformat(ts: Any) -> str | None:
    if ts is None:
        return None
    if hasattr(ts, "isoformat"):
        return ts.isoformat()
    return str(ts)


class OpcUaGateway:
    """Manages multiple OPC UA client connections and subscriptions."""

    def __init__(self, connect_timeout_s: float = 5.0) -> None:
        self._connect_timeout_s = connect_timeout_s
        self._connections: dict[str, Client] = {}
        self._subscriptions: dict[str, _Subscription] = {}
        self._variant_type_cache: dict[str, Any] = {}

    # ---------------------------------------------------------------- helpers

    def _client(self, connection_id: str) -> Client:
        client = self._connections.get(connection_id)
        if client is None:
            known = ", ".join(sorted(self._connections)) or "none"
            raise GatewayError(
                f"Unknown connection_id '{connection_id}'. Active connections: {known}. "
                "Call connect() first."
            )
        return client

    def _subscription(self, subscription_id: str) -> _Subscription:
        sub = self._subscriptions.get(subscription_id)
        if sub is None:
            raise GatewayError(
                f"Unknown subscription_id '{subscription_id}'. It may have been "
                "unsubscribed already."
            )
        return sub

    @staticmethod
    def _node(client: Client, node_id: str):
        try:
            return client.get_node(node_id)
        except Exception as exc:
            raise GatewayError(f"Invalid node id '{node_id}': {exc}") from exc

    # ------------------------------------------------------------ connection

    async def connect(self, url: str) -> dict[str, Any]:
        if not isinstance(url, str) or not url.strip():
            raise GatewayError("url must be a non-empty opc.tcp:// endpoint string")
        client = Client(url, timeout=self._connect_timeout_s)
        try:
            await asyncio.wait_for(client.connect(), timeout=self._connect_timeout_s)
        except asyncio.TimeoutError as exc:
            raise GatewayError(
                f"Connection to '{url}' timed out after {self._connect_timeout_s:.0f}s"
            ) from exc
        except Exception as exc:
            raise GatewayError(f"Could not connect to '{url}': {exc}") from exc

        connection_id = uuid4().hex
        self._connections[connection_id] = client
        try:
            uris = await client.get_namespace_array()
            namespaces = [{"index": i, "uri": uri} for i, uri in enumerate(uris)]
        except Exception:  # pragma: no cover - namespace table is optional
            namespaces = []
        return {
            "ok": True,
            "connection_id": connection_id,
            "endpoint": url,
            "namespaces": namespaces,
        }

    async def disconnect(self, connection_id: str) -> dict[str, Any]:
        client = self._client(connection_id)
        for sub_id in [
            s for s, sub in self._subscriptions.items() if sub.connection_id == connection_id
        ]:
            await self._drop_subscription(sub_id)
        try:
            await client.disconnect()
        except Exception as exc:  # pragma: no cover - already-closed servers
            logger.debug("disconnect cleanup error: %s", exc)
        finally:
            self._connections.pop(connection_id, None)
        return {"ok": True}

    async def close(self) -> None:
        for connection_id in list(self._connections):
            try:
                await self.disconnect(connection_id)
            except GatewayError:  # pragma: no cover - defensive
                pass

    # ----------------------------------------------------------------- browse

    async def browse(
        self,
        connection_id: str,
        node_id: str = "i=85",
        direction: str = "forward",
        max_results: int = 100,
    ) -> dict[str, Any]:
        client = self._client(connection_id)
        if direction not in ("forward", "inverse"):
            raise GatewayError("direction must be 'forward' or 'inverse'")
        max_results = max(1, min(int(max_results), MAX_BROWSE_RESULTS))
        node = self._node(client, node_id)

        browse_direction = (
            ua.BrowseDirection.Forward
            if direction == "forward"
            else ua.BrowseDirection.Inverse
        )
        try:
            refs = await node.get_references(
                ua.ObjectIds.HierarchicalReferences,
                direction=browse_direction,
                includesubtypes=True,
            )
        except Exception as exc:
            raise GatewayError(f"Cannot browse from '{node_id}': {exc}") from exc

        items: list[dict[str, Any]] = []
        for rd in refs:
            try:
                target_id = _get(rd, "NodeId", "node_id")
                browse_name = _get(rd, "BrowseName", "browse_name")
                display = _get(rd, "DisplayName", "display_name")
                node_class = _get(rd, "NodeClass", "node_class")
                type_def = _get(rd, "TypeDefinition", "type_definition")
                item = {
                    "node_id": _node_id_string(target_id),
                    "browse_name": f"{browse_name.NamespaceIndex}:{browse_name.Name}"
                    if browse_name is not None
                    else None,
                    "display_name": display.Text if display is not None else None,
                    "node_class": getattr(node_class, "name", str(node_class))
                    if node_class is not None
                    else None,
                    "type_definition": _node_id_string(type_def),
                }
            except Exception as exc:
                item = {"node_id": str(rd), "error": str(exc)}
            items.append(item)
        truncated = len(items) > max_results
        return {
            "ok": True,
            "node_id": node_id,
            "direction": direction,
            "truncated": truncated,
            "children": items[:max_results],
        }

    # ------------------------------------------------------------------- read

    async def read_node(self, connection_id: str, node_id: str) -> dict[str, Any]:
        client = self._client(connection_id)
        node = self._node(client, node_id)
        try:
            dv = await node.read_attribute(ua.AttributeIds.Value)
        except Exception as exc:
            raise GatewayError(f"Cannot read node '{node_id}': {exc}") from exc

        try:
            browse_name = await node.read_browse_name()
            display = await node.read_display_name()
            node_class = await node.read_node_class()
        except Exception as exc:
            raise GatewayError(f"Cannot read attributes of '{node_id}': {exc}") from exc

        data_type = await self._read_data_type_name(client, node)
        writable = await self._is_writable(node)
        variant = _get(dv, "Value", "value")
        return {
            "ok": True,
            "node_id": node_id,
            "browse_name": f"{browse_name.NamespaceIndex}:{browse_name.Name}"
            if browse_name is not None
            else None,
            "display_name": display.Text if display is not None else None,
            "node_class": getattr(node_class, "name", str(node_class)),
            "data_type": data_type,
            "value": to_jsonable(
                _get(variant, "Value", "value") if variant is not None else None
            ),
            "status": status_name(_get(dv, "StatusCode", "status_code")),
            "source_timestamp": _isoformat(_get(dv, "SourceTimestamp", "source_timestamp")),
            "server_timestamp": _isoformat(_get(dv, "ServerTimestamp", "server_timestamp")),
            "writable": writable,
        }

    async def read_value(self, connection_id: str, node_id: str) -> dict[str, Any]:
        client = self._client(connection_id)
        node = self._node(client, node_id)
        try:
            dv = await node.read_attribute(ua.AttributeIds.Value)
        except Exception as exc:
            raise GatewayError(f"Cannot read node '{node_id}': {exc}") from exc
        variant = _get(dv, "Value", "value")
        return {
            "ok": True,
            "node_id": node_id,
            "value": to_jsonable(
                _get(variant, "Value", "value") if variant is not None else None
            ),
            "status": status_name(_get(dv, "StatusCode", "status_code")),
            "source_timestamp": _isoformat(_get(dv, "SourceTimestamp", "source_timestamp")),
        }

    # ------------------------------------------------------------------ write

    async def write_value(
        self,
        connection_id: str,
        node_id: str,
        value: Any,
        data_type: str | None = None,
    ) -> dict[str, Any]:
        client = self._client(connection_id)
        node = self._node(client, node_id)

        if not await self._is_writable(node):
            raise GatewayError(
                f"Node '{node_id}' is not writable (AccessLevel does not allow "
                "CurrentWrite)."
            )

        variant_type = None
        if data_type is not None:
            variant_type = self._resolve_variant_type(data_type, node)
        if variant_type is None:
            variant_type = await self._infer_variant_type(client, node)

        try:
            variant = ua.Variant(value, variant_type) if variant_type is not None else ua.Variant(value)
            await node.write_value(variant)
        except Exception as exc:
            raise GatewayError(f"Write to '{node_id}' failed: {exc}") from exc
        return {"ok": True, "node_id": node_id, "value_written": to_jsonable(value)}

    # ---------------------------------------------------------------- methods

    async def call_method(
        self, connection_id: str, object_id: str, method_id: str, arguments: list[Any]
    ) -> dict[str, Any]:
        client = self._client(connection_id)
        if not isinstance(arguments, list):
            raise GatewayError("arguments must be a JSON array of values")
        if len(arguments) > MAX_METHOD_ARGUMENTS:
            raise GatewayError(f"At most {MAX_METHOD_ARGUMENTS} arguments are supported")
        obj = self._node(client, object_id)
        method = self._node(client, method_id)
        variant_args = await self._coerce_method_arguments(client, method, arguments)
        try:
            result = await obj.call_method(method, *variant_args)
        except Exception as exc:
            raise GatewayError(
                f"Method call '{method_id}' on '{object_id}' failed: {exc}"
            ) from exc
        if isinstance(result, tuple):
            outputs = [to_jsonable(r) for r in result]
        else:
            outputs = [to_jsonable(result)]
        return {"ok": True, "output_arguments": outputs}

    async def _coerce_method_arguments(
        self, client: Client, method: Any, arguments: list[Any]
    ) -> list[Any]:
        """Coerce JSON values to the method's declared InputArguments types.

        Servers reject variants whose type does not match the declaration
        (e.g. a Python int defaults to Int64 but the method wants Int32),
        so the gateway reads the declaration and converts on the agent's behalf.
        """
        declared = await self._read_method_input_types(client, method)
        if declared is None:
            return arguments  # no declaration found; pass through untouched
        if len(declared) != len(arguments):
            raise GatewayError(
                f"Method expects {len(declared)} argument(s) "
                f"({', '.join(str(d) for d in declared)}), got {len(arguments)}"
            )
        coerced: list[Any] = []
        for expected, value in zip(declared, arguments):
            if expected is None:
                coerced.append(value)
                continue
            try:
                coerced.append(ua.Variant(value, expected))
            except Exception as exc:
                raise GatewayError(
                    f"Argument value {value!r} does not match the declared type "
                    f"{getattr(expected, 'name', expected)}: {exc}"
                ) from exc
        return coerced

    async def _read_method_input_types(
        self, client: Client, method: Any
    ) -> list[Any] | None:
        try:
            input_args_node = await method.get_child("InputArguments")
            args_val = await input_args_node.read_value()
        except Exception:
            return None
        if not args_val:
            return []
        types: list[Any] = []
        for arg in args_val:
            types.append(await self._variant_type_for_data_type(client, arg.DataType))
        return types

    async def _variant_type_for_data_type(self, client: Client, data_type_node_id: Any):
        """Map a data type NodeId (e.g. i=6 Int32) to a ua.VariantType."""
        node_id_str = str(data_type_node_id)
        cached = self._variant_type_cache.get(node_id_str)
        if cached is not None:
            return cached
        try:
            dtype_node = client.get_node(data_type_node_id)
            browse = await dtype_node.read_browse_name()
            name = browse.Name if browse is not None else None
        except Exception:
            name = None
        result = None
        if name:
            for vt in ua.VariantType:
                if vt.name == name:
                    result = vt
                    break
        self._variant_type_cache[node_id_str] = result
        return result

    # ---------------------------------------------------------- subscriptions

    async def subscribe(
        self,
        connection_id: str,
        node_ids: list[str],
        publishing_interval_ms: int = 500,
        sampling_interval_ms: int = 250,
        queue_size: int = 10,
    ) -> dict[str, Any]:
        client = self._client(connection_id)
        if not isinstance(node_ids, list) or not node_ids:
            raise GatewayError("node_ids must be a non-empty JSON array of node ids")
        if len(node_ids) > MAX_MONITORED_NODES:
            raise GatewayError(f"At most {MAX_MONITORED_NODES} nodes can be monitored")
        publishing_interval_ms = max(50, int(publishing_interval_ms))
        sampling_interval_ms = max(0, int(sampling_interval_ms))
        queue_size = max(1, int(queue_size))

        subscription_id = uuid4().hex
        record = _Subscription(id=subscription_id, connection_id=connection_id, subscription=None)
        handler = _ChangeHandler(record, queue_size)
        try:
            sub = await client.create_subscription(publishing_interval_ms, handler)
            nodes = [self._node(client, nid) for nid in node_ids]
            await sub.subscribe_data_change(
                nodes, queuesize=queue_size, sampling_interval=sampling_interval_ms
            )
        except Exception as exc:
            raise GatewayError(f"Subscription creation failed: {exc}") from exc
        record.subscription = sub
        self._subscriptions[subscription_id] = record
        return {"ok": True, "subscription_id": subscription_id, "monitored": node_ids}

    def read_subscription_updates(self, subscription_id: str) -> dict[str, Any]:
        sub = self._subscription(subscription_id)
        updates = {
            node_id: [entry.as_dict() for entry in entries]
            for node_id, entries in sub.buffer.items()
        }
        pending = sum(len(v) for v in sub.buffer.values())
        sub.buffer.clear()
        return {"ok": True, "subscription_id": subscription_id, "updates": updates, "pending_count": pending}

    async def unsubscribe(self, subscription_id: str) -> dict[str, Any]:
        self._subscription(subscription_id)
        await self._drop_subscription(subscription_id)
        return {"ok": True}

    async def _drop_subscription(self, subscription_id: str) -> None:
        sub = self._subscriptions.pop(subscription_id, None)
        if sub is None or sub.subscription is None:
            return
        try:
            await sub.subscription.delete()
        except Exception as exc:  # pragma: no cover - server already gone
            logger.debug("subscription delete cleanup error: %s", exc)

    # ------------------------------------------------------- internal helpers

    async def _is_writable(self, node) -> bool:
        try:
            levels = await node.get_access_level()
        except Exception:
            return True  # assume writable; the write itself will fail clearly
        if isinstance(levels, bool):
            return levels
        try:
            return ua.AccessLevel.CurrentWrite in levels
        except TypeError:  # pragma: no cover - defensive
            return True

    async def _read_data_type_name(self, client: Client, node) -> str | None:
        try:
            dtype_node_id = await node.read_data_type()
            if dtype_node_id is None:
                return None
            dtype_node = client.get_node(dtype_node_id)
            name = await dtype_node.read_display_name()
            return name.Text if name is not None else _node_id_string(dtype_node_id)
        except Exception:
            return None

    async def _infer_variant_type(self, client: Client, node):
        try:
            vt = await node.read_data_type_as_variant_type()
            if vt is not None:
                return vt
        except AttributeError:
            pass
        except Exception:
            return None
        try:
            dtype_node_id = await node.read_data_type()
            if dtype_node_id is None:
                return None
            dtype_node = client.get_node(dtype_node_id)
            browse = await dtype_node.read_browse_name()
            return self._resolve_variant_type(browse.Name, node)
        except GatewayError:
            raise
        except Exception:
            return None

    def _resolve_variant_type(self, data_type: str, node):
        name = str(data_type).strip()
        by_name = {
            v.name.lower(): v for v in ua.VariantType
        }
        if name.lower() in by_name:
            return by_name[name.lower()]
        if name.lower() in ("int", "integer"):
            return ua.VariantType.Int64
        if name.lower() in ("float", "double", "number"):
            return ua.VariantType.Double
        if name.lower() == "string":
            return ua.VariantType.String
        if name.lower() in ("bool", "boolean"):
            return ua.VariantType.Boolean
        raise GatewayError(
            f"Unknown data_type '{data_type}'. Use a ua.VariantType name "
            "(e.g. 'Double', 'Int32', 'String', 'Boolean')."
        )
