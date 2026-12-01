"""MCP server layer: exposes the OPC UA gateway as Model Context Protocol tools.

Run as a stdio MCP server::

    opcua-mcp            # console script (after pip install)
    python -m opcua_mcp  # module entry point

Register with any MCP client by pointing its stdio transport at this command.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from mcp.server.fastmcp import FastMCP

from . import __version__
from .gateway import GatewayError, OpcUaGateway

logger = logging.getLogger(__name__)

mcp = FastMCP("opcua-mcp-gateway", version=__version__)

#: Single gateway instance shared by all tools; holds connections and subscriptions.
_gateway = OpcUaGateway()


def _error(exc: GatewayError) -> dict[str, Any]:
    """Uniform structured failure for agents."""
    return {"ok": False, "error": str(exc)}


@mcp.tool()
async def connect(url: str) -> dict[str, Any]:
    """Connect to an OPC UA server endpoint (opc.tcp://...).

    Returns a connection_id used by all other tools, plus the server's
    namespace table.
    """
    try:
        return await _gateway.connect(url)
    except GatewayError as exc:
        return _error(exc)


@mcp.tool()
async def disconnect(connection_id: str) -> dict[str, Any]:
    """Close a connection and drop its subscriptions."""
    try:
        return await _gateway.disconnect(connection_id)
    except GatewayError as exc:
        return _error(exc)


@mcp.tool()
async def browse(
    connection_id: str,
    node_id: str = "i=85",
    direction: str = "forward",
    max_results: int = 100,
) -> dict[str, Any]:
    """Browse the address space from a node (default: the Objects folder).

    direction: 'forward' (children) or 'inverse' (parents). Returns each
    child's node_id, browse_name, display_name, node_class and type_definition.
    truncated=true means more results exist than max_results allowed.
    """
    try:
        return await _gateway.browse(connection_id, node_id, direction, max_results)
    except GatewayError as exc:
        return _error(exc)


@mcp.tool()
async def read_node(connection_id: str, node_id: str) -> dict[str, Any]:
    """Read one node's full attribute snapshot: identity, data type, current
    value, status, timestamps and writability."""
    try:
        return await _gateway.read_node(connection_id, node_id)
    except GatewayError as exc:
        return _error(exc)


@mcp.tool()
async def read_value(connection_id: str, node_id: str) -> dict[str, Any]:
    """Read a node's current value with status and source timestamp."""
    try:
        return await _gateway.read_value(connection_id, node_id)
    except GatewayError as exc:
        return _error(exc)


@mcp.tool()
async def write_value(
    connection_id: str,
    node_id: str,
    value: Any,
    data_type: str | None = None,
) -> dict[str, Any]:
    """Write a JSON value (bool / number / string) to a node.

    The data type is inferred from the node's DataType unless data_type
    explicitly names a VariantType ('Double', 'Int32', 'String', ...).
    Writing read-only nodes fails with a clear error.
    """
    try:
        return await _gateway.write_value(connection_id, node_id, value, data_type)
    except GatewayError as exc:
        return _error(exc)


@mcp.tool()
async def call_method(
    connection_id: str,
    object_id: str,
    method_id: str,
    arguments: list[Any],
) -> dict[str, Any]:
    """Call a server-side method: call_method(obj, method, [arg, ...])."""
    try:
        return await _gateway.call_method(connection_id, object_id, method_id, arguments)
    except GatewayError as exc:
        return _error(exc)


@mcp.tool()
async def subscribe(
    connection_id: str,
    node_ids: list[str],
    publishing_interval_ms: int = 500,
    sampling_interval_ms: int = 250,
    queue_size: int = 10,
) -> dict[str, Any]:
    """Subscribe to value changes of nodes. Notifications are buffered
    server-side; poll them with read_subscription_updates."""
    try:
        return await _gateway.subscribe(
            connection_id,
            node_ids,
            publishing_interval_ms,
            sampling_interval_ms,
            queue_size,
        )
    except GatewayError as exc:
        return _error(exc)


@mcp.tool()
def read_subscription_updates(subscription_id: str) -> dict[str, Any]:
    """Drain buffered data-change notifications since the last call.

    Returns updates grouped by node_id, each with value, status and
    timestamps; the buffer is cleared by the read.
    """
    try:
        return _gateway.read_subscription_updates(subscription_id)
    except GatewayError as exc:
        return _error(exc)


@mcp.tool()
async def unsubscribe(subscription_id: str) -> dict[str, Any]:
    """Remove a subscription and stop its notifications."""
    try:
        return await _gateway.unsubscribe(subscription_id)
    except GatewayError as exc:
        return _error(exc)


def _dict_result(payload: dict[str, Any]) -> str:
    return json.dumps(payload, default=str)


def main() -> None:
    """Console-script entry point: run the stdio MCP server."""
    logging.basicConfig(level=logging.INFO)
    mcp.run()


if __name__ == "__main__":  # pragma: no cover
    main()
