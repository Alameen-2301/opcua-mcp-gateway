"""MCP wiring tests (spec §5, T17–T18): real in-memory MCP session.

The session is opened *inside* each test coroutine (not a fixture) because
anyio cancel scopes must be entered and exited in the same task, and
pytest-asyncio tears fixtures down in a separate task.
"""

from __future__ import annotations

import json

from mcp.shared.memory import create_connected_server_and_client_session

from opcua_mcp import server as server_module

EXPECTED_TOOLS = {
    "connect",
    "disconnect",
    "browse",
    "read_node",
    "read_value",
    "write_value",
    "call_method",
    "subscribe",
    "read_subscription_updates",
    "unsubscribe",
}


async def with_session(body):
    """Run ``body(session)`` inside a live in-memory MCP client session."""
    async with create_connected_server_and_client_session(server_module.mcp) as session:
        await session.initialize()
        return await body(session)


async def _call(session, name, arguments):
    result = await session.call_tool(name, arguments)
    return json.loads(result.content[0].text)


async def test_t17_all_tools_listed():
    async def body(session):
        listing = await session.list_tools()
        tools = getattr(listing, "tools", listing)
        names = {tool.name for tool in tools}
        assert names == EXPECTED_TOOLS
        browse = next(t for t in tools if t.name == "browse")
        props = browse.inputSchema.get("properties", {})
        assert "connection_id" in props
        assert "node_id" in props
        assert "direction" in props

    await with_session(body)


async def test_t18_end_to_end_connect_through_mcp(demo_server):
    async def body(session):
        payload = await _call(session, "connect", {"url": demo_server["endpoint"]})
        assert payload["ok"] is True, payload
        assert payload["connection_id"]
        assert any("mcp-gateway" in ns["uri"] for ns in payload["namespaces"])

        conn = payload["connection_id"]
        browse = await _call(
            session, "browse", {"connection_id": conn, "node_id": "i=85"}
        )
        assert browse["ok"] is True
        assert "Demo" in [c["display_name"] for c in browse["children"]]

        value = await _call(
            session,
            "read_value",
            {"connection_id": conn, "node_id": demo_server["temperature"]},
        )
        assert value["value"] == 21.5

        await _call(session, "disconnect", {"connection_id": conn})

    await with_session(body)


async def test_structured_error_over_mcp():
    async def body(session):
        payload = await _call(
            session, "browse", {"connection_id": "nope", "node_id": "i=85"}
        )
        assert payload["ok"] is False
        assert "Unknown connection_id" in payload["error"]

    await with_session(body)
