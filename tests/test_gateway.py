"""Gateway acceptance tests (spec §5, T1–T16) against a real embedded OPC UA server."""

from __future__ import annotations

import asyncio

import pytest
from asyncua import ua

from opcua_mcp.gateway import GatewayError, OpcUaGateway


@pytest.fixture
async def gateway(demo_server):
    gw = OpcUaGateway()
    try:
        yield gw, demo_server
    finally:
        await gw.close()


@pytest.fixture
async def connected(gateway):
    gw, demo_server = gateway
    result = await gw.connect(demo_server["endpoint"])
    assert result["ok"] is True, result
    return gw, demo_server, result["connection_id"]


# --------------------------------------------------------------- connections


async def test_t01_connect_returns_namespaces(connected):
    _, _, conn = connected
    assert conn
    # gateway fixture only checks ok; full assertions here
    gw, demo_server, _ = connected
    result = await gw.connect(demo_server["endpoint"])
    assert len(result["namespaces"]) >= 2
    assert any("mcp-gateway" in ns["uri"] for ns in result["namespaces"])


async def test_t02_connect_bad_url_fails_fast():
    gw = OpcUaGateway()
    with pytest.raises(GatewayError) as excinfo:
        await gw.connect("opc.tcp://127.0.0.1:1/nothing/")
    assert "opc.tcp://127.0.0.1:1" in str(excinfo.value)


# ------------------------------------------------------------------- browse


async def test_t03_browse_objects_finds_demo_folder(connected):
    gw, _, conn = connected
    result = await gw.browse(conn, "i=85")
    assert result["ok"] is True
    names = [c["display_name"] for c in result["children"]]
    assert "Demo" in names
    demo = next(c for c in result["children"] if c["display_name"] == "Demo")
    assert demo["node_class"] == "Object"  # OPC UA folders are Object nodes
    assert demo["node_id"].startswith("ns=")


async def test_t04_browse_inverse_returns_parent(connected):
    gw, demo_server, conn = connected
    result = await gw.browse(conn, demo_server["folder"], direction="inverse")
    assert result["ok"] is True
    names = [c["display_name"] for c in result["children"]]
    assert "Objects" in names


async def test_t05_browse_truncation_flag(connected):
    gw, demo_server, conn = connected
    result = await gw.browse(conn, demo_server["folder"], max_results=1)
    assert result["ok"] is True
    assert result["truncated"] is True
    assert len(result["children"]) == 1


# ---------------------------------------------------------------------- read


async def test_t06_read_node_full_snapshot(connected):
    gw, demo_server, conn = connected
    result = await gw.read_node(conn, demo_server["temperature"])
    assert result["ok"] is True
    assert result["display_name"] == "Temperature"
    assert result["node_class"] == "Variable"
    assert result["data_type"] == "Double"
    assert result["value"] == 21.5
    assert result["writable"] is True
    assert result["source_timestamp"]


async def test_t07_read_value(connected):
    gw, demo_server, conn = connected
    result = await gw.read_value(conn, demo_server["counter"])
    assert result["ok"] is True
    assert result["value"] == 0
    assert result["source_timestamp"]


async def test_t08_read_bad_node_is_clear_error(connected):
    gw, _, conn = connected
    with pytest.raises(GatewayError) as excinfo:
        await gw.read_value(conn, "ns=2;s=DoesNotExist")
    assert "DoesNotExist" in str(excinfo.value)


# --------------------------------------------------------------------- write


async def test_t09_write_value_round_trip(connected):
    gw, demo_server, conn = connected
    written = await gw.write_value(conn, demo_server["temperature"], 42.5)
    assert written["ok"] is True
    assert written["value_written"] == 42.5
    read_back = await gw.read_value(conn, demo_server["temperature"])
    assert read_back["value"] == 42.5


async def test_t10_write_read_only_node_fails(connected):
    gw, demo_server, conn = connected
    with pytest.raises(GatewayError) as excinfo:
        await gw.write_value(conn, demo_server["read_only"], "new value")
    assert "not writable" in str(excinfo.value)


async def test_t11_write_explicit_data_type(connected):
    gw, demo_server, conn = connected
    written = await gw.write_value(
        conn, demo_server["big_value"], 7, data_type="Int64"
    )
    assert written["ok"] is True
    read_back = await gw.read_value(conn, demo_server["big_value"])
    assert read_back["value"] == 7


# ------------------------------------------------------------------- methods


async def test_t12_call_method_add(connected):
    gw, demo_server, conn = connected
    result = await gw.call_method(
        conn, demo_server["folder"], demo_server["add_method"], [2, 3]
    )
    assert result["ok"] is True
    assert result["output_arguments"] == [5]


async def test_t13_call_method_wrong_arity_is_clear_error(connected):
    gw, demo_server, conn = connected
    with pytest.raises(GatewayError) as excinfo:
        await gw.call_method(conn, demo_server["folder"], demo_server["add_method"], [1])
    assert "expects 2 argument" in str(excinfo.value)


# ------------------------------------------------------------- subscriptions


async def test_t14_subscription_delivers_notification(connected):
    gw, demo_server, conn = connected
    sub = await gw.subscribe(
        conn, [demo_server["temperature"]], publishing_interval_ms=100
    )
    assert sub["ok"] is True
    assert sub["monitored"] == [demo_server["temperature"]]

    # Drain the initial value report that monitoring start always sends.
    await asyncio.sleep(0.3)
    gw.read_subscription_updates(sub["subscription_id"])

    # Server-side change (what a plant would do).
    await demo_server["temperature_node"].write_value(
        ua.Variant(30.25, ua.VariantType.Double)
    )
    await asyncio.sleep(0.6)

    updates = gw.read_subscription_updates(sub["subscription_id"])
    assert updates["ok"] is True
    assert updates["pending_count"] >= 1
    entries = updates["updates"][demo_server["temperature"]]
    assert entries[0]["value"] == 30.25
    assert entries[0]["received_at"]  # gateway-stamped, always present


async def test_t15_updates_drain_then_empty(connected):
    gw, demo_server, conn = connected
    sub = await gw.subscribe(
        conn, [demo_server["counter"]], publishing_interval_ms=100
    )
    # Initial values are reported when monitoring starts.
    first = gw.read_subscription_updates(sub["subscription_id"])
    second = gw.read_subscription_updates(sub["subscription_id"])
    assert second["ok"] is True
    total = sum(len(v) for v in second["updates"].values())
    assert total == 0
    assert first["pending_count"] >= 0


async def test_t16_unsubscribe_then_read_fails(connected):
    gw, demo_server, conn = connected
    sub = await gw.subscribe(
        conn, [demo_server["counter"]], publishing_interval_ms=100
    )
    result = await gw.unsubscribe(sub["subscription_id"])
    assert result["ok"] is True
    with pytest.raises(GatewayError):
        gw.read_subscription_updates(sub["subscription_id"])
