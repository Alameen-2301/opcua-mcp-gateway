"""Shared fixtures: a real in-process OPC UA server (asyncua embedded server).

No external simulator needed.  Node ids are explicit strings so tests and the
gateway speak the exact same language as an agent would.
"""

from __future__ import annotations

import socket

import pytest_asyncio
from asyncua import Server, ua
from asyncua.common.methods import uamethod


def _free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


@pytest_asyncio.fixture
async def demo_server():
    server = Server()
    await server.init()
    port = _free_port()
    endpoint = f"opc.tcp://127.0.0.1:{port}/mcp-gateway-test/"
    server.set_endpoint(endpoint)
    server.set_server_name("MCP Gateway Test Server")

    idx = await server.register_namespace("http://examples.org/mcp-gateway")

    objects = server.nodes.objects
    folder = await objects.add_folder(f"ns={idx};s=Demo", "Demo")

    temperature = await folder.add_variable(
        f"ns={idx};s=Temperature", "Temperature", 21.5, varianttype=ua.VariantType.Double
    )
    await temperature.set_writable()

    counter = await folder.add_variable(
        f"ns={idx};s=Counter", "Counter", 0, varianttype=ua.VariantType.Int32
    )
    await counter.set_writable()

    big_value = await folder.add_variable(
        f"ns={idx};s=BigValue", "BigValue", 0, varianttype=ua.VariantType.Int64
    )
    await big_value.set_writable()

    # Deliberately left read-only (no set_writable).
    await folder.add_variable(
        f"ns={idx};s=ReadOnly", "ReadOnly", "constant", varianttype=ua.VariantType.String
    )

    @uamethod
    def _add(parent, a, b):
        return a + b

    await folder.add_method(
        f"ns={idx};s=Add",
        "Add",
        _add,
        [ua.VariantType.Int32, ua.VariantType.Int32],
        [ua.VariantType.Int32],
    )

    await server.start()
    try:
        yield {
            "endpoint": endpoint,
            "namespace_index": idx,
            "objects": "i=85",
            "folder": f"ns={idx};s=Demo",
            "temperature": f"ns={idx};s=Temperature",
            "counter": f"ns={idx};s=Counter",
            "big_value": f"ns={idx};s=BigValue",
            "read_only": f"ns={idx};s=ReadOnly",
            "add_method": f"ns={idx};s=Add",
            "temperature_node": temperature,  # server-side handle for writes
        }
    finally:
        await server.stop()
