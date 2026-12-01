# OPC UA MCP Gateway

**An MCP server that lets LLM agents read live industrial data.**

Industrial plants expose process data over OPC UA; LLM agents speak MCP. This
gateway connects the two: an agent can browse an OPC UA address space, read and
write values, call server methods, and subscribe to live data changes — the same
primitives a control engineer uses, expressed as MCP tools.

```
LLM agent (any MCP client)  ──MCP/stdio──▶  opcua-mcp-gateway  ──OPC UA──▶  plant server
```

## Tools

| Tool | What it does |
|---|---|
| `connect` / `disconnect` | Manage connections (multiple simultaneous servers) |
| `browse` | Walk the address space from any node, forward or inverse |
| `read_node` | Full snapshot: type, value, status, timestamps, writability |
| `read_value` | Current value with status + source timestamp |
| `write_value` | Typed write; data type inferred or explicit; read-only nodes rejected with clear errors |
| `call_method` | Call server-side methods; JSON arguments auto-coerced to the declared `InputArguments` types |
| `subscribe` | Data-change subscriptions with per-node bounded queues |
| `read_subscription_updates` | Drain buffered notifications (value, status, timestamps, `received_at`) |
| `unsubscribe` | Stop a subscription |

All results are JSON-safe (datetimes → ISO-8601, bytes → base64) and follow one
contract: `{"ok": true, ...}` or `{"ok": false, "error": "..."}` — never an
unstructured exception.

## Install

```bash
pip install -e .          # from this repository
# dev:  pip install -e ".[dev]"
```

## Run

```bash
opcua-mcp                # stdio MCP server
python -m opcua_mcp      # same thing
```

### Register with an MCP client

```json
{
  "mcpServers": {
    "opcua": {
      "command": "opcua-mcp"
    }
  }
}
```

Then ask your agent, e.g.: *"Connect to opc.tcp://plant.local:4840, browse the
Objects folder, and tell me the current temperature."*

### Try it without a plant

Any OPC UA demo server works, e.g. `opc.tcp://opcua.rocks:4840` or a local
[asyncua](https://github.com/FreeOpcUa/opcua-asyncio) server.

## Testing

The test suite runs against a real in-process OPC UA server (asyncua embedded
server) — no mocks of the protocol, no external simulator needed:

```bash
pytest -q
```

19 tests cover the full spec: connect/browse/read/write/methods/subscriptions,
error paths (bad URLs, read-only writes, wrong method arity, unknown ids), and
end-to-end MCP wiring through a real in-memory MCP session.

## Design notes

- **Gateway / MCP separation.** `gateway.py` owns all OPC UA state and is
  testable without MCP; `server.py` is a stateless adapter over it.
- **Typed method calls.** Servers reject variants that don't match the method's
  declared argument types (a Python `int` defaults to Int64 but most methods
  declare Int32) — the gateway reads each method's `InputArguments` and coerces
  on the agent's behalf.
- **Bounded buffers.** Subscription queues are per-node FIFOs bounded by
  `queue_size`, mirroring OPC UA's own queue policy.
- **Structured errors.** Every failure an agent can provoke returns a readable
  error string instead of a stack trace.

## Status

v1.0 — specification in [`SPEC.md`](SPEC.md), all acceptance tests green.

## Method note

This project was implemented by an AI coding agent against a written
specification: the specification, tool contracts and test criteria were defined
up front, and the implementation was validated against the acceptance suite
(19/19 passing).
