# SPEC — OPC UA MCP Gateway

**Project code:** `opcua-mcp-gateway`
**Author:** Al Ameen Abdul Aleem (specification, tool contracts, test criteria)
**Implementation:** AI coding agent (directed, per standing method)
**Status:** v1.0

## 1. Purpose

Industrial plants expose their live data over **OPC UA**. LLM agents cannot read it.
This gateway is a **Model Context Protocol (MCP) server** that gives an agent safe,
typed access to an OPC UA server: browse the address space, read and write values,
call methods, and subscribe to live data changes — the same primitives a control
engineer uses, expressed as MCP tools.

**Target users:** LLM agents performing industrial data inspection, digital-twin
integration, and monitoring tasks.

## 2. Scope

- In: client operations — connect/disconnect, browse, read, write, method calls,
  subscriptions with buffered data-change notifications.
- Out: security certificate management (anonymous + user/pass only), alarms &
  conditions, historical access (HDA), server-side modeling (adding nodes).

## 3. Tool contracts

All tools return JSON objects. Every tool returns `"ok": true` on success or
`"ok": false, "error": "<human-readable message>"` on failure — never an
unstructured exception.

### 3.1 `connect(url)`
Connect to an OPC UA endpoint (`opc.tcp://...`).
**Returns:** `{ok, connection_id, namespaces: [{index, uri}], endpoint}`

### 3.2 `disconnect(connection_id)`
**Returns:** `{ok}`

### 3.3 `browse(connection_id, node_id="i=85", direction="forward", max_results=100)`
Browse references from a node (default: Objects folder). `direction`: `forward` | `inverse`.
**Returns:** `{ok, node_id, children: [{node_id, browse_name, display_name, node_class, type_definition}]}`

### 3.4 `read_node(connection_id, node_id)`
Full attribute snapshot of one node: identity, data type, current value, status,
timestamps, writability.
**Returns:** `{ok, node_id, browse_name, display_name, node_class, data_type, value, status, source_timestamp, server_timestamp, writable}`

### 3.5 `read_value(connection_id, node_id)`
**Returns:** `{ok, node_id, value, status, source_timestamp}`

### 3.6 `write_value(connection_id, node_id, value, data_type=null)`
Writes a JSON value (bool / number / string). Data type is inferred from the
node's `DataType` attribute unless `data_type` names a `VariantType` explicitly.
Writing to a read-only node must fail with a clear error.
**Returns:** `{ok, node_id, value_written}`

### 3.7 `call_method(connection_id, object_id, method_id, arguments[])`
**Returns:** `{ok, output_arguments: [...]}`

### 3.8 `subscribe(connection_id, node_ids[], publishing_interval_ms=500, sampling_interval_ms=250, queue_size=10)`
Creates a subscription with monitored items. Notifications are buffered
server-side (per-node FIFO, bounded by `queue_size`).
**Returns:** `{ok, subscription_id, monitored: [node_id...]}`

### 3.9 `read_subscription_updates(subscription_id)`
Drains the buffer: returns all buffered data-change notifications since the last
call, then clears them. Each entry carries the value, status, the server's
timestamps when available, and `received_at` (gateway receive time, always present).
**Returns:** `{ok, subscription_id, updates: {node_id: [{value, status, source_timestamp, server_timestamp, received_at}]}, pending_count}`

### 3.10 `unsubscribe(subscription_id)`
**Returns:** `{ok}`

## 4. Non-functional requirements

1. **Value conversion** — OPC UA variants are converted to JSON-safe values:
   datetimes → ISO-8601 strings, bytes → base64 strings, enums → names.
2. **No silent truncation** — `browse` returns `truncated: true` when results
   exceed `max_results`.
3. **Fast failure** — connection attempts time out in ≤ 5 s with a clear error.
4. **Transport** — stdio MCP server (`opcua-mcp` console script), suitable for
   registration in any MCP client (Claude Desktop, OpenCode, custom agents).
5. **Concurrency** — multiple simultaneous connections supported; each gets a
   `connection_id`.

## 5. Test criteria (acceptance)

A pytest suite runs against a real in-process OPC UA server (asyncua embedded
server, no external simulator needed). The gateway passes v1.0 when **all** of
the following hold:

| # | Test | Pass condition |
|---|---|---|
| T1 | connect | returns connection_id + ≥ 2 namespaces (server + custom) |
| T2 | connect (bad URL) | `ok: false`, error names the endpoint, < 5 s |
| T3 | browse from Objects | finds the test folder and its variables; fields present |
| T4 | browse inverse | returns the parent of a node |
| T5 | browse truncation | `max_results=1` on multi-child node → `truncated: true` |
| T6 | read_node | correct type, value, writable=true for the writable variable |
| T7 | read_value | returns value + source_timestamp |
| T8 | read_value (bad node) | `ok: false`, clear error |
| T9 | write_value round-trip | write 42.5 → read back 42.5 |
| T10 | write_value (read-only) | `ok: false`, error mentions permissions |
| T11 | write_value with explicit data_type | int value written as Int64 when requested |
| T12 | call_method | Add(2, 3) → output 5 |
| T13 | call_method (wrong arity) | `ok: false`, clear error |
| T14 | subscribe + notification | subscribe → server writes → `read_subscription_updates` yields the change with value + timestamp |
| T15 | read_subscription_updates drain | second call after drain returns empty updates |
| T16 | unsubscribe | subsequent `read_subscription_updates` → `ok: false` |
| T17 | MCP wiring | in-memory MCP session lists all 10 tools with documented names |
| T18 | MCP end-to-end | `call_tool("connect")` through a real in-memory MCP session succeeds |

**Definition of done:** `pytest -q` exits 0 with all tests green; README shows
installation + MCP client registration; repo is clean for GitHub publication.
