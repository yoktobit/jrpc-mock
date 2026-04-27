# jrpc-mock

Terminal-driven JSON-RPC mock server with MCP-like streamable HTTP behavior.

## What It Implements

- One logical endpoint: `/rpc`
- `GET /rpc` opens a long-lived server-to-client stream
- `POST /rpc` sends client-to-server JSON-RPC messages
- Sessions are tied together by the `Mcp-Session-Id` header
- Terminal UI shows:
  - active connections
  - incoming JSON-RPC messages from clients
  - outgoing messages sent by the server
  - slash commands for targeting sessions

## Run

```bash
cargo run
```

Server listens on `http://127.0.0.1:8080`.

## Call Order (Important)

You must open a stream first, then post messages using the returned session id.

1. `GET /rpc` to create/open session stream
2. Read `Mcp-Session-Id` response header
3. `POST /rpc` with the same `Mcp-Session-Id`

If you skip step 1 or use an unknown session id, `POST /rpc` is rejected.

## Correct curl Usage

### 1) Open stream and inspect headers

```bash
curl -i -N http://127.0.0.1:8080/rpc
```

Example response headers include:

```text
HTTP/1.1 200 OK
content-type: application/json; charset=utf-8
cache-control: no-cache
mcp-session-id: s-1
```

Keep this request open to receive server messages.

### 2) Send JSON-RPC to server using that session id

Use single quotes around JSON payload (recommended):

```bash
curl -X POST http://127.0.0.1:8080/rpc \
  -H "Content-Type: application/json" \
  -H "Mcp-Session-Id: s-1" \
  -d '{"jsonrpc":"2.0","id":1,"method":"ping","params":{}}'
```

Alternative with escaped double quotes:

```bash
curl -X POST http://127.0.0.1:8080/rpc \
  -H "Content-Type: application/json" \
  -H "Mcp-Session-Id: s-1" \
  -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\",\"params\":{}}"
```

## Why You Saw Parse Error -32700

This command is invalid in Bash:

```bash
-d "{"jsonrpc":"2.0",...}"
```

The inner quotes terminate the outer string early, so malformed JSON is sent. Use one of the valid quoting styles above.

## Terminal UI Usage

Type raw JSON-RPC and press Enter, or use slash commands.

### Commands

- `/help`
- `/list`
- `/target all`
- `/target <session-id>`
- `/send all <json>`
- `/send <session-id> <json>`

### Notes

- Outgoing JSON that omits `id` gets one auto-assigned.
- Outgoing JSON that omits `jsonrpc` gets `"2.0"` auto-assigned.
- `/list` shows active session ids (for example `s-1`, `s-2`).

## Quick End-to-End Example

Terminal A (keep open):

```bash
curl -i -N http://127.0.0.1:8080/rpc
```

Copy `mcp-session-id` value (for example `s-1`).

Terminal B:

```bash
curl -X POST http://127.0.0.1:8080/rpc \
  -H "Content-Type: application/json" \
  -H "Mcp-Session-Id: s-1" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}'
```

In server UI, you can then send back to that same stream:

```text
/target s-1
{"method":"server.notice","params":{"message":"hello client"}}
```
