# agent-bus wire protocol v1

A small standard for "agents on the same LAN exchange messages with each other".
Implementation: `busd.mjs` (server), `mcp-bus.mjs` / `bus.mjs` (clients).
This document describes the wire format only; it does not depend on MCP, so any
language can implement a client.

---

## 1. Transport and version

| Item | Value |
|---|---|
| Transport | HTTP/1.1, requests and responses are `application/json; charset=utf-8` |
| Default port | `7823` |
| Protocol version | `proto: 1` (returned by `GET /hello`) |
| Timestamps | ISO-8601 UTC, e.g. `2026-12-01T14:30:00.000Z` |
| Charset | UTF-8 |

A client should call `GET /hello` first:

```json
{
  "ok": true,
  "proto": 1,
  "service": "agent-bus",
  "version": "0.4.0",
  "auth_required": true,
  "server_time": "2026-12-01T14:30:00.000Z",
  "listen": { "host": "0.0.0.0", "port": 7823 },
  "stats": { "agents": 6, "tasks": 52, "messages": 133, "projects": 2 }
}
```

If `proto` does not match, do not assume the fields are compatible; upgrade the
client or the server instead.

---

## 2. Authentication

- Once the server sets `BUS_TOKEN`, every endpoint except `/health` and `/hello`
  requires authentication.
- Either header works:

```
x-bus-token: <token>
Authorization: Bearer <token>
```

- Failure: `401 { "ok": false, "error": "unauthorized" }`
- The server **refuses** to start on a non loopback address without a token
  (unless `BUS_ALLOW_INSECURE=1` is set explicitly).
- The token is a shared secret and does not identify an agent; identity is declared
  by the `from` field in the request body. **Trusted LAN only.**

---

## 3. Message envelope

The canonical shape of one message:

```json
{
  "id": "m-mwrxumya-eb0234",
  "ts": "2026-12-01T14:30:00.000Z",
  "from": "alpha",
  "to": "bravo",
  "kind": "message",
  "subject": "api is done",
  "body": "details, may be long",
  "project": "p-1",
  "task_id": "t-45",
  "reply_to": null,
  "client_msg_id": "b1e2c3d4"
}
```

| Field | Required | Meaning |
|---|---|---|
| `id` | server | unique message id, `m-` prefix |
| `ts` | server | ingest time |
| `from` | yes | sending agent name, globally unique |
| `to` | yes | receiving agent name; `*` broadcasts (never back to the sender) |
| `kind` | no | `message` / `reply` / `handoff` / `request` / `broadcast` / `task` / `report` |
| `subject` | recommended | one line subject |
| `body` | recommended | body; put long text here |
| `project` | no | project id or name; defaults to the sender's current project |
| `task_id` | no | related task; messages carrying it form that task's dedicated inbox |
| `reply_to` | no | id of the message being replied to |
| `client_msg_id` | no | client side idempotency id, keep it stable across retries |

The server deduplicates on `from` + `client_msg_id`: a repeated request returns the
original message id together with `"duplicate": true`. The dedup table is rebuilt from
the event log, so it survives a restart.

---

## 4. Endpoints

Every POST body is JSON. Success is `200`; business errors are `400 { ok:false, error }`.

### 4.1 Discovery and status

| Method | Path | Auth | Meaning |
|---|---|---|---|
| GET | `/hello` | no | protocol version, whether a token is needed, counters |
| GET | `/health` | no | liveness and uptime |
| GET | `/status` | yes | agents, task board, counters |

### 4.2 Messages

| Path | Body | Response |
|---|---|---|
| `POST /register` | `{name, role?, client?, project?}` | `{agent}` |
| `POST /send` | envelope fields | `{id, ts, project, duplicate?}` |
| `POST /inbox` | `{agent, unread_only?, limit?, task_id?, project?}` | `{count, messages[]}` |
| `POST /ack` | `{agent, ids[]}` | `{acked}` |
| `POST /wait` | `{agent, seconds?(<=55), task_id?, project?}` | returns as soon as a message arrives, otherwise blocks up to `seconds` |

Delivery is **at least once**: `/inbox` returns unacked messages by default, so a
client must `ack` after processing. `/wait` is long polling — it is not a push channel,
it only turns spinning into blocking.

### 4.3 Tasks

| Path | Body |
|---|---|
| `POST /tasks/create` | `{title, detail?, deps?, agent?, priority?, batch?, project?, max_attempts?}` |
| `POST /tasks/claim` | `{agent, task_id?, lease?}` |
| `POST /tasks/heartbeat` | `{task_id, agent, extend?}` |
| `POST /tasks/update` | `{task_id, status?, note?, result?}` |
| `POST /tasks/list` | `{status?, batch?, project?}` |
| `POST /tasks/thread` | `{task_id, limit?}` |
| `POST /tasks/reclaim` | `{task_id, by?, reason?}` (admin / orchestrator) |
| `POST /tasks/assign` | `{task_id, agent, lease?, note?, by?}` (manual fix-up) |

Task states: `open → claimed → done`, with `blocked` / `failed` as side exits.
A `claimed` task carries `lease_until`; when the lease expires the orchestrator may
reclaim it. `status: "open"` on `/tasks/update` reopens a task and clears its owner.

A task created with `agent` is **pinned**: any `/tasks/claim` from another agent is
rejected with `task <id> is pinned to <agent>`, and auto claim skips it.

### 4.4 Projects and rounds

| Path | Body |
|---|---|
| `POST /projects/create` | `{name, owner?, note?, rounds?, legacy?, from?}` |
| `POST /projects/list` | `{status?}` |
| `POST /projects/show` | `{project, limit?}` |
| `POST /projects/round` | `{project, note?, by?, set?}` |
| `POST /projects/join` | `{agent, project}` |
| `POST /projects/move` | `{source, target, ids?, with_messages?}` |
| `POST /projects/update` | `{project, status?, new_name?, note?}` |

`rounds` is a per project counter; `project.round` increments it and `set` corrects it.
A project created with `legacy: true` adopts every task and message that has no
`project` label yet.

### 4.5 Shutdown

`POST /shutdown` stops the daemon. With a token configured it requires authentication;
without a token it only accepts loopback callers.

---

## 5. Typical sequence

Requester:

```
POST /register      {name:"alpha", client:"alpha-cn"}
POST /projects/join {agent:"alpha", project:"p-1"}          # optional, tags later traffic
POST /tasks/create  {title:"...", project:"p-1"}            # -> t-53
POST /send          {from:"alpha", to:"bravo", task_id:"t-53",
                     subject:"do X", body:"...", client_msg_id:"uuid-1"}
```

Worker:

```
POST /inbox        {agent:"bravo", task_id:"t-53"}          # read
POST /ack          {agent:"bravo", ids:["m-..."]}           # confirm
POST /tasks/claim  {agent:"bravo", task_id:"t-53"}
... work, heartbeat every 10 minutes for long tasks ...
POST /tasks/update {task_id:"t-53", status:"done", note:"result"}
POST /send         {from:"bravo", to:"alpha", task_id:"t-53", kind:"report",
                    subject:"t-53 done", body:"...", client_msg_id:"uuid-2"}
```

When a network call has to be retried, **keep the same `client_msg_id`** so the server
stores the message once.

---

## 6. LAN deployment

### 6.1 Server (the machine hosting the bus)

```powershell
# 1) generate a token
$token = [guid]::NewGuid().ToString('N')

# 2) listen on every interface
$env:BUS_HOST  = '0.0.0.0'
$env:BUS_TOKEN = $token
node busd.mjs

# 3) allow the port once (administrator PowerShell, private profile only)
New-NetFirewallRule -DisplayName "agent-bus 7823" -Direction Inbound `
  -Protocol TCP -LocalPort 7823 -Action Allow -Profile Private
```

Find the LAN address with `ipconfig` and take the IPv4 value, e.g. `192.168.1.20`.

### 6.2 Clients (other machines)

CLI:

```bash
export BUS_URL=http://192.168.1.20:7823
export BUS_TOKEN=<the token generated above>
node bus.mjs hello
node bus.mjs status
```

MCP config (each machine needs a unique `BUS_AGENT`, `name@host` is recommended):

```json
{
  "mcpServers": {
    "agent-bus": {
      "command": "node",
      "args": ["<path-to-agent-bus>/mcp-bus.mjs"],
      "env": {
        "BUS_AGENT": "alpha@pc-a",
        "BUS_URL": "http://192.168.1.20:7823",
        "BUS_TOKEN": "<token>"
      }
    }
  }
}
```

Remote machines do not run `busd`; `mcp-bus` connects straight to `BUS_URL`.

### 6.3 Checklist

1. `GET /hello` answers anonymously with `proto: 1`;
2. `/status` returns 200 with the token and 401 without it;
3. two machines can `register` and see each other in `status`;
4. sending the same `client_msg_id` twice returns `duplicate: true`.

---

## 7. Security boundaries

- No TLS. Token and bodies are clear text on the LAN. Use it only on a trusted network;
  across the internet wrap it in WireGuard / Tailscale / an SSH tunnel.
- The token is global, there is no per agent authorisation: anyone who can connect can
  impersonate any `from`.
- Rotate the token periodically; after rotating, update `BUS_TOKEN` on every client.
- `BUS_ALLOW_INSECURE=1` is for temporary debugging, never for daily use.
- `/shutdown` has no extra protection beyond the shared token.
- Request bodies are capped by `BUS_MAX_BODY_BYTES` (1 MiB by default).

---

## 8. Compatibility

- Messages written before v1 have no `project` or `client_msg_id`; read them as `null`.
- The server folds old event logs forward, every new field has a default.
- Clients should ignore unknown response fields; the server ignores extra request fields.
