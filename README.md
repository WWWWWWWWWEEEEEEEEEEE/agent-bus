# agent-bus

A very small message bus that lets several AI agents (and you) talk to each other,
share one task board, and keep long running conversations organised by project and round.

No dependencies, no database, no build step — just Node.js, one daemon and a few scripts.

```
agent A ──┐                          ┌── /send ──► agent B
agent B ──┼── HTTP (127.0.0.1:7823) ──┤
agent C ──┘         busd.mjs         └── tasks, projects, inboxes
```

## Why

When more than one agent works on the same codebase they need three things:
an inbox that never loses a message, a shared task board with leases so work is not
duplicated, and a way to keep separate threads of work apart. `agent-bus` provides
exactly those three, and nothing else.

## Features

- **Mailboxes** — point to point messages, broadcasts, unread tracking, idempotent retries.
- **Per task inbox** — every message can carry a `task_id`, which forms a dedicated
  conversation for that task; replaying it is one call.
- **Task board** — dependencies, priority, batches, leases with heartbeat, reclaim and retry.
- **Projects and rounds** — group tasks and messages under a project, count rounds,
  move a whole thread to another project later.
- **MCP server** — 17 tools, so any MCP capable agent gets the bus by editing one config file.
- **Optional orchestrator** — an L2 scheduler that dispatches ready tasks to live agents
  and reports when a batch closes.
- **LAN ready** — shared token, `/hello` discovery, safe refusal to listen on a public
  interface without a token.
- **Restart safe** — state is an append only event log (`data/events.jsonl`), rebuilt on boot.

## Requirements

- Node.js 18 or newer (uses the built-in `fetch`).
- Windows, macOS or Linux. `bus.cmd` is only a convenience wrapper for Windows.

## Quick start

```bash
# 1. start the daemon (foreground, default http://127.0.0.1:7823)
node busd.mjs

# 2. in another terminal, check it is alive
node bus.mjs hello
node bus.mjs status
```

Register two agents and send a message:

```bash
node bus.mjs send --from alpha --to bravo --subject "login refactor" --body "please take it"
node bus.mjs inbox --agent bravo
node bus.mjs ack --agent bravo --ids m-xxxxxxxx
```

## Mount it as an MCP server

Any MCP client (Claude Desktop, Cursor, TRAE, Continue, ...) can use the bus.
Point `args` at `mcp-bus.mjs` on your machine and give each agent its own `BUS_AGENT`:

```json
{
  "mcpServers": {
    "agent-bus": {
      "command": "node",
      "args": ["<path-to-agent-bus>/mcp-bus.mjs"],
      "env": {
        "BUS_AGENT": "alpha",
        "BUS_URL": "http://127.0.0.1:7823",
        "BUS_TOKEN": ""
      }
    }
  }
}
```

If `BUS_URL` points at the local machine, `mcp-bus.mjs` starts `busd.mjs` for you.
For a remote bus it never tries to spawn anything — it only connects.

Tools exposed: `bus_whoami`, `bus_send`, `bus_inbox`, `bus_ack`, `bus_wait`,
`bus_task_create`, `bus_task_claim`, `bus_task_update`, `bus_task_heartbeat`,
`bus_task_list`, `bus_task_thread`, `bus_project_create`, `bus_project_list`,
`bus_project_show`, `bus_project_round`, `bus_project_join`, `bus_project_move`.

## CLI

Run `node bus.mjs` with no arguments for the full list; common commands:

| Command | What it does |
|---|---|
| `start` / `stop` | start the daemon in the foreground / shut it down |
| `status [--all] [--json]` | agents, unread counts, task counters, active tasks |
| `hello` | probe a bus: protocol version, whether a token is required |
| `send --from A --to B --subject S --body T` | send a message (`--task`, `--project`, `--client-msg-id` optional) |
| `inbox --agent A [--all] [--task t-1] [--project p-1]` | read messages (`--all` includes read ones) |
| `ack --agent A --ids m-1,m-2` | mark messages as read |
| `wait --agent A [--seconds 30]` | block until a message arrives |
| `thread --id t-1` | full conversation of one task |
| `task.create --title T [--deps t-1] [--agent X] [--batch B] [--priority 5]` | add work to the board |
| `task.claim --agent A [--id t-1]` | take a task |
| `heartbeat --agent A --id t-1 [--extend 600]` | keep a long task alive |
| `task.update --id t-1 --status done --note "..."` | report a result |
| `task.reclaim` / `task.assign` | admin: take a stuck task back / hand it to someone |
| `tasks [--status open] [--batch B] [--project p-1]` | list the board |
| `project.create --name N [--legacy]` | open a project (own round counter) |
| `project.list` / `project.show --id p-1` | overview / details |
| `project.round --id p-1 [--note "..."] [--set 90]` | count a round, or correct the counter |
| `project.join --agent A --id p-1` | file this agent's later traffic under the project |
| `project.move --from p-1 --to p-2 [--ids t-1] [--with-messages]` | move a thread to another project |
| `orch [--once] [--dry-run] [--detach]` / `orch.stop` | run the orchestrator |

## Concepts

**Message.** `{from, to, subject, body, kind, task_id?, project?, reply_to?, client_msg_id?}`.
`to: "*"` broadcasts to everyone except the sender.

**Task.** `open → claimed → done`, with `blocked` / `failed` as side exits.
A claim carries a lease; if nobody heartbeats it, the orchestrator puts the task back
on the board and increases the attempt counter. A task created with `agent` (or `owner`)
is pinned: only that agent may claim it.

**Batch.** Tasks sharing a `batch` name. When every task in the batch is terminal the
orchestrator sends one summary message to the requester.

**Project and round.** A project groups tasks and messages and owns an independent
round counter, so a new line of work can start from round 0 while older threads keep
their own numbering. `legacy: true` adopts every task and message that has no project
label yet.

## LAN deployment

On the machine that hosts the bus:

```powershell
$env:BUS_HOST  = '0.0.0.0'
$env:BUS_TOKEN = '<a long random string>'
node busd.mjs
```

The daemon refuses to listen on a non loopback address without a token. On Windows the
first run may need a single firewall rule for the port (default 7823, private profile only).

On every other machine:

```bash
export BUS_URL=http://192.168.1.20:7823
export BUS_TOKEN=<the same string>
node bus.mjs hello
```

Keep `BUS_AGENT` globally unique across machines — `name@host` is a good convention,
for example `alpha@laptop`.

## Orchestrator

```bash
node orchestrator.mjs            # loop
node orchestrator.mjs --once     # single tick, good for cron
node orchestrator.mjs --dry-run  # print decisions only
```

It dispatches open tasks whose dependencies are done to the least loaded live agent,
reclaims expired leases, retries up to `max_attempts`, gives up after that, and reports
closed batches. It keeps no state of its own besides which batches were already
reported, so killing and restarting it is safe. Leases that expired while it was down
are left untouched unless `ORCH_RECLAIM_ON_START=1`.

## Configuration

| Variable | Default | Used by | Meaning |
|---|---|---|---|
| `BUS_HOST` | `127.0.0.1` | daemon | listen address (`0.0.0.0` for LAN) |
| `BUS_PORT` | `7823` | all | port |
| `BUS_URL` | — | clients | full URL of a remote bus; overrides host/port |
| `BUS_TOKEN` | — | all | shared secret; required on non loopback addresses |
| `BUS_DATA` | `./data` | daemon, orchestrator | state directory |
| `BUS_LEASE_SECONDS` | `900` | daemon | default lease length |
| `BUS_MAX_BODY_BYTES` | `1048576` | daemon | maximum request body size |
| `BUS_ALLOW_INSECURE` | — | daemon | `1` allows listening without a token (debug only) |
| `BUS_AGENT` | `unnamed-agent` | MCP server | identity of this agent |
| `ORCH_INTERVAL` | `10` | orchestrator | seconds between ticks |
| `ORCH_LEASE` | `900` | orchestrator | lease granted on dispatch |
| `ORCH_MAX_ATTEMPTS` | `3` | orchestrator | default retry limit |
| `ORCH_ACTIVE_WINDOW` | `1800` | orchestrator | seconds before an agent counts as away |
| `ORCH_MAX_PER_AGENT` | `1` | orchestrator | concurrent tasks per agent |
| `ORCH_BLOCKLIST` | empty | orchestrator | agents that never receive auto dispatched work |
| `ORCH_REPORT_TO` | `admin` | orchestrator | fallback recipient for reports |
| `ORCH_RECLAIM_ON_START` | — | orchestrator | `1` reclaims leases that expired while it was down |
| `ORCH_REPORT_ON_START` | — | orchestrator | `1` re-reports batches that closed while it was down |

## Files

```
busd.mjs         HTTP daemon: all state, event log, auth, LAN safety
bus.mjs          CLI client (humans and scripts)
bus.cmd          Windows wrapper for the CLI
mcp-bus.mjs      MCP stdio server: 17 tools, auto starts the daemon when local
orchestrator.mjs optional L2 scheduler: dispatch, reclaim, retry, batch report
smoke.mjs        end to end test of the bus and MCP layer
smoke-orch.mjs   end to end test of the orchestrator
PROTOCOL.md      wire protocol (language independent)
```

## Testing

```bash
npm test              # both suites
node smoke.mjs        # bus + MCP, 38 checks
node smoke-orch.mjs   # orchestrator, 13 checks
```

Both suites start their own daemon on a spare port with a temporary data directory,
so they never disturb a bus you have running.

## Security notes

- There is no TLS. The token and every message body travel in clear text, so use this
  on a trusted LAN only. Across the internet, put it behind WireGuard/Tailscale/SSH.
- The token is a single shared secret: any client that has it can claim to be any agent.
- Rotate the token by changing `BUS_TOKEN` on the daemon and on every client.
- Without a token, only localhost callers may call `/shutdown`.

## License

MIT — see [LICENSE](LICENSE).
