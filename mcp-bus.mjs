#!/usr/bin/env node
// mcp-bus.mjs — expose agent-bus as an MCP server over stdio.
// Any MCP capable agent only needs to mount this server to send/receive messages
// and to take tasks from the board.
//
// Environment:
//   BUS_AGENT  name of this agent (globally unique; "name@host" is a good convention)
//   BUS_URL    full URL of a remote bus, e.g. http://192.168.1.20:7823
//   BUS_HOST / BUS_PORT   used to build BUS_URL when BUS_URL is not set
//   BUS_TOKEN  shared secret required by the daemon

import { spawn } from 'node:child_process'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import readline from 'node:readline'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const PORT = Number(process.env.BUS_PORT || 7823)
const HOST = process.env.BUS_HOST || '127.0.0.1'
const BASE = (process.env.BUS_URL || `http://${HOST}:${PORT}`).replace(/\/+$/, '')
const SELF = process.env.BUS_AGENT || 'unnamed-agent'
const TOKEN = process.env.BUS_TOKEN || ''
// Only a local bus can be auto-started by this client; a remote bus must already be running.
const IS_LOCAL = !process.env.BUS_URL || /^https?:\/\/(127\.0\.0\.1|localhost|\[::1\])(:|\/|$)/.test(BASE)

function headers() {
  const h = { 'content-type': 'application/json' }
  if (TOKEN) h['x-bus-token'] = TOKEN
  return h
}

let daemonSpawned = false

async function alive() {
  const c = new AbortController()
  const t = setTimeout(() => c.abort(), 500)
  try {
    const r = await fetch(`${BASE}/health`, { signal: c.signal })
    return r.ok
  } catch {
    return false
  } finally {
    clearTimeout(t)
  }
}

async function ensureDaemon() {
  if (await alive()) return
  if (!IS_LOCAL) {
    throw new Error(`cannot reach remote bus ${BASE}: check that busd is running there, the IP/port, the firewall and BUS_TOKEN`)
  }
  if (!daemonSpawned) {
    daemonSpawned = true
    const child = spawn(process.execPath, [path.join(HERE, 'busd.mjs')], {
      detached: true, stdio: 'ignore', windowsHide: true, env: process.env
    })
    child.unref()
  }
  for (let i = 0; i < 60; i++) {
    if (await alive()) return
    await new Promise(r => setTimeout(r, 150))
  }
  throw new Error(`busd did not come up at ${BASE}`)
}

async function api(route, payload = {}) {
  await ensureDaemon()
  const r = await fetch(BASE + route, {
    method: 'POST',
    headers: headers(),
    body: JSON.stringify(payload)
  })
  const j = await r.json()
  if (!r.ok || j.error) throw new Error(j.error || `HTTP ${r.status}`)
  return j
}

const TOOLS = [
  {
    name: 'bus_whoami',
    description: 'Show this agent identity, the peers on the bus, the task board summary and the unread count.',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false }
  },
  {
    name: 'bus_send',
    description: 'Send a message to another agent. "to" is an agent name, or "*" to broadcast.',
    inputSchema: {
      type: 'object',
      properties: {
        to: { type: 'string', description: 'recipient agent name, or "*" for a broadcast' },
        subject: { type: 'string', description: 'one line subject' },
        body: { type: 'string', description: 'body; long text, code or paths go here' },
        kind: { type: 'string', enum: ['message', 'reply', 'handoff', 'request', 'broadcast'], description: 'message kind, default message' },
        task_id: { type: 'string', description: 'related task id, optional' },
        project: { type: 'string', description: 'project id or name; defaults to the project this agent joined' },
        client_msg_id: { type: 'string', description: 'idempotency key: reuse it when retrying so the message is stored once' },
        reply_to: { type: 'string', description: 'id of the message being replied to, optional' }
      },
      required: ['to', 'subject'],
      additionalProperties: false
    }
  },
  {
    name: 'bus_inbox',
    description: 'Read messages addressed to this agent, unread only by default. Pass task_id to read one task inbox only.',
    inputSchema: {
      type: 'object',
      properties: {
        unread_only: { type: 'boolean', description: 'default true' },
        limit: { type: 'number', description: 'max messages, default 50' },
        task_id: { type: 'string', description: 'only messages of this task, optional' },
        project: { type: 'string', description: 'only messages of this project, optional' }
      },
      additionalProperties: false
    }
  },
  {
    name: 'bus_ack',
    description: 'Mark messages as read so they are not delivered again.',
    inputSchema: {
      type: 'object',
      properties: { ids: { type: 'array', items: { type: 'string' } } },
      required: ['ids'],
      additionalProperties: false
    }
  },
  {
    name: 'bus_wait',
    description: 'Block until a new message arrives (long polling). Optionally wait for one task only; returns an empty list on timeout.',
    inputSchema: {
      type: 'object',
      properties: {
        seconds: { type: 'number', description: 'max wait in seconds, default 25, max 55' },
        task_id: { type: 'string', description: 'only wait for this task, optional' },
        project: { type: 'string', description: 'only wait for this project, optional' }
      },
      additionalProperties: false
    }
  },
  {
    name: 'bus_task_create',
    description: 'Create a task on the board to split work across agents.',
    inputSchema: {
      type: 'object',
      properties: {
        title: { type: 'string', description: 'task title' },
        detail: { type: 'string', description: 'details: goal, files involved, acceptance criteria' },
        owner: { type: 'string', description: 'preferred owner (same as agent), leave empty to let anyone claim it' },
        agent: { type: 'string', description: 'pin the task to one agent; the orchestrator will not hand it to anyone else' },
        deps: { type: 'array', items: { type: 'string' }, description: 'task ids that must be done first' },
        batch: { type: 'string', description: 'batch name; when the whole batch closes a summary is sent to the requester' },
        project: { type: 'string', description: 'project id or name; defaults to this agent project' },
        priority: { type: 'number', description: 'higher number is dispatched first, default 0' },
        max_attempts: { type: 'number', description: 'how many times a lease timeout may be retried, default 3' }
      },
      required: ['title'],
      additionalProperties: false
    }
  },
  {
    name: 'bus_task_claim',
    description: 'Claim a task: with task_id claim that task, otherwise claim the first ready open task.',
    inputSchema: {
      type: 'object',
      properties: { task_id: { type: 'string' } },
      additionalProperties: false
    }
  },
  {
    name: 'bus_task_update',
    description: 'Update task status or append a note. status: open / claimed / done / blocked / failed.',
    inputSchema: {
      type: 'object',
      properties: {
        task_id: { type: 'string' },
        status: { type: 'string', enum: ['open', 'claimed', 'done', 'blocked', 'failed'] },
        note: { type: 'string' }
      },
      required: ['task_id'],
      additionalProperties: false
    }
  },
  {
    name: 'bus_task_heartbeat',
    description: 'Extend the lease of a running task. Long tasks should heartbeat every 10 minutes, otherwise the orchestrator reclaims the task.',
    inputSchema: {
      type: 'object',
      properties: {
        task_id: { type: 'string' },
        extend: { type: 'number', description: 'seconds to extend, default 900' }
      },
      required: ['task_id'],
      additionalProperties: false
    }
  },
  {
    name: 'bus_task_list',
    description: 'List tasks on the board (with the number of messages in each task inbox), optionally filtered.',
    inputSchema: {
      type: 'object',
      properties: {
        status: { type: 'string', enum: ['open', 'claimed', 'done', 'blocked', 'failed'] },
        batch: { type: 'string' },
        project: { type: 'string' }
      },
      additionalProperties: false
    }
  },
  {
    name: 'bus_task_thread',
    description: 'Read the full conversation of one task (its dedicated inbox), ordered by time. Useful for review and handoff.',
    inputSchema: {
      type: 'object',
      properties: {
        task_id: { type: 'string' },
        limit: { type: 'number', description: 'max messages, default 200' }
      },
      required: ['task_id'],
      additionalProperties: false
    }
  },
  {
    name: 'bus_project_create',
    description: 'Open a new project. Its round counter starts at 0; only the leading agent needs to call this. Names are unique.',
    inputSchema: {
      type: 'object',
      properties: {
        name: { type: 'string', description: 'project name, e.g. alpha' },
        owner: { type: 'string', description: 'leading agent, defaults to this agent' },
        note: { type: 'string', description: 'goal / scope of the project' },
        rounds: { type: 'number', description: 'initial round count, default 0 (use it when importing an old project)' },
        legacy: { type: 'boolean', description: 'adopt every task and message that has no project label yet' }
      },
      required: ['name'],
      additionalProperties: false
    }
  },
  {
    name: 'bus_project_list',
    description: 'Project overview: rounds, task counters, message count, participants and last activity of every project.',
    inputSchema: {
      type: 'object',
      properties: { status: { type: 'string', enum: ['active', 'archived'] } },
      additionalProperties: false
    }
  },
  {
    name: 'bus_project_show',
    description: 'One project in detail: counters, tasks, recent messages and the round log.',
    inputSchema: {
      type: 'object',
      properties: {
        project: { type: 'string', description: 'project id or name' },
        limit: { type: 'number', description: 'recent messages to include, default 20' }
      },
      required: ['project'],
      additionalProperties: false
    }
  },
  {
    name: 'bus_project_round',
    description: 'Increase the project round counter by one (once per finished round / delivery, optionally with a note). Pass set to correct the counter.',
    inputSchema: {
      type: 'object',
      properties: {
        project: { type: 'string' },
        note: { type: 'string' },
        set: { type: 'number', description: 'set the counter directly (correction)' }
      },
      required: ['project'],
      additionalProperties: false
    }
  },
  {
    name: 'bus_project_join',
    description: 'Join this agent to a project; later messages and tasks without an explicit project fall into it.',
    inputSchema: {
      type: 'object',
      properties: { project: { type: 'string' } },
      required: ['project'],
      additionalProperties: false
    }
  },
  {
    name: 'bus_project_move',
    description: 'Move tasks from a source project to a target project (re-threading). Optionally move only some tasks and their messages.',
    inputSchema: {
      type: 'object',
      properties: {
        source: { type: 'string', description: 'source project id or name' },
        target: { type: 'string', description: 'target project id or name' },
        ids: { type: 'array', items: { type: 'string' }, description: 'only these task ids; default is every task of the source' },
        with_messages: { type: 'boolean', description: 'also move the messages of those tasks, default false' }
      },
      required: ['source', 'target'],
      additionalProperties: false
    }
  }
]

async function runTool(name, a = {}) {
  switch (name) {
    case 'bus_whoami': {
      const s = await api('/status')
      const me = s.agents.find(x => x.name === SELF)
      return {
        me: SELF,
        my_project: me?.project || null,
        peers: s.agents.filter(x => x.name !== SELF && x.client !== 'orchestrator'),
        my_unread: me?.unread ?? 0,
        my_tasks: s.tasks.filter(t => t.owner === SELF && t.status === 'claimed'),
        stats: s.stats
      }
    }
    case 'bus_send':
      return api('/send', { ...a, from: SELF })
    case 'bus_inbox':
      return api('/inbox', {
        agent: SELF, unread_only: a.unread_only !== false,
        limit: a.limit || 50, task_id: a.task_id, project: a.project
      })
    case 'bus_ack':
      return api('/ack', { agent: SELF, ids: a.ids || [] })
    case 'bus_wait':
      return api('/wait', {
        agent: SELF, seconds: a.seconds || 25, task_id: a.task_id, project: a.project
      })
    case 'bus_task_create':
      return api('/tasks/create', { ...a, from: SELF })
    case 'bus_task_claim':
      return api('/tasks/claim', { agent: SELF, task_id: a.task_id })
    case 'bus_task_update':
      return api('/tasks/update', { ...a, agent: SELF })
    case 'bus_task_heartbeat':
      return api('/tasks/heartbeat', { task_id: a.task_id, agent: SELF, extend: a.extend || 900 })
    case 'bus_task_list':
      return api('/tasks/list', { status: a.status, batch: a.batch, project: a.project })
    case 'bus_task_thread':
      return api('/tasks/thread', { task_id: a.task_id, limit: a.limit || 200 })
    case 'bus_project_create':
      return api('/projects/create', { ...a, from: SELF })
    case 'bus_project_list':
      return api('/projects/list', { status: a.status })
    case 'bus_project_show':
      return api('/projects/show', { project: a.project, limit: a.limit || 20 })
    case 'bus_project_round':
      return api('/projects/round', { project: a.project, note: a.note, set: a.set, by: SELF })
    case 'bus_project_join':
      return api('/projects/join', { agent: SELF, project: a.project })
    case 'bus_project_move':
      return api('/projects/move', {
        source: a.source, target: a.target, ids: a.ids || null,
        with_messages: !!a.with_messages, by: SELF
      })
    default:
      throw new Error(`unknown tool ${name}`)
  }
}

function write(obj) {
  try {
    process.stdout.write(JSON.stringify(obj) + '\n')
  } catch { /* client went away */ }
}

async function handle(method, params) {
  switch (method) {
    case 'initialize':
      ensureDaemon()
        .then(() => api('/register', { name: SELF, client: 'mcp-stdio' }))
        .catch(() => {})
      return {
        protocolVersion: params.protocolVersion || '2024-11-05',
        capabilities: { tools: { listChanged: false } },
        serverInfo: { name: 'agent-bus', version: '0.4.0' },
        instructions: `You are ${SELF}. Use bus_inbox / bus_wait to receive messages from other agents, ` +
          'bus_send to send them, and bus_task_* to take part in the shared task board. ' +
          'Messages that carry a task_id land in that task inbox: bus_inbox with task_id reads only that task, ' +
          'bus_task_thread replays the whole conversation. Projects: bus_project_list for an overview, ' +
          'bus_project_create to open one, bus_project_round to count a finished round, bus_project_join to ' +
          'attach yourself. Pass project when sending or creating tasks to file them under that project.'
      }
    case 'ping':
      return {}
    case 'tools/list':
      return { tools: TOOLS }
    case 'tools/call': {
      const { name, arguments: args } = params
      try {
        const result = await runTool(name, args || {})
        return { content: [{ type: 'text', text: JSON.stringify(result, null, 2) }] }
      } catch (e) {
        return { content: [{ type: 'text', text: `call failed: ${(e && e.message) || e}` }], isError: true }
      }
    }
    default:
      throw new Error(`unsupported method ${method}`)
  }
}

const rl = readline.createInterface({ input: process.stdin })
rl.on('line', async line => {
  const raw = line.trim()
  if (!raw) return
  let msg
  try { msg = JSON.parse(raw) } catch { return }
  if (msg.id === undefined || msg.id === null) return // notification, no response expected
  try {
    write({ jsonrpc: '2.0', id: msg.id, result: await handle(msg.method, msg.params || {}) })
  } catch (e) {
    write({ jsonrpc: '2.0', id: msg.id, error: { code: -32000, message: String((e && e.message) || e) } })
  }
})

process.stdout.on('error', e => { if (e && e.code === 'EPIPE') process.exit(0) })
process.on('SIGTERM', () => process.exit(0))
