#!/usr/bin/env node
// busd.mjs — agent-bus daemon.
// A single process owns all state; agents talk to it over HTTP. Every mutation is
// appended to data/events.jsonl so the state can be rebuilt after a restart.
//
// LAN usage: BUS_HOST=0.0.0.0 requires BUS_TOKEN, otherwise the daemon refuses to start.
// Wire protocol: PROTOCOL.md

import http from 'node:http'
import fs from 'node:fs'
import path from 'node:path'
import crypto from 'node:crypto'
import { fileURLToPath } from 'node:url'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const DATA = process.env.BUS_DATA || path.join(HERE, 'data')
const PORT = Number(process.env.BUS_PORT || 7823)
const HOST = process.env.BUS_HOST || '127.0.0.1'
const TOKEN = process.env.BUS_TOKEN || ''
const ALLOW_INSECURE = process.env.BUS_ALLOW_INSECURE === '1'
const MAX_BODY = Number(process.env.BUS_MAX_BODY_BYTES || 1048576)
const PROTO = 1
const VERSION = '0.4.0'
const EVENT_FILE = path.join(DATA, 'events.jsonl')
// Default lease: a claimed task must be heartbeated or finished within 15 minutes,
// otherwise the orchestrator may reclaim it.
const LEASE_DEFAULT = Number(process.env.BUS_LEASE_SECONDS || 900)

const LOOPBACK = ['127.0.0.1', 'localhost', '::1']
if (!LOOPBACK.includes(HOST) && !TOKEN && !ALLOW_INSECURE) {
  process.stderr.write(
    `[busd] refusing to start: listening on ${HOST} without BUS_TOKEN.\n` +
    `  Set BUS_TOKEN=<random string> for both the daemon and its clients.\n` +
    `  BUS_ALLOW_INSECURE=1 disables this check (debugging only).\n`
  )
  process.exit(1)
}

fs.mkdirSync(DATA, { recursive: true })

const STATUSES = new Set(['open', 'claimed', 'done', 'blocked', 'failed'])

const state = {
  agents: new Map(), tasks: new Map(), messages: new Map(),
  projects: new Map(), clientIds: new Map()
}
const waiters = new Set()
let taskSeq = 0
let projectSeq = 0

const now = () => new Date().toISOString()
const newMsgId = () => `m-${Date.now().toString(36)}-${crypto.randomBytes(3).toString('hex')}`

function addNote(entry, note) {
  if (!note) return
  entry.note = entry.note ? `${entry.note}\n${note}` : note
}

function appendEvent(ev) {
  fs.appendFileSync(EVENT_FILE, JSON.stringify(ev) + '\n', 'utf8')
  fold(ev)
}

function fold(ev) {
  switch (ev.ev) {
    case 'register': {
      const prev = state.agents.get(ev.name) || { name: ev.name, first_seen: ev.ts }
      state.agents.set(ev.name, {
        ...prev, ...(ev.patch || {}), name: ev.name,
        first_seen: prev.first_seen, last_seen: ev.ts
      })
      break
    }
    case 'agent.project': {
      const a = state.agents.get(ev.name)
      if (a) { a.project = ev.project || null; a.last_seen = ev.ts }
      break
    }
    case 'msg': {
      const m = { ...ev, ackedBy: new Set() }
      state.messages.set(ev.id, m)
      if (ev.client_msg_id) state.clientIds.set(`${ev.from}|${ev.client_msg_id}`, ev.id)
      break
    }
    case 'ack': {
      const m = state.messages.get(ev.id)
      if (m) m.ackedBy.add(ev.by)
      break
    }
    case 'task.create': {
      state.tasks.set(ev.id, {
        id: ev.id, title: ev.title, detail: ev.detail || '', status: 'open',
        owner: ev.owner || null,
        agent: ev.agent || null,               // pinned executor: only this agent may claim it
        deps: ev.deps || [],
        priority: Number(ev.priority || 0),
        batch: ev.batch || null,               // batch name, used for the closing report
        project: ev.project || null,
        requester: ev.requester || ev.from || null,
        attempts: 0,
        max_attempts: Number(ev.max_attempts || 3),
        lease_until: null,
        heartbeat: null,
        last_owner: null,                      // previous owner, avoided when re-dispatching
        result: '',
        note: '', created: ev.ts, updated: ev.ts
      })
      taskSeq = Math.max(taskSeq, Number(String(ev.id).replace('t-', '')) || 0)
      break
    }
    case 'task.claim': {
      const t = state.tasks.get(ev.id)
      if (t) Object.assign(t, {
        owner: ev.by, status: 'claimed',
        attempts: (t.attempts || 0) + 1,
        lease_until: ev.lease_until || null,
        heartbeat: ev.ts, updated: ev.ts
      })
      break
    }
    case 'task.heartbeat': {
      const t = state.tasks.get(ev.id)
      if (t) Object.assign(t, { lease_until: ev.lease_until || null, heartbeat: ev.ts, updated: ev.ts })
      break
    }
    case 'task.reclaim': {
      const t = state.tasks.get(ev.id)
      if (!t) break
      Object.assign(t, { last_owner: t.owner, owner: null, status: 'open', lease_until: null, updated: ev.ts })
      addNote(t, `[reclaimed by ${ev.by || 'orchestrator'}] ${ev.reason || 'lease expired'}`)
      break
    }
    case 'task.assign': {
      // Manual handoff: does not increase the attempt counter.
      const t = state.tasks.get(ev.id)
      if (t) {
        Object.assign(t, {
          owner: ev.agent, status: 'claimed',
          lease_until: ev.lease_until || null, heartbeat: ev.ts, updated: ev.ts
        })
        addNote(t, ev.note)
      }
      break
    }
    case 'project.create': {
      state.projects.set(ev.id, {
        id: ev.id, name: ev.name, owner: ev.owner || null,
        status: 'active', legacy: !!ev.legacy,
        rounds: Number(ev.rounds || 0), round_log: [],
        note: ev.note || '', created: ev.ts, updated: ev.ts
      })
      projectSeq = Math.max(projectSeq, Number(String(ev.id).replace('p-', '')) || 0)
      break
    }
    case 'project.round': {
      const p = state.projects.get(ev.id)
      if (!p) break
      p.rounds = ev.rounds === undefined || ev.rounds === null
        ? (p.rounds || 0) + 1
        : Number(ev.rounds)
      if (ev.note || ev.by) {
        p.round_log.push({ n: p.rounds, ts: ev.ts, by: ev.by || null, note: ev.note || '' })
        if (p.round_log.length > 50) p.round_log.splice(0, p.round_log.length - 50)
      }
      p.updated = ev.ts
      break
    }
    case 'project.update': {
      const p = state.projects.get(ev.id)
      if (!p) break
      if (ev.status) p.status = ev.status
      if (ev.name) p.name = ev.name
      addNote(p, ev.note)
      p.updated = ev.ts
      break
    }
    case 'task.project': {
      const t = state.tasks.get(ev.id)
      if (t) { t.project = ev.project || null; t.updated = ev.ts }
      break
    }
    case 'msg.project': {
      const m = state.messages.get(ev.id)
      if (m) m.project = ev.project || null
      break
    }
    case 'task.update': {
      const t = state.tasks.get(ev.id)
      if (!t) break
      if (ev.status) {
        t.status = ev.status
        // reopening a task releases the previous owner so anyone can pick it up again
        if (ev.status === 'open') {
          t.owner = null
          t.lease_until = null
          t.heartbeat = null
          t.closed = null
        }
      }
      if (ev.note) addNote(t, ev.note)
      if (ev.status === 'done' || ev.status === 'failed') {
        t.closed = ev.ts
        t.lease_until = null
        t.result = ev.result || ev.note || t.result || ''
      }
      t.updated = ev.ts
      break
    }
  }
}

function loadEvents() {
  if (!fs.existsSync(EVENT_FILE)) return
  for (const line of fs.readFileSync(EVENT_FILE, 'utf8').split('\n')) {
    if (!line.trim()) continue
    try { fold(JSON.parse(line)) } catch { /* skip corrupt lines */ }
  }
}

function isFor(msg, agent) {
  if (msg.to === agent) return true
  if (msg.to === '*' || msg.to === 'all') return msg.from !== agent
  return false
}

function inboxOf(agent, { unreadOnly = true, limit = 50, taskId = null, project = null } = {}) {
  const list = []
  for (const m of state.messages.values()) {
    if (!isFor(m, agent)) continue
    if (taskId && m.task_id !== taskId) continue
    if (project && !inProject(m, project)) continue
    if (unreadOnly && m.ackedBy.has(agent)) continue
    list.push(m)
  }
  list.sort((a, b) => (a.ts < b.ts ? -1 : a.ts > b.ts ? 1 : 0))
  return list.slice(-limit).map(m => ({
    id: m.id, ts: m.ts, from: m.from, to: m.to, kind: m.kind || 'message',
    subject: m.subject || '', body: m.body || '', task_id: m.task_id || null,
    project: m.project || null, reply_to: m.reply_to || null
  }))
}

// Full conversation of one task, regardless of sender/recipient, in time order.
function threadOf(taskId, limit = 200) {
  const list = [...state.messages.values()].filter(m => m.task_id === taskId)
  list.sort((a, b) => (a.ts < b.ts ? -1 : a.ts > b.ts ? 1 : 0))
  return list.slice(-limit).map(m => ({
    id: m.id, ts: m.ts, from: m.from, to: m.to, kind: m.kind || 'message',
    subject: m.subject || '', body: m.body || '', task_id: m.task_id,
    project: m.project || null, reply_to: m.reply_to || null, acked_by: [...m.ackedBy]
  }))
}

function findProject(ref) {
  if (!ref) return null
  return state.projects.get(ref) || [...state.projects.values()].find(p => p.name === ref) || null
}

// Project membership: both id and name are accepted. A project flagged as legacy
// absorbs every task/message that has no project label yet.
const inProject = (x, p) => x.project === p.id || x.project === p.name || (p.legacy && !x.project)

// Number of messages in each task's dedicated inbox.
function withCounts(tasks) {
  const counts = new Map()
  for (const m of state.messages.values()) {
    if (!m.task_id) continue
    counts.set(m.task_id, (counts.get(m.task_id) || 0) + 1)
  }
  return tasks.map(t => ({ ...t, messages: counts.get(t.id) || 0 }))
}

function projectSummary(p) {
  const tasks = [...state.tasks.values()].filter(t => inProject(t, p))
  const messages = [...state.messages.values()].filter(m => inProject(m, p))
  const participants = new Set()
  for (const t of tasks) for (const n of [t.owner, t.requester, t.agent]) if (n) participants.add(n)
  for (const m of messages) {
    if (m.from) participants.add(m.from)
    if (m.to && m.to !== '*' && m.to !== 'all') participants.add(m.to)
  }
  const by = st => tasks.filter(t => t.status === st).length
  const times = [...tasks.map(t => t.updated), ...messages.map(m => m.ts), p.updated]
    .filter(Boolean).sort()
  return {
    id: p.id, name: p.name, owner: p.owner, status: p.status, legacy: p.legacy,
    rounds: p.rounds, note: p.note || '',
    tasks: {
      total: tasks.length, open: by('open'), claimed: by('claimed'),
      done: by('done'), failed: by('failed'), blocked: by('blocked')
    },
    messages: messages.length,
    participants: [...participants].sort(),
    last_activity: times[times.length - 1] || p.created,
    created: p.created, updated: p.updated
  }
}

function projectDetail(p, limit = 20) {
  const tasks = [...state.tasks.values()].filter(t => inProject(t, p))
  const messages = [...state.messages.values()].filter(m => inProject(m, p))
    .sort((a, b) => (a.ts < b.ts ? -1 : a.ts > b.ts ? 1 : 0))
  return {
    ...projectSummary(p),
    tasks_detail: withCounts(tasks),
    messages_recent: messages.slice(-limit).map(m => ({
      id: m.id, ts: m.ts, from: m.from, to: m.to, kind: m.kind || 'message',
      subject: m.subject || '', task_id: m.task_id || null, project: m.project || null
    })),
    round_log: p.round_log || []
  }
}

function status() {
  const agents = [...state.agents.values()].map(a => ({
    name: a.name, role: a.role || '', client: a.client || '',
    project: a.project || null,
    last_seen: a.last_seen, unread: inboxOf(a.name, { unreadOnly: true, limit: 9999 }).length
  }))
  const tasks = withCounts([...state.tasks.values()])
  return {
    ok: true, proto: PROTO, ts: now(),
    agents,
    tasks,
    stats: {
      agents: agents.length,
      messages: state.messages.size,
      projects: state.projects.size,
      open_tasks: tasks.filter(t => t.status === 'open').length,
      claimed_tasks: tasks.filter(t => t.status === 'claimed').length,
      done_tasks: tasks.filter(t => t.status === 'done').length
    }
  }
}

function notifyWaiters(msg) {
  for (const w of [...waiters]) {
    if (!isFor(msg, w.agent)) continue
    clearTimeout(w.timer)
    waiters.delete(w)
    const messages = inboxOf(w.agent, w.opts)
    w.resolve({ ok: true, count: messages.length, messages })
  }
}

function readJson(req) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let size = 0
    req.on('data', c => {
      size += c.length
      if (size > MAX_BODY) {
        req.destroy()
        reject(new Error(`request body larger than ${MAX_BODY} bytes`))
        return
      }
      chunks.push(c)
    })
    req.on('end', () => {
      const buf = Buffer.concat(chunks).toString('utf8')
      if (!buf) return resolve({})
      try { resolve(JSON.parse(buf)) } catch { reject(new Error('invalid JSON body')) }
    })
    req.on('error', reject)
  })
}

function send(res, code, obj) {
  const body = JSON.stringify(obj)
  res.writeHead(code, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body)
  })
  res.end(body)
}

function touch(name, patch = {}) {
  if (!state.agents.has(name)) appendEvent({ ev: 'register', ts: now(), name, patch })
  else state.agents.get(name).last_seen = now()
}

const routes = {
  '/status': () => status(),

  '/register': (b) => {
    if (!b.name || typeof b.name !== 'string') throw new Error('missing name')
    const patch = { role: b.role || '', client: b.client || '', caps: b.caps || '' }
    if (b.project !== undefined) patch.project = b.project || null
    appendEvent({ ev: 'register', ts: now(), name: b.name, patch })
    return { ok: true, agent: state.agents.get(b.name) }
  },

  '/send': (b) => {
    if (!b.from || !b.to) throw new Error('missing from / to')
    if (b.project && !findProject(b.project)) throw new Error(`project ${b.project} not found`)
    touch(b.from)
    // Idempotency: the same from + client_msg_id returns the original message.
    if (b.client_msg_id) {
      const oldId = state.clientIds.get(`${b.from}|${b.client_msg_id}`)
      if (oldId && state.messages.has(oldId)) {
        const old = state.messages.get(oldId)
        return { ok: true, id: old.id, ts: old.ts, project: old.project || null, duplicate: true }
      }
    }
    const project = b.project
      ? findProject(b.project)?.id || null
      : state.agents.get(b.from)?.project || null
    const ev = {
      ev: 'msg', id: newMsgId(), ts: now(),
      from: b.from, to: b.to, kind: b.kind || 'message',
      subject: b.subject || '', body: b.body || '',
      task_id: b.task_id || null, project,
      reply_to: b.reply_to || null,
      client_msg_id: b.client_msg_id || null
    }
    appendEvent(ev)
    notifyWaiters(state.messages.get(ev.id))
    return { ok: true, id: ev.id, ts: ev.ts, project }
  },

  '/inbox': (b) => {
    if (!b.agent) throw new Error('missing agent')
    const project = b.project ? findProject(b.project) : null
    if (b.project && !project) throw new Error(`project ${b.project} not found`)
    touch(b.agent)
    const messages = inboxOf(b.agent, {
      unreadOnly: b.unread_only !== false, limit: Number(b.limit) || 50,
      taskId: b.task_id || null, project
    })
    return {
      ok: true, agent: b.agent, task_id: b.task_id || null,
      project: project ? project.id : null, count: messages.length, messages
    }
  },

  '/ack': (b) => {
    if (!b.agent || !Array.isArray(b.ids)) throw new Error('missing agent / ids')
    let acked = 0
    for (const id of b.ids) {
      const m = state.messages.get(id)
      if (!m || m.ackedBy.has(b.agent)) continue
      appendEvent({ ev: 'ack', ts: now(), id, by: b.agent })
      acked++
    }
    return { ok: true, acked }
  },

  '/wait': async (b) => {
    if (!b.agent) throw new Error('missing agent')
    const project = b.project ? findProject(b.project) : null
    if (b.project && !project) throw new Error(`project ${b.project} not found`)
    const opts = {
      unreadOnly: true, limit: Number(b.limit) || 20,
      taskId: b.task_id || null, project
    }
    const existing = inboxOf(b.agent, opts)
    if (existing.length) return { ok: true, count: existing.length, messages: existing }
    const seconds = Math.min(Math.max(Number(b.seconds) || 25, 1), 55)
    return new Promise(resolve => {
      const w = { agent: b.agent, opts, resolve }
      w.timer = setTimeout(() => {
        waiters.delete(w)
        resolve({ ok: true, count: 0, messages: [], timeout: true })
      }, seconds * 1000)
      waiters.add(w)
    })
  },

  '/tasks/create': (b) => {
    if (!b.title) throw new Error('missing title')
    if (b.project && !findProject(b.project)) throw new Error(`project ${b.project} not found`)
    const id = `t-${++taskSeq}`
    const project = b.project
      ? findProject(b.project)?.id || null
      : state.agents.get(b.from)?.project || null
    appendEvent({
      ev: 'task.create', ts: now(), id, title: b.title, detail: b.detail || '',
      owner: b.owner || null, deps: b.deps || [],
      agent: b.agent || b.owner || null, priority: Number(b.priority) || 0,
      batch: b.batch || null, project,
      requester: b.requester || b.from || null,
      max_attempts: Number(b.max_attempts) || 3
    })
    if (b.from) touch(b.from)
    return { ok: true, task: state.tasks.get(id) }
  },

  '/tasks/claim': (b) => {
    if (!b.agent) throw new Error('missing agent')
    const ready = t => (t.deps || []).every(d => state.tasks.get(d)?.status === 'done')
    const claimable = t => !t.agent || t.agent === b.agent
    let t
    if (b.task_id) {
      t = state.tasks.get(b.task_id)
      if (!t) throw new Error(`task ${b.task_id} not found`)
      if (t.agent && t.agent !== b.agent) throw new Error(`task ${t.id} is pinned to ${t.agent}`)
    } else {
      t = [...state.tasks.values()]
        .filter(x => x.status === 'open' && ready(x) && claimable(x))
        .sort((x, y) => (y.priority || 0) - (x.priority || 0) ||
          String(x.created).localeCompare(String(y.created)))[0]
    }
    if (!t) throw new Error('no task available to claim')
    if (t.status !== 'open') throw new Error(`task ${t.id} is already ${t.status} (${t.owner || 'nobody'})`)
    if (!ready(t)) throw new Error(`task ${t.id} still has unfinished dependencies`)
    const leaseUntil = new Date(Date.now() + Number(b.lease || LEASE_DEFAULT) * 1000).toISOString()
    appendEvent({ ev: 'task.claim', ts: now(), id: t.id, by: b.agent, lease_until: leaseUntil })
    touch(b.agent)
    return { ok: true, task: state.tasks.get(t.id) }
  },

  '/tasks/heartbeat': (b) => {
    if (!b.task_id || !b.agent) throw new Error('missing task_id / agent')
    const t = state.tasks.get(b.task_id)
    if (!t) throw new Error(`task ${b.task_id} not found`)
    if (t.status !== 'claimed') throw new Error(`task ${t.id} is ${t.status}, nothing to heartbeat`)
    if (t.owner !== b.agent) throw new Error(`task ${t.id} is owned by ${t.owner || 'nobody'}, not ${b.agent}`)
    const leaseUntil = new Date(Date.now() + Number(b.extend || LEASE_DEFAULT) * 1000).toISOString()
    appendEvent({ ev: 'task.heartbeat', ts: now(), id: t.id, by: b.agent, lease_until: leaseUntil })
    touch(b.agent)
    return { ok: true, task: state.tasks.get(t.id) }
  },

  // Put a stuck task back on the board (orchestrator / admin only).
  '/tasks/reclaim': (b) => {
    if (!b.task_id) throw new Error('missing task_id')
    const t = state.tasks.get(b.task_id)
    if (!t) throw new Error(`task ${b.task_id} not found`)
    if (t.status !== 'claimed') throw new Error(`task ${t.id} is ${t.status}, nothing to reclaim`)
    appendEvent({ ev: 'task.reclaim', ts: now(), id: t.id, by: b.by || 'orchestrator', reason: b.reason || 'lease expired' })
    return { ok: true, task: state.tasks.get(t.id) }
  },

  // Manual assignment (fix-up / handoff), does not increase the attempt counter.
  '/tasks/assign': (b) => {
    if (!b.task_id || !b.agent) throw new Error('missing task_id / agent')
    const t = state.tasks.get(b.task_id)
    if (!t) throw new Error(`task ${b.task_id} not found`)
    if (t.status === 'done' || t.status === 'failed') throw new Error(`task ${t.id} is already ${t.status}`)
    const leaseUntil = new Date(Date.now() + Number(b.lease || LEASE_DEFAULT) * 1000).toISOString()
    appendEvent({
      ev: 'task.assign', ts: now(), id: t.id, by: b.by || 'admin',
      agent: b.agent, lease_until: leaseUntil, note: b.note || ''
    })
    touch(b.agent)
    return { ok: true, task: state.tasks.get(t.id) }
  },

  '/tasks/update': (b) => {
    if (!b.task_id) throw new Error('missing task_id')
    if (!state.tasks.has(b.task_id)) throw new Error(`task ${b.task_id} not found`)
    if (b.status && !STATUSES.has(b.status)) throw new Error(`invalid status ${b.status}`)
    appendEvent({
      ev: 'task.update', ts: now(), id: b.task_id,
      status: b.status || '', note: b.note || '', result: b.result || ''
    })
    if (b.agent) touch(b.agent)
    return { ok: true, task: state.tasks.get(b.task_id) }
  },

  '/tasks/list': (b) => {
    let tasks = [...state.tasks.values()]
    if (b.status) tasks = tasks.filter(t => t.status === b.status)
    if (b.batch) tasks = tasks.filter(t => t.batch === b.batch)
    if (b.project) {
      const p = findProject(b.project)
      if (!p) throw new Error(`project ${b.project} not found`)
      tasks = tasks.filter(t => inProject(t, p))
    }
    return { ok: true, count: tasks.length, tasks: withCounts(tasks) }
  },

  // Dedicated per-task inbox: every message carrying this task_id.
  '/tasks/thread': (b) => {
    if (!b.task_id) throw new Error('missing task_id')
    if (!state.tasks.has(b.task_id)) throw new Error(`task ${b.task_id} not found`)
    const messages = threadOf(b.task_id, Number(b.limit) || 200)
    return { ok: true, task_id: b.task_id, count: messages.length, messages }
  },

  // ---------- projects & rounds ----------
  '/projects/create': (b) => {
    if (!b.name) throw new Error('missing name')
    if ([...state.projects.values()].some(p => p.name === b.name)) {
      throw new Error(`project name "${b.name}" already exists`)
    }
    const id = `p-${++projectSeq}`
    appendEvent({
      ev: 'project.create', ts: now(), id, name: b.name,
      owner: b.owner || b.from || null,
      rounds: Number(b.rounds) || 0, legacy: !!b.legacy, note: b.note || ''
    })
    if (b.from) touch(b.from)
    return { ok: true, project: projectSummary(state.projects.get(id)) }
  },

  '/projects/list': (b) => {
    let list = [...state.projects.values()]
    if (b.status) list = list.filter(p => p.status === b.status)
    list.sort((a, b) => String(a.created).localeCompare(String(b.created)))
    return { ok: true, count: list.length, projects: list.map(projectSummary) }
  },

  '/projects/show': (b) => {
    const ref = b.project || b.id || b.name
    const p = findProject(ref)
    if (!p) throw new Error(`project ${ref} not found`)
    return { ok: true, project: projectDetail(p, Number(b.limit) || 20) }
  },

  '/projects/round': (b) => {
    const ref = b.project || b.id || b.name
    const p = findProject(ref)
    if (!p) throw new Error(`project ${ref} not found`)
    appendEvent({
      ev: 'project.round', ts: now(), id: p.id, by: b.by || null,
      note: b.note || '', rounds: b.set === undefined || b.set === null ? null : Number(b.set)
    })
    return { ok: true, project: projectSummary(state.projects.get(p.id)) }
  },

  '/projects/join': (b) => {
    if (!b.agent) throw new Error('missing agent')
    const ref = b.project || b.id || b.name
    const p = findProject(ref)
    if (!p) throw new Error(`project ${ref} not found`)
    appendEvent({ ev: 'agent.project', ts: now(), name: b.agent, project: p.id })
    touch(b.agent)
    return { ok: true, agent: b.agent, project: projectSummary(p) }
  },

  '/projects/update': (b) => {
    const ref = b.project || b.id || b.name
    const p = findProject(ref)
    if (!p) throw new Error(`project ${ref} not found`)
    appendEvent({
      ev: 'project.update', ts: now(), id: p.id,
      status: b.status || '', name: b.new_name || '', note: b.note || ''
    })
    return { ok: true, project: projectSummary(state.projects.get(p.id)) }
  },

  // Move tasks (optionally their messages) from one project to another.
  '/projects/move': (b) => {
    const from = findProject(b.source || b.from)
    const to = findProject(b.target || b.to)
    if (!from) throw new Error(`source project ${b.source || b.from} not found`)
    if (!to) throw new Error(`target project ${b.target || b.to} not found`)
    if (from.id === to.id) throw new Error('source and target are the same project')

    const ids = Array.isArray(b.ids) && b.ids.length ? new Set(b.ids) : null
    const picked = [...state.tasks.values()]
      .filter(t => inProject(t, from))
      .filter(t => !ids || ids.has(t.id))
    if (!picked.length) throw new Error('no matching task in the source project')

    let movedTasks = 0
    for (const t of picked) {
      if (t.project === to.id) continue
      appendEvent({ ev: 'task.project', ts: now(), id: t.id, project: to.id, by: b.by || 'admin' })
      movedTasks++
    }

    let movedMessages = 0
    if (b.with_messages) {
      const taskIds = new Set(picked.map(t => t.id))
      for (const m of state.messages.values()) {
        if (!m.task_id || !taskIds.has(m.task_id) || m.project === to.id) continue
        appendEvent({ ev: 'msg.project', ts: now(), id: m.id, project: to.id, by: b.by || 'admin' })
        movedMessages++
      }
    }

    return {
      ok: true, moved_tasks: movedTasks, moved_messages: movedMessages,
      from: projectSummary(state.projects.get(from.id)),
      to: projectSummary(state.projects.get(to.id))
    }
  },

  '/shutdown': (b, req) => {
    // Without a token, only local callers may stop the daemon.
    if (!TOKEN && !isLoopback(req)) throw new Error('shutdown without a token is only allowed from localhost')
    setTimeout(() => process.exit(0), 50)
    return { ok: true, bye: true }
  }
}

function safeEqual(a, b) {
  const x = Buffer.from(String(a))
  const y = Buffer.from(String(b))
  if (x.length !== y.length) return false
  return crypto.timingSafeEqual(x, y)
}

function authorized(req) {
  if (!TOKEN) return true
  if (safeEqual(req.headers['x-bus-token'] || '', TOKEN)) return true
  const auth = String(req.headers.authorization || '')
  return auth.toLowerCase().startsWith('bearer ') && safeEqual(auth.slice(7).trim(), TOKEN)
}

function isLoopback(req) {
  const addr = (req.socket && req.socket.remoteAddress) || ''
  return addr === '127.0.0.1' || addr === '::1' || addr === '::ffff:127.0.0.1'
}

const OPEN_PATHS = new Set(['/health', '/hello'])

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`)
  try {
    if (!OPEN_PATHS.has(url.pathname) && !authorized(req)) {
      return send(res, 401, {
        ok: false, error: 'unauthorized', proto: PROTO,
        hint: 'send x-bus-token or Authorization: Bearer <token>'
      })
    }
    if (req.method === 'GET') {
      if (url.pathname === '/health') return send(res, 200, { ok: true, pid: process.pid, uptime: process.uptime() })
      if (url.pathname === '/hello') {
        return send(res, 200, {
          ok: true, proto: PROTO, service: 'agent-bus', version: VERSION,
          auth_required: !!TOKEN, server_time: now(),
          listen: { host: HOST, port: PORT },
          stats: {
            agents: state.agents.size, tasks: state.tasks.size,
            messages: state.messages.size, projects: state.projects.size
          }
        })
      }
      if (url.pathname === '/status') return send(res, 200, status())
      return send(res, 404, { error: 'not found' })
    }
    if (req.method !== 'POST') return send(res, 405, { error: 'method not allowed' })
    const handler = routes[url.pathname]
    if (!handler) return send(res, 404, { error: `unknown endpoint ${url.pathname}` })
    const body = await readJson(req)
    send(res, 200, await handler(body, req))
  } catch (e) {
    send(res, 400, { ok: false, error: String((e && e.message) || e), proto: PROTO })
  }
})

loadEvents()
server.listen(PORT, HOST, () => {
  process.stderr.write(
    `[busd] listening on http://${HOST}:${PORT}  data=${DATA}  proto=${PROTO}  auth=${TOKEN ? 'token' : 'off'}\n`
  )
})

process.on('SIGTERM', () => process.exit(0))
process.on('SIGINT', () => process.exit(0))
