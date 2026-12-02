#!/usr/bin/env node
// smoke-orch.mjs — end to end test of the L2 orchestrator.
// Own port, own data directory, a running bus is never touched.
// Covers: dependency gating, auto dispatch, pinned agents, blocklist, heartbeat,
// lease reclaim / give up, and the batch closing report.

import { spawn } from 'node:child_process'
import fs from 'node:fs'
import path from 'node:path'
import os from 'node:os'
import { fileURLToPath } from 'node:url'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const PORT = 7800 + Math.floor(Math.random() * 100)
const BASE = `http://127.0.0.1:${PORT}`
const DATA = path.join(os.tmpdir(), `agent-bus-orch-${Date.now()}`)
const NODE = process.execPath

fs.mkdirSync(DATA, { recursive: true })

const sleep = ms => new Promise(r => setTimeout(r, ms))
const results = []
function check(name, ok, extra = '') {
  results.push({ name, ok })
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${extra ? `  (${extra})` : ''}`)
}

async function api(route, payload = {}) {
  const r = await fetch(BASE + route, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(payload)
  })
  const j = await r.json()
  if (!r.ok || j.error) throw new Error(`${route}: ${j.error || r.status}`)
  return j
}

async function getStatus() {
  const r = await fetch(`${BASE}/status`)
  return r.json()
}

async function waitHealth(timeoutMs = 8000) {
  const t0 = Date.now()
  while (Date.now() - t0 < timeoutMs) {
    try { if ((await fetch(`${BASE}/health`)).ok) return true } catch { /* retry */ }
    await sleep(100)
  }
  return false
}

async function waitFor(fn, timeoutMs, label) {
  const t0 = Date.now()
  while (Date.now() - t0 < timeoutMs) {
    try { if (await fn()) return true } catch { /* retry */ }
    await sleep(150)
  }
  console.log(`timeout while waiting for: ${label}`)
  return false
}

const children = []
function start(script, env) {
  const child = spawn(NODE, [path.join(HERE, script)], {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'ignore', 'pipe'],
    windowsHide: true
  })
  child.stderr.on('data', d => process.env.ORCH_VERBOSE && process.stderr.write(d))
  children.push(child)
  return child
}

function cleanup() {
  for (const c of children) { try { c.kill() } catch { /* ignore */ } }
  try { fs.rmSync(DATA, { recursive: true, force: true }) } catch { /* ignore */ }
}

async function main() {
  start('busd.mjs', { BUS_PORT: String(PORT), BUS_DATA: DATA })
  if (!await waitHealth()) throw new Error('busd did not start')
  console.log(`test bus: ${BASE}  data=${DATA}`)

  // 0.3s ticks, 2s leases, 30s activity window, "blocked" agent never auto-dispatched
  const orch = start('orchestrator.mjs', {
    BUS_PORT: String(PORT), BUS_DATA: DATA,
    ORCH_INTERVAL: '0.3', ORCH_LEASE: '2', ORCH_MAX_ATTEMPTS: '3',
    ORCH_ACTIVE_WINDOW: '30', ORCH_MAX_PER_AGENT: '1', ORCH_BLOCKLIST: 'blocked'
  })

  for (const [name, role] of [['lead', 'requester'], ['w1', 'worker'], ['w2', 'worker'],
    ['blocked', 'worker'], ['stallbot', 'worker']]) {
    await api('/register', { name, role, client: 'test' })
  }

  let stop = false
  const worker = async (name, { stall = false } = {}) => {
    const heartbeated = new Set()
    while (!stop) {
      try {
        const s = await getStatus()
        for (const t of s.tasks) {
          if (t.owner !== name || t.status !== 'claimed') continue
          if (stall) continue
          if (!heartbeated.has(t.id)) {
            heartbeated.add(t.id)
            await api('/tasks/heartbeat', { task_id: t.id, agent: name, extend: 30 })
          }
          await sleep(150)
          await api('/tasks/update', { task_id: t.id, status: 'done', note: `done by ${name}`, agent: name })
          console.log(`  ${name} finished ${t.id} "${t.title}"`)
        }
        await api('/inbox', { agent: name, unread_only: true })
      } catch { /* tolerate a bus restart */ }
      await sleep(200)
    }
  }
  const workers = [worker('w1'), worker('w2'), worker('blocked'), worker('stallbot', { stall: true })]

  const mk = (t) => api('/tasks/create', { requester: 'lead', batch: 'demo', ...t })
  const t1 = (await mk({ title: 'step A: dependency root' })).task.id
  const t2 = (await mk({ title: 'step B: depends on A', deps: [t1] })).task.id
  const t3 = (await mk({ title: 'pinned to w2', agent: 'w2' })).task.id
  const t4 = (await mk({ title: 'pinned to blocked agent', agent: 'blocked' })).task.id
  const t5 = (await mk({ title: 'lease reclaim test', agent: 'stallbot', max_attempts: 2 })).task.id
  console.log(`tasks: ${[t1, t2, t3, t4, t5].join(', ')}`)

  const ok = await waitFor(async () => {
    const s = await getStatus()
    return s.tasks.filter(t => [t1, t2, t3, t4, t5].includes(t.id)).every(t => ['done', 'failed'].includes(t.status))
  }, 20000, 'all tasks to reach a terminal state')

  stop = true
  await Promise.all(workers)

  const s = await getStatus()
  const byId = new Map(s.tasks.map(t => [t.id, t]))

  check('all five tasks reached a terminal state', ok)
  check('dependency root done', byId.get(t1)?.status === 'done', byId.get(t1)?.status)
  check('dependent task done', byId.get(t2)?.status === 'done', byId.get(t2)?.status)
  check('pinned agent respected (w2)', byId.get(t3)?.owner === 'w2', byId.get(t3)?.owner)
  check('pinned blocked agent can still run', byId.get(t4)?.owner === 'blocked' && byId.get(t4)?.status === 'done')
  check('stalled task reclaimed then given up', byId.get(t5)?.status === 'failed' && byId.get(t5)?.attempts === 2,
    `status=${byId.get(t5)?.status} attempts=${byId.get(t5)?.attempts}`)
  check('blocklisted agent got no ordinary task', ![t1, t2, t3, t5].some(id => byId.get(id)?.owner === 'blocked'))
  check('orchestrator registered as a system agent', s.agents.some(a => a.name === 'orchestrator' && a.client === 'orchestrator'))

  // event log checks: dependency gating, heartbeat, reclaim
  const events = fs.readFileSync(path.join(DATA, 'events.jsonl'), 'utf8')
    .split('\n').filter(Boolean).map(l => JSON.parse(l))
  const firstClaim = id => events.find(e => e.ev === 'task.claim' && e.id === id)
  const doneAt = id => events.find(e => e.ev === 'task.update' && e.id === id && e.status === 'done')
  const claimB = firstClaim(t2)
  const doneA = doneAt(t1)
  check('B is not claimed before A is done', claimB && doneA && claimB.ts >= doneA.ts,
    claimB && doneA ? `${claimB.ts} >= ${doneA.ts}` : 'missing event')
  check('heartbeat events recorded', events.some(e => e.ev === 'task.heartbeat' && e.id === t1))
  const reclaims = events.filter(e => e.ev === 'task.reclaim' && e.id === t5)
  check('lease reclaimed exactly once', reclaims.length === 1, `reclaim=${reclaims.length}`)

  // batch closing report (needs one more tick)
  await waitFor(async () => {
    const i = await api('/inbox', { agent: 'lead', unread_only: true })
    return i.messages.some(m => m.subject.toLowerCase().includes('batch demo'))
  }, 5000, 'batch summary')
  const inbox = await api('/inbox', { agent: 'lead', unread_only: true })
  const report = inbox.messages.find(m => m.subject.toLowerCase().includes('batch demo'))
  check('batch summary delivered to the requester', !!report)
  if (report) {
    check('summary mentions every task', [t1, t2, t3, t4, t5].every(id => report.body.includes(id)))
  }

  try { await api('/stop') } catch { /* the bus has no such route, that is fine */ }
  try { await fetch(`${BASE}/shutdown`, { method: 'POST' }) } catch { /* ignore */ }
  await sleep(200)
  try { orch.kill() } catch { /* ignore */ }

  const passed = results.filter(r => r.ok).length
  console.log(`\n${passed}/${results.length} passed`)
  return passed === results.length
}

main()
  .then(ok => { cleanup(); process.exit(ok ? 0 : 1) })
  .catch(e => { console.error('test crashed:', e); cleanup(); process.exit(1) })
