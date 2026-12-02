#!/usr/bin/env node
// orchestrator.mjs — L2 task orchestrator.
// It does four things only: dispatch by dependency, reclaim expired leases,
// retry after failure, and summarise finished batches.
// All state lives in busd; this process only remembers which batches were already
// reported, so it can be restarted at any time.
//
// Usage:
//   node orchestrator.mjs            run forever
//   node orchestrator.mjs --once     run a single tick (good for a cron job)
//   node orchestrator.mjs --dry-run  log the decisions without executing them
//
// Environment:
//   BUS_URL / BUS_PORT / BUS_HOST
//   ORCH_INTERVAL      seconds between ticks, default 10
//   ORCH_LEASE         lease granted on dispatch, seconds, default 900
//   ORCH_MAX_ATTEMPTS  default max attempts, default 3
//   ORCH_ACTIVE_WINDOW seconds without activity before an agent counts as away, default 1800
//   ORCH_MAX_PER_AGENT max concurrent tasks per agent, default 1
//   ORCH_BLOCKLIST     comma separated agents that never get auto-dispatched work, default empty
//   ORCH_REPORT_TO     fallback recipient for reports, default admin

import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const DATA = process.env.BUS_DATA || path.join(HERE, 'data')
const BASE = (process.env.BUS_URL ||
  `http://${process.env.BUS_HOST || '127.0.0.1'}:${process.env.BUS_PORT || 7823}`).replace(/\/+$/, '')
const TOKEN = process.env.BUS_TOKEN || ''

function headers() {
  const h = { 'content-type': 'application/json' }
  if (TOKEN) h['x-bus-token'] = TOKEN
  return h
}

const INTERVAL = Number(process.env.ORCH_INTERVAL || 10)
const LEASE = Number(process.env.ORCH_LEASE || 900)
const MAX_ATTEMPTS = Number(process.env.ORCH_MAX_ATTEMPTS || 3)
const ACTIVE_WINDOW = Number(process.env.ORCH_ACTIVE_WINDOW || 1800)
const MAX_PER_AGENT = Number(process.env.ORCH_MAX_PER_AGENT || 1)
const BLOCKLIST = String(process.env.ORCH_BLOCKLIST || '').split(',').map(s => s.trim()).filter(Boolean)
const REPORT_TO = process.env.ORCH_REPORT_TO || 'admin'

const SELF = 'orchestrator'
const STARTED_AT = Date.now()   // leases older than this are left alone after a restart
const skipLogged = new Set()    // log each startup skip only once
const STATE_FILE = path.join(DATA, 'orchestrator.json')
const LOG_FILE = path.join(DATA, 'orchestrator.log')
const PID_FILE = path.join(DATA, 'orchestrator.pid')

const oneShot = process.argv.includes('--once')
const dryRun = process.argv.includes('--dry-run')
const TERMINAL = new Set(['done', 'failed', 'blocked'])

fs.mkdirSync(DATA, { recursive: true })

function log(msg) {
  const line = `[${new Date().toISOString()}] ${msg}`
  process.stderr.write(line + '\n')
  try { fs.appendFileSync(LOG_FILE, line + '\n', 'utf8') } catch { /* logging must never break scheduling */ }
}

async function api(route, payload = {}) {
  const r = await fetch(BASE + route, {
    method: 'POST',
    headers: headers(),
    body: JSON.stringify(payload)
  })
  const j = await r.json()
  if (!r.ok || j.error) throw new Error(j.error || `HTTP ${r.status}`)
  return j
}

async function status() {
  const r = await fetch(`${BASE}/status`, { headers: headers() })
  if (!r.ok) throw new Error(`bus unavailable, HTTP ${r.status}`)
  return r.json()
}

function loadState() {
  try { return JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')) } catch { return { reported: {} } }
}
function saveState(s) {
  try { fs.writeFileSync(STATE_FILE, JSON.stringify(s, null, 2), 'utf8') } catch { /* ignore */ }
}

const ready = (t, byId) => (t.deps || []).every(d => byId.get(d)?.status === 'done')

function chooseAgent(t, s, load) {
  const byName = new Map(s.agents.map(a => [a.name, a]))
  // A pinned task only goes to the named agent, ignoring blocklist and activity window.
  if (t.agent) return byName.get(t.agent) || null

  const now = Date.now()
  const usable = a =>
    a.name !== SELF && a.client !== 'orchestrator' &&
    !BLOCKLIST.includes(a.name) &&
    a.last_seen && now - Date.parse(a.last_seen) < ACTIVE_WINDOW * 1000 &&
    (load.get(a.name) || 0) < MAX_PER_AGENT

  const doneCount = new Map()
  for (const x of s.tasks) {
    if (x.status === 'done' && x.owner) doneCount.set(x.owner, (doneCount.get(x.owner) || 0) + 1)
  }
  const rank = (a, b) =>
    (load.get(a.name) || 0) - (load.get(b.name) || 0) ||
    (doneCount.get(b.name) || 0) - (doneCount.get(a.name) || 0) ||
    Date.parse(b.last_seen) - Date.parse(a.last_seen)

  // Four tiers: avoid the agent that timed out last time and the requester first,
  // then fall back to plain load / reputation ranking.
  const tiers = [
    a => a.name !== t.last_owner && a.name !== t.requester,
    a => a.name !== t.last_owner,
    a => a.name !== t.requester,
    () => true
  ]
  for (const ok of tiers) {
    const cands = s.agents.filter(a => usable(a) && ok(a)).sort(rank)
    if (cands.length) return cands[0]
  }
  return null
}

function taskBrief(t) {
  const lines = [`Goal: ${t.title}`]
  if (t.detail) lines.push('', t.detail)
  lines.push('', `Task id: ${t.id}`)
  lines.push(`Finish with: node bus.mjs task.update --id ${t.id} --status done --note "<result>"`)
  lines.push(`If it takes longer than ${Math.round(LEASE / 60)} minutes, run \`node bus.mjs heartbeat --agent <your name> --id ${t.id}\` every 10 minutes, otherwise the task is reclaimed.`)
  return lines.join('\n')
}

async function reclaimExpired(s) {
  const now = Date.now()
  const expired = s.tasks.filter(t =>
    t.status === 'claimed' && t.lease_until && Date.parse(t.lease_until) < now
  )
  let reclaimed = 0
  for (const t of expired) {
    const hb = t.heartbeat ? Date.parse(t.heartbeat) : 0
    // Leases that expired while this orchestrator was down are left untouched so we
    // never steal work another machine may still be doing.
    if (hb < STARTED_AT && process.env.ORCH_RECLAIM_ON_START !== '1') {
      if (!skipLogged.has(t.id)) {
        skipLogged.add(t.id)
        log(`skip ${t.id}: claimed before this start, left as is (set ORCH_RECLAIM_ON_START=1 to clean up)`)
      }
      continue
    }
    const attempts = t.attempts || 0
    const max = t.max_attempts || MAX_ATTEMPTS
    if (attempts >= max) {
      log(`give up ${t.id}: lease expired ${attempts}/${max} times, last owner ${t.owner || '-'}`)
      if (!dryRun) {
        await api('/tasks/update', {
          task_id: t.id, status: 'failed', agent: SELF,
          note: `lease expired ${attempts} times, orchestrator stopped retrying (last owner ${t.owner || '-'})`
        })
        await notify(t, 'failed', attempts, max)
      }
      continue
    }
    reclaimed++
    log(`reclaim ${t.id}: lease of ${t.owner || '-'} expired (attempt ${attempts}/${max}), back on the board`)
    if (dryRun) continue
    await api('/tasks/reclaim', { task_id: t.id, by: SELF, reason: `lease expired, reclaim ${attempts}/${max}` })
    await api('/send', {
      from: SELF, to: t.owner || REPORT_TO, kind: 'message', task_id: t.id,
      subject: `lease expired, task ${t.id} was taken back`,
      body: `Task ${t.id} "${t.title}" ran past its lease without a heartbeat and is back on the board.\n` +
        `If you are still working on it, run \`node bus.mjs heartbeat --agent ${t.owner || '<you>'} --id ${t.id}\` now.`
    }).catch(() => {})
  }
  return reclaimed
}

async function notify(t, status, attempts, max) {
  const to = t.requester || REPORT_TO
  const body = [
    `Task ${t.id} "${t.title}" is ${status}`,
    `Owner: ${t.owner || '-'}`,
    `Attempts: ${attempts}/${max}`,
    t.note ? `Notes:\n${t.note}` : ''
  ].filter(Boolean).join('\n')
  await api('/send', {
    from: SELF, to, kind: 'report', task_id: t.id, project: t.project || null,
    subject: `task ${t.id} ${status}`, body
  }).catch(() => {})
}

async function dispatch(s) {
  const byId = new Map(s.tasks.map(t => [t.id, t]))
  const load = new Map()
  for (const t of s.tasks) {
    if (t.status === 'claimed' && t.owner) {
      load.set(t.owner, (load.get(t.owner) || 0) + 1)
    }
  }
  const open = s.tasks
    .filter(t => t.status === 'open' && ready(t, byId))
    .sort((a, b) => (b.priority || 0) - (a.priority || 0) ||
      String(a.created).localeCompare(String(b.created)))

  let sent = 0
  for (const t of open) {
    const pick = chooseAgent(t, s, load)
    if (!pick) {
      log(`waiting ${t.id} "${t.title}": no agent available (blocklist ${BLOCKLIST.join(',') || 'empty'})`)
      continue
    }
    log(`dispatch ${t.id} "${t.title}" -> ${pick.name}${t.agent ? ' (pinned)' : ''}`)
    if (dryRun) continue
    try {
      await api('/tasks/claim', { agent: pick.name, task_id: t.id, lease: LEASE })
      await api('/send', {
        from: SELF, to: pick.name, kind: 'task', task_id: t.id,
        project: t.project || null,
        subject: `task ${t.id}: ${t.title}`,
        body: taskBrief(t)
      })
      load.set(pick.name, (load.get(pick.name) || 0) + 1)
      sent++
    } catch (e) {
      log(`dispatch failed ${t.id} -> ${pick.name}: ${(e && e.message) || e}`)
    }
  }
  return sent
}

async function aggregate(s) {
  const state = loadState()
  const batches = new Map()
  for (const t of s.tasks) {
    if (!t.batch) continue
    if (!batches.has(t.batch)) batches.set(t.batch, [])
    batches.get(t.batch).push(t)
  }
  let reported = 0
  for (const [batch, list] of batches) {
    if (!list.every(t => TERMINAL.has(t.status))) continue
    // Batches that closed before this start are not reported again (set ORCH_REPORT_ON_START=1 to resend).
    const latest = Math.max(...list.map(t => Date.parse(t.updated || t.created || 0)))
    if (latest < STARTED_AT && process.env.ORCH_REPORT_ON_START !== '1') continue
    const key = `${batch}|${list.map(t => t.id).sort().join(',')}`
    if (state.reported[key]) continue
    const counts = list.reduce((m, t) => (m[t.status] = (m[t.status] || 0) + 1, m), {})
    const head = `Batch "${batch}" closed: ${list.length} task(s) (` +
      `${Object.entries(counts).map(([k, v]) => `${k} ${v}`).join(', ')})`
    const lines = list
      .slice()
      .sort((a, b) => String(a.id).localeCompare(String(b.id)))
      .map(t => `- [${t.status}] ${t.id} ${t.title} — ${t.owner || '-'}${t.note ? `: ${t.note.split('\n').slice(-1)[0]}` : ''}`)
    const to = list.map(t => t.requester).filter(Boolean).sort((a, b) => a.localeCompare(b))[0] || REPORT_TO
    log(`summary for batch ${batch} -> ${to} (${list.length} tasks)`)
    if (!dryRun) {
      await api('/send', {
        from: SELF, to, kind: 'report',
        subject: `Batch ${batch} closed (${list.length} tasks)`,
        body: [head, '', ...lines].join('\n')
      })
      state.reported[key] = new Date().toISOString()
      saveState(state)
    }
    reported++
  }
  return reported
}

async function tick() {
  const s = await status()
  const reclaimed = await reclaimExpired(s)
  const after = reclaimed ? await status() : s
  const sent = await dispatch(after)
  const summarized = await aggregate(reclaimed ? await status() : after)
  log(`tick done: reclaimed ${reclaimed}, dispatched ${sent}, summaries ${summarized}, tasks ${after.tasks.length}`)
}

async function main() {
  try { fs.writeFileSync(PID_FILE, String(process.pid), 'utf8') } catch { /* ignore */ }
  process.on('exit', () => { try { fs.rmSync(PID_FILE, { force: true }) } catch { /* ignore */ } })
  await api('/register', { name: SELF, role: 'scheduler', client: 'orchestrator' }).catch(() => {})
  log(`orchestrator started: ${BASE} interval ${INTERVAL}s lease ${LEASE}s blocklist [${BLOCKLIST.join(',') || 'empty'}]${dryRun ? ' DRY-RUN' : ''}`)
  log('startup guard: leases and batches older than this start are neither reclaimed nor reported')
  if (oneShot) {
    try { await tick() } catch (e) { log(`tick failed: ${(e && e.message) || e}`); process.exitCode = 1 }
    return
  }
  let stopped = false
  const stop = () => { stopped = true; log('orchestrator exiting'); process.exit(0) }
  process.on('SIGTERM', stop)
  process.on('SIGINT', stop)
  while (!stopped) {
    try { await tick() } catch (e) { log(`tick failed: ${(e && e.message) || e}`) }
    await new Promise(r => setTimeout(r, INTERVAL * 1000))
  }
}

main()
