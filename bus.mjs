#!/usr/bin/env node
// bus.mjs — agent-bus command line client (for humans and for scripts).
//
//   node bus.mjs start                      start the daemon in the foreground
//   node bus.mjs stop                       stop the daemon
//   node bus.mjs status [--all] [--json]    agents, task board, counters
//   node bus.mjs send --from me --to other --subject hi --body text
//   node bus.mjs inbox --agent me [--all] [--task t-3] [--project p-1]
//   node bus.mjs ack --agent me --ids m-xxx,m-yyy
//   node bus.mjs wait --agent me [--seconds 30] [--task t-3]
//   node bus.mjs thread --id t-3            full conversation of one task
//   node bus.mjs task.create --title "..." --detail "..." [--deps t-1,t-2] [--agent x] [--batch B1] [--priority 5]
//   node bus.mjs task.claim --agent me [--id t-1]
//   node bus.mjs heartbeat --agent me --id t-1 [--extend 600]
//   node bus.mjs task.update --id t-1 --status done --note "..."
//   node bus.mjs task.reclaim --id t-1 [--reason "..."]
//   node bus.mjs task.assign --id t-1 --agent x [--lease 3600]
//   node bus.mjs tasks [--status open] [--batch B1] [--project p-1]
//   node bus.mjs orch [--once] [--dry-run] [--detach]     start the L2 orchestrator
//   node bus.mjs orch.stop                                stop the detached orchestrator
//   node bus.mjs hello                      probe a bus (protocol version / auth needed)
//   node bus.mjs project.create --name alpha [--owner me] [--rounds 0] [--legacy]
//   node bus.mjs project.list | project.show --id p-1 | project.round --id p-1 --note "..."
//   node bus.mjs project.join --agent me --id p-1
//   node bus.mjs project.move --from p-1 --to p-2 [--ids t-1,t-2] [--with-messages]
//
// Remote bus: set BUS_URL=http://192.168.1.20:7823 and BUS_TOKEN=<shared secret>.

import { spawn } from 'node:child_process'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const BASE = (process.env.BUS_URL ||
  `http://${process.env.BUS_HOST || '127.0.0.1'}:${process.env.BUS_PORT || 7823}`).replace(/\/+$/, '')
const TOKEN = process.env.BUS_TOKEN || ''

function headers(json = true) {
  const h = json ? { 'content-type': 'application/json' } : {}
  if (TOKEN) h['x-bus-token'] = TOKEN
  return h
}

const argv = process.argv.slice(2)
const cmd = argv[0]
const flags = {}
for (let i = 1; i < argv.length; i++) {
  if (argv[i].startsWith('--')) {
    const key = argv[i].slice(2)
    const val = argv[i + 1] && !argv[i + 1].startsWith('--') ? argv[++i] : true
    flags[key] = val
  }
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

const print = o => console.log(JSON.stringify(o, null, 2))
const pidFile = path.join(HERE, 'data', 'orchestrator.pid')
const ACTIVE = new Set(['open', 'claimed', 'blocked'])

function usage() {
  console.log([
    'usage: node bus.mjs <command> [--flag value]',
    '',
    '  start | stop | status [--all] [--json] | hello',
    '  send --from A --to B [--subject S] [--body T] [--task t-1] [--project p-1]',
    '  inbox --agent A [--all] [--task t-1] [--project p-1]',
    '  ack --agent A --ids m-1,m-2',
    '  wait --agent A [--seconds 30] [--task t-1]',
    '  thread --id t-1',
    '  task.create --title T [--detail D] [--deps t-1,t-2] [--agent X] [--batch B] [--priority N] [--project p-1]',
    '  task.claim --agent A [--id t-1]   |   heartbeat --agent A --id t-1 [--extend 600]',
    '  task.update --id t-1 --status done|failed|blocked|open|claimed [--note N]',
    '  task.reclaim --id t-1 [--reason R]   |   task.assign --id t-1 --agent X [--lease 900]',
    '  tasks [--status open] [--batch B] [--project p-1]',
    '  project.create --name N [--owner X] [--rounds N] [--legacy]',
    '  project.list | project.show --id p-1 | project.round --id p-1 [--note N] [--set 90]',
    '  project.join --agent A --id p-1 | project.move --from p-1 --to p-2 [--ids t-1] [--with-messages]',
    '  orch [--once] [--dry-run] [--detach] | orch.stop'
  ].join('\n'))
}

try {
  switch (cmd) {
    case 'start': {
      const child = spawn(process.execPath, [path.join(HERE, 'busd.mjs')], {
        stdio: 'inherit', env: process.env
      })
      child.on('error', e => {
        console.error('failed to start busd: ' + ((e && e.message) || e))
        process.exit(1)
      })
      break
    }
    case 'stop': {
      print(await api('/shutdown'))
      break
    }
    case 'status': {
      const r = await fetch(`${BASE}/status`, { headers: headers(false) })
      const s = await r.json()
      if (!r.ok || s.error) throw new Error(s.error || `HTTP ${r.status}`)
      if (flags.json) { print(s); break }
      const rows = s.agents.map(a =>
        `  ${a.name.padEnd(16)}${(a.project ? `@${a.project}` : '').padEnd(10)}` +
        `unread ${String(a.unread).padStart(3)}   last seen ${a.last_seen || '-'}`)
      console.log(`Agents online (${s.agents.length}):\n${rows.join('\n') || '  (none)'}`)
      console.log(`\nStats: ${JSON.stringify(s.stats)}`)
      const counts = s.tasks.reduce((m, t) => (m[t.status] = (m[t.status] || 0) + 1, m), {})
      console.log(`Tasks: ${s.tasks.length} total ` +
        `(${Object.entries(counts).map(([k, v]) => `${k} ${v}`).join(', ') || 'empty'})`)
      const active = s.tasks.filter(t => ACTIVE.has(t.status))
      const pool = flags.all ? s.tasks : active
      const shown = pool.slice(0, flags.all ? pool.length : Number(flags.limit) || 10)
      for (const t of shown) {
        console.log(`  [${t.status}] ${t.id} ${t.title}` +
          `${t.project ? ` @${t.project}` : ''}${t.owner ? ` -> ${t.owner}` : ''}`)
      }
      if (pool.length > shown.length) {
        console.log(`  ... ${pool.length - shown.length} more active task(s), use --all to list everything`)
      }
      break
    }
    case 'hello': {
      const r = await fetch(`${BASE}/hello`, { headers: headers(false) })
      const j = await r.json()
      if (r.status === 401) throw new Error('the remote bus requires a token: set BUS_TOKEN and retry')
      print(j)
      break
    }
    case 'send':
      print(await api('/send', {
        from: flags.from, to: flags.to, subject: flags.subject || '',
        body: flags.body || '', kind: flags.kind || 'message',
        task_id: flags.task_id || flags.task || undefined,
        project: flags.project,
        client_msg_id: flags['client-msg-id'], reply_to: flags['reply-to']
      }))
      break
    case 'inbox':
      print(await api('/inbox', {
        agent: flags.agent, unread_only: !flags.all,
        task_id: flags.task || flags.task_id, project: flags.project
      }))
      break
    case 'ack':
      print(await api('/ack', { agent: flags.agent, ids: String(flags.ids || '').split(',').filter(Boolean) }))
      break
    case 'wait':
      print(await api('/wait', {
        agent: flags.agent, seconds: Number(flags.seconds) || 25,
        task_id: flags.task || flags.task_id, project: flags.project
      }))
      break
    case 'thread':
      print(await api('/tasks/thread', {
        task_id: flags.id || flags.task, limit: Number(flags.limit) || 200
      }))
      break
    case 'task.create':
      print(await api('/tasks/create', {
        title: flags.title, detail: flags.detail, owner: flags.owner, from: flags.from,
        deps: flags.deps ? String(flags.deps).split(',').filter(Boolean) : [],
        agent: flags.agent, priority: Number(flags.priority) || 0, batch: flags.batch,
        project: flags.project,
        requester: flags.requester || flags.from,
        max_attempts: Number(flags['max-attempts']) || 3
      }))
      break
    case 'task.claim':
      print(await api('/tasks/claim', { agent: flags.agent, task_id: flags.id }))
      break
    case 'heartbeat':
      print(await api('/tasks/heartbeat', {
        task_id: flags.id, agent: flags.agent, extend: Number(flags.extend) || 900
      }))
      break
    case 'task.reclaim':
      print(await api('/tasks/reclaim', { task_id: flags.id, by: flags.by || 'cli', reason: flags.reason }))
      break
    case 'task.assign':
      print(await api('/tasks/assign', {
        task_id: flags.id, agent: flags.agent, by: flags.by || 'cli',
        lease: Number(flags.lease) || 900, note: flags.note
      }))
      break
    case 'task.update':
      print(await api('/tasks/update', {
        task_id: flags.id, status: flags.status, note: flags.note, agent: flags.agent
      }))
      break
    case 'tasks':
      print(await api('/tasks/list', { status: flags.status, batch: flags.batch, project: flags.project }))
      break
    case 'project.create':
      print(await api('/projects/create', {
        name: flags.name, owner: flags.owner || flags.from, note: flags.note,
        rounds: Number(flags.rounds) || 0, legacy: !!flags.legacy, from: flags.from
      }))
      break
    case 'project.list':
      print(await api('/projects/list', { status: flags.status }))
      break
    case 'project.show':
      print(await api('/projects/show', {
        project: flags.project || flags.id || flags.name, limit: Number(flags.limit) || 20
      }))
      break
    case 'project.round':
      print(await api('/projects/round', {
        project: flags.project || flags.id || flags.name, note: flags.note,
        by: flags.by || flags.from,
        set: flags.set === undefined || flags.set === true ? undefined : Number(flags.set)
      }))
      break
    case 'project.join':
      print(await api('/projects/join', {
        agent: flags.agent, project: flags.project || flags.id || flags.name
      }))
      break
    case 'project.move':
      print(await api('/projects/move', {
        source: flags.from || flags.source, target: flags.to || flags.target,
        ids: flags.ids ? String(flags.ids).split(',').filter(Boolean) : null,
        with_messages: !!flags['with-messages'], by: flags.by || 'cli'
      }))
      break
    case 'project.update':
      print(await api('/projects/update', {
        project: flags.project || flags.id || flags.name,
        status: flags.status, new_name: flags['new-name'], note: flags.note
      }))
      break
    case 'orch.stop': {
      let pid = 0
      try {
        pid = Number(fs.readFileSync(pidFile, 'utf8').trim())
      } catch {
        throw new Error(`no orchestrator pid file at ${pidFile} (is it running?)`)
      }
      if (!pid) throw new Error('orchestrator pid file is empty')
      try {
        process.kill(pid)
      } catch (e) {
        throw new Error(`cannot stop pid ${pid}: ${(e && e.message) || e}`)
      }
      console.log(`orchestrator ${pid} stopped`)
      break
    }
    case 'orch': {
      const args = [path.join(HERE, 'orchestrator.mjs')]
      if (flags.once) args.push('--once')
      if (flags['dry-run']) args.push('--dry-run')
      if (flags.detach) {
        const child = spawn(process.execPath, args, {
          detached: true, stdio: 'ignore', windowsHide: true, env: process.env
        })
        child.unref()
        console.log(`orchestrator started in background, pid=${child.pid}, log ${path.join(HERE, 'data', 'orchestrator.log')}`)
      } else {
        spawn(process.execPath, args, { stdio: 'inherit', env: process.env })
      }
      break
    }
    default:
      usage()
      process.exitCode = 1
  }
} catch (e) {
  console.error('error: ' + ((e && e.message) || e))
  process.exit(1)
}
