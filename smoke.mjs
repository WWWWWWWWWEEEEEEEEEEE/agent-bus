#!/usr/bin/env node
// smoke.mjs — end to end smoke test: start a daemon, handshake three fake agents over
// real MCP stdio, then exercise messaging, the task board, projects and remote auth.
// It uses its own port and data directory, so a running bus is never touched.

import { spawn, execFileSync } from 'node:child_process'
import path from 'node:path'
import fs from 'node:fs'
import { fileURLToPath } from 'node:url'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const PORT = 7899
const DATA = path.join(HERE, 'data-smoke')
const URL_BASE = `http://127.0.0.1:${PORT}`
const ENV = { ...process.env, BUS_PORT: String(PORT), BUS_DATA: DATA, BUS_TOKEN: 'smoke-token' }

let pass = 0, fail = 0
function check(label, cond, extra = '') {
  if (cond) { pass++; console.log(`  PASS  ${label}`) }
  else { fail++; console.log(`  FAIL  ${label}${extra ? '  -> ' + extra : ''}`) }
}

class Mcp {
  constructor(agent) {
    this.agent = agent
    this.buf = ''
    this.id = 0
    this.pending = new Map()
    this.proc = spawn(process.execPath, [path.join(HERE, 'mcp-bus.mjs')], {
      env: { ...ENV, BUS_AGENT: agent }, stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true
    })
    this.proc.stdout.on('data', d => {
      this.buf += d.toString()
      let i
      while ((i = this.buf.indexOf('\n')) >= 0) {
        const line = this.buf.slice(0, i).trim()
        this.buf = this.buf.slice(i + 1)
        if (!line) continue
        let msg
        try { msg = JSON.parse(line) } catch { continue }
        const p = this.pending.get(msg.id)
        if (!p) continue
        this.pending.delete(msg.id)
        msg.error ? p.reject(new Error(msg.error.message)) : p.resolve(msg.result)
      }
    })
  }
  request(method, params) {
    const id = ++this.id
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject })
      this.proc.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n')
    })
  }
  async init() {
    const r = await this.request('initialize', {
      protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: this.agent, version: '0' }
    })
    this.proc.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n')
    return r
  }
  async tool(name, args = {}) {
    const r = await this.request('tools/call', { name, arguments: args })
    const text = r.content?.[0]?.text ?? ''
    if (r.isError) throw new Error(text)
    return JSON.parse(text)
  }
  close() { try { this.proc.kill() } catch {} }
}

async function waitDaemon() {
  for (let i = 0; i < 60; i++) {
    try { const r = await fetch(`${URL_BASE}/health`); if (r.ok) return true } catch {}
    await new Promise(r => setTimeout(r, 150))
  }
  return false
}

fs.rmSync(DATA, { recursive: true, force: true })

console.log('[1] start the daemon')
const daemon = spawn(process.execPath, [path.join(HERE, 'busd.mjs')], { env: ENV, stdio: 'ignore', windowsHide: true })
check('busd health check', await waitDaemon())

const alpha = new Mcp('alpha')
const bravo = new Mcp('bravo')
const charlie = new Mcp('charlie')

console.log('[2] MCP handshake')
const initAlpha = await alpha.init()
const initBravo = await bravo.init()
await charlie.init()
check('initialize returns a protocol version', initAlpha.protocolVersion === '2024-11-05', JSON.stringify(initAlpha))
check('tools/list returns 17 tools', (await alpha.request('tools/list', {})).tools.length === 17)
const noAuth = await fetch(`${URL_BASE}/status`)
check('request without token is rejected', noAuth.status === 401, String(noAuth.status))
const hello = await (await fetch(`${URL_BASE}/hello`)).json()
check('hello is reachable anonymously', hello.ok && hello.proto === 1 && hello.auth_required === true, JSON.stringify(hello))

console.log('[3] messages')
const sent = await alpha.tool('bus_send', { to: 'bravo', subject: 'work split', body: 'please take the login refactor' })
check('bus_send returns a message id', !!sent.id, JSON.stringify(sent))
const box = await bravo.tool('bus_inbox', {})
check('bravo receives the message', box.count === 1 && box.messages[0].subject === 'work split', JSON.stringify(box))
await bravo.tool('bus_ack', { ids: [box.messages[0].id] })
check('acked messages are not delivered twice', (await bravo.tool('bus_inbox', {})).count === 0)

console.log('[4] broadcast')
await alpha.tool('bus_send', { to: '*', subject: 'merge window at 22:00', body: 'rebase before merging' })
check('bravo receives the broadcast', (await bravo.tool('bus_inbox', {})).count >= 1)
check('charlie receives the broadcast', (await charlie.tool('bus_inbox', {})).count >= 1)

console.log('[5] task board')
const created = await alpha.tool('bus_task_create', { title: 'refactor the auth module', detail: 'src/auth/**, acceptance: unit tests green' })
check('task created', created.task?.status === 'open', JSON.stringify(created))
const claimed = await bravo.tool('bus_task_claim', {})
check('bravo claims the task', claimed.task?.owner === 'bravo' && claimed.task.status === 'claimed', JSON.stringify(claimed))
let conflict = false
try { await charlie.tool('bus_task_claim', { task_id: created.task.id }) } catch { conflict = true }
check('double claim is rejected', conflict)
await bravo.tool('bus_task_update', { task_id: created.task.id, status: 'done', note: 'merged into main' })
const done = await alpha.tool('bus_task_list', { status: 'done' })
check('alpha sees the task done', done.count === 1 && done.tasks[0].note.includes('merged'))

console.log('[5.1] pinned tasks and reopen')
const pinned = (await alpha.tool('bus_task_create', { title: 'pinned work', agent: 'charlie' })).task
let pinBlocked = false
try { await bravo.tool('bus_task_claim', { task_id: pinned.id }) } catch { pinBlocked = true }
check('a pinned task cannot be claimed by another agent', pinBlocked)
const pinClaim = await charlie.tool('bus_task_claim', { task_id: pinned.id })
check('the pinned agent can claim it', pinClaim.task?.owner === 'charlie', JSON.stringify(pinClaim.task?.owner))
await alpha.tool('bus_task_update', { task_id: pinned.id, status: 'open', note: 'reopened for review' })
const reopened = (await alpha.tool('bus_task_list', {})).tasks.find(t => t.id === pinned.id)
check('reopening clears the owner', reopened.status === 'open' && reopened.owner === null, JSON.stringify(reopened))
await charlie.tool('bus_task_claim', { task_id: pinned.id })
await charlie.tool('bus_task_update', { task_id: pinned.id, status: 'done', note: 'reviewed' })

console.log('[6] long polling')
const stale = await alpha.tool('bus_inbox', {})
if (stale.count) await alpha.tool('bus_ack', { ids: stale.messages.map(m => m.id) })
const started = Date.now()
const pending = alpha.tool('bus_wait', { seconds: 10 })
setTimeout(() => bravo.tool('bus_send', { to: 'alpha', subject: 'I am done', body: '42 tests pass' }).catch(() => {}), 700)
const woke = await pending
const elapsed = Date.now() - started
check('bus_wait wakes up on a new message', woke.count >= 1 && woke.messages.at(-1).subject === 'I am done', JSON.stringify(woke))
check('wake up is much faster than the timeout', elapsed < 6000, `${elapsed}ms`)

console.log('[7] identity and presence')
const who = await alpha.tool('bus_whoami', {})
check('whoami lists peers', who.peers.some(p => p.name === 'bravo') && who.me === 'alpha', JSON.stringify(who))

console.log('[8] per task inbox')
const stash = await bravo.tool('bus_inbox', {})
if (stash.count) await bravo.tool('bus_ack', { ids: stash.messages.map(m => m.id) })
const tA = (await alpha.tool('bus_task_create', { title: 'task A: api', batch: 'I1' })).task.id
const tB = (await alpha.tool('bus_task_create', { title: 'task B: frontend', batch: 'I1' })).task.id
await alpha.tool('bus_send', { to: 'bravo', subject: 'details of A', body: 'A only', task_id: tA })
await alpha.tool('bus_send', { to: 'bravo', subject: 'details of B', body: 'B only', task_id: tB })
const boxA = await bravo.tool('bus_inbox', { task_id: tA })
check('task filter returns A only', boxA.count === 1 && boxA.messages[0].subject === 'details of A', JSON.stringify(boxA))
const boxB = await bravo.tool('bus_inbox', { task_id: tB })
check('task inboxes are isolated', boxB.count === 1 && boxB.messages[0].subject === 'details of B')
const all = await bravo.tool('bus_inbox', {})
check('the main inbox still sees both', all.count === 2, JSON.stringify(all))
const thread = await alpha.tool('bus_task_thread', { task_id: tA })
check('task conversation can be replayed', thread.count === 1 && thread.messages[0].body === 'A only')
await bravo.tool('bus_send', { to: 'alpha', subject: 'A reply', body: 'got it', task_id: tA })
const thread2 = await alpha.tool('bus_task_thread', { task_id: tA })
check('task conversation contains both sides', thread2.count === 2 && thread2.messages.some(m => m.from === 'bravo'))
const list = await alpha.tool('bus_task_list', { batch: 'I1' })
check('task list reports message counts', list.tasks.find(t => t.id === tA)?.messages === 2, JSON.stringify(list.count))

console.log('[9] projects and rounds')
const proj = await alpha.tool('bus_project_create', { name: 'smoke-proj', owner: 'alpha', rounds: 3, note: 'self test project' })
check('project created', proj.project?.id === 'p-1' && proj.project.rounds === 3, JSON.stringify(proj))
await bravo.tool('bus_project_join', { project: 'smoke-proj' })
await bravo.tool('bus_send', { to: 'alpha', subject: 'project message', body: 'filed automatically' })
const shown = await alpha.tool('bus_project_show', { project: 'smoke-proj' })
check('messages inherit the project', shown.project.messages >= 1 && shown.project.messages_recent.some(m => m.subject === 'project message'), JSON.stringify(shown.project.messages))
const rd = await alpha.tool('bus_project_round', { project: 'smoke-proj', note: 'round 4' })
check('round counter increments', rd.project.rounds === 4, JSON.stringify(rd.project.rounds))
const rd2 = await alpha.tool('bus_project_round', { project: 'smoke-proj', set: 90 })
check('round counter can be corrected', rd2.project.rounds === 90)
const plist = await alpha.tool('bus_project_list', {})
check('project overview lists the project', plist.projects.some(p => p.name === 'smoke-proj' && p.rounds === 90))

console.log('[9.1] re-threading')
await alpha.tool('bus_project_create', { name: 'smoke-proj-2' })
const tMove = (await alpha.tool('bus_task_create', { title: 'task to move', project: 'smoke-proj' })).task
const beforeFrom = await alpha.tool('bus_project_show', { project: 'smoke-proj' })
const moved = await alpha.tool('bus_project_move', {
  source: 'smoke-proj', target: 'smoke-proj-2', ids: [tMove.id], with_messages: true
})
check('task moved to the new project', moved.moved_tasks === 1 && moved.to.tasks.total === 1, JSON.stringify(moved.moved_tasks))
const afterFrom = await alpha.tool('bus_project_show', { project: 'smoke-proj' })
check('source project lost the task', afterFrom.project.tasks.total === beforeFrom.project.tasks.total - 1,
  `${beforeFrom.project.tasks.total} -> ${afterFrom.project.tasks.total}`)
const afterTo = await alpha.tool('bus_project_show', { project: 'smoke-proj-2' })
check('target project shows the moved task', afterTo.project.tasks_detail.some(t => t.id === tMove.id))

console.log('[10] protocol and remote clients')
const dup1 = await alpha.tool('bus_send', { to: 'bravo', subject: 'idempotency', body: 'x', client_msg_id: 'idem-1' })
const dup2 = await alpha.tool('bus_send', { to: 'bravo', subject: 'idempotency', body: 'x', client_msg_id: 'idem-1' })
check('client_msg_id is idempotent', dup1.id === dup2.id && dup2.duplicate === true, `${dup1.id} / ${dup2.id}`)
const cliOut = execFileSync(process.execPath, [path.join(HERE, 'bus.mjs'), 'status'], { env: ENV, encoding: 'utf8' })
check('CLI works with a token', cliOut.includes('Agents online'), cliOut.split('\n')[0])
const lanPort = PORT + 1
const lanEnv = { ...ENV, BUS_HOST: '0.0.0.0', BUS_PORT: String(lanPort), BUS_DATA: DATA + '-lan' }
const lan = spawn(process.execPath, [path.join(HERE, 'busd.mjs')], { env: lanEnv, stdio: 'ignore', windowsHide: true })
let lanUp = false
for (let i = 0; i < 40; i++) {
  try { if ((await fetch(`http://127.0.0.1:${lanPort}/health`)).ok) { lanUp = true; break } } catch {}
  await new Promise(r => setTimeout(r, 100))
}
check('0.0.0.0 with a token starts', lanUp)
fetch(`http://127.0.0.1:${lanPort}/shutdown`, {
  method: 'POST', headers: { 'x-bus-token': 'smoke-token' }
}).catch(() => {})
const badEnv = { ...ENV, BUS_HOST: '0.0.0.0', BUS_PORT: String(lanPort + 1), BUS_DATA: DATA + '-bad', BUS_TOKEN: '' }
const bad = spawn(process.execPath, [path.join(HERE, 'busd.mjs')], { env: badEnv, stdio: 'ignore', windowsHide: true })
const badCode = await new Promise(res => bad.on('exit', res))
check('non loopback without a token refuses to start', badCode === 1, String(badCode))

alpha.close(); bravo.close(); charlie.close()
await fetch(`${URL_BASE}/shutdown`, {
  method: 'POST', headers: { 'x-bus-token': 'smoke-token' }
}).catch(() => {})
fs.rmSync(DATA, { recursive: true, force: true })
fs.rmSync(DATA + '-lan', { recursive: true, force: true })
fs.rmSync(DATA + '-bad', { recursive: true, force: true })

console.log(`\nResult: ${pass} passed / ${fail} failed`)
process.exit(fail ? 1 : 0)
