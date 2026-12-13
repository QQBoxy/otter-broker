import assert from 'node:assert/strict'
import { Agent } from 'node:https'
import { once } from 'node:events'
import { setTimeout as delay } from 'node:timers/promises'
import { after, test } from 'node:test'
import { WebSocket } from 'ws'
import { unstable_startWorker } from 'wrangler'
import { PILOT_DEVICES, PILOT_EXPIRES_AT, pilotCredentials } from '../src/pilot-auth.js'

const idleMs = Number(process.env.TEST_IDLE_MS ?? 35_000)
assert(Number.isSafeInteger(idleMs) && idleMs >= 1000)
const remote = process.env.TEST_BASE_URL
if (remote && new URL(remote).origin !== 'https://broker.qqboxy.com') throw Error('Refusing to target an unexpected production origin')
const localPilot = process.env.TEST_LOCAL_PILOT === '1'
const fixturePassword = 'local-pilot-testing-fixture-not-a-secret'
const worker = remote ? null : await unstable_startWorker({
  config: 'wrangler.jsonc',
  envFiles: [localPilot ? 'test/pilot.vars' : 'test/dev.vars'],
  dev: { remote: false, inspector: { port: 0 }, persist: false, logLevel: 'warn',
    server: { hostname: '127.0.0.1', port: 0, secure: true, httpsKeyPath: process.env.TEST_TLS_KEY, httpsCertPath: process.env.TEST_TLS_CERT } },
})
const base = new URL(remote ?? await worker.url)
const ids = remote ? { A: process.env.TEST_DEVICE_A, B: process.env.TEST_DEVICE_B }
  : localPilot ? { A: PILOT_DEVICES[0], B: PILOT_DEVICES[1] } : { A: 'A', B: 'B' }
const pilot = localPilot ? await pilotCredentials(fixturePassword) : null
if (localPilot && !pilot) throw Error('The pilot has expired; use the permanent-auth suite')
if (remote && (!Object.values(ids).every(id => /^sim-[a-z0-9-]{8,55}$/.test(id ?? '')) || ids.A === ids.B))
  throw Error('Use two different, newly provisioned sim-* device IDs')
const tokens = remote ? {
  backend: process.env.TEST_BACKEND_TOKEN, A: process.env.TEST_DEVICE_TOKEN_A, B: process.env.TEST_DEVICE_TOKEN_B,
} : localPilot ? {
  backend: pilot.backend, A: pilot.devices.get(ids.A), B: pilot.devices.get(ids.B),
} : {
  backend: 'local-fixture-backend-not-a-secret',
  A: 'local-fixture-device-a-not-a-secret', B: 'local-fixture-device-b-not-a-secret',
}
if (remote && (!Object.values(tokens).every(token => /^[A-Za-z0-9._~+/=-]{24,256}$/.test(token ?? '')) ||
    new Set(Object.values(tokens)).size !== 3)) throw Error('Supply three distinct test credentials through the environment')
const sockets = new Set()
after(async () => {
  for (const socket of sockets) socket.terminate()
  await worker?.dispose()
})
function authorization(role) { return { Authorization: 'Bearer ' + tokens[role] } }
async function call(role, path, method = 'GET', data) {
  const headers = role ? authorization(role) : {}
  if (data !== undefined) headers['Content-Type'] = 'application/json'
  const routed = path.replace(/^\/devices\/([AB])\//, (_, key) => '/devices/' + ids[key] + '/')
  const response = await fetch(new URL(routed, base), {
    method, headers, body: data === undefined ? undefined : JSON.stringify(data), signal: AbortSignal.timeout(7000),
  })
  return { status: response.status, body: await response.json() }
}
const pending = (id, role = id) => call(role, '/devices/' + id + '/commands')
const command = (device, id, payload = {}, role = 'backend') =>
  call(role, '/devices/' + device + '/commands/' + id, 'PUT', { type: 'set_output', payload })
const report = (device, id, data, role = device) =>
  call(role, '/devices/' + device + '/results/' + id, 'PUT', data)
const result = (device, id) => call('backend', '/devices/' + device + '/results/' + id)

function websocket(device, after, role = 'backend') {
  const url = new URL('/devices/' + ids[device] + '/stream', base)
  url.protocol = 'wss:'
  if (after !== undefined) url.searchParams.set('after', after)
  const socket = new WebSocket(url, { headers: authorization(role), handshakeTimeout: 5000, agent: remote ? new Agent({ proxyEnv: process.env }) : undefined })
  sockets.add(socket)
  socket.once('close', () => sockets.delete(socket))
  return socket
}
async function stream(device, after, role) {
  const socket = websocket(device, after, role)
  const frames = []
  socket.on('message', data => frames.push(JSON.parse(data.toString())))
  await once(socket, 'open', { signal: AbortSignal.timeout(6000) })
  return {
    frames,
    async through(n) {
      const stop = performance.now() + 7000
      while (frames.length < n) {
        if (socket.readyState !== WebSocket.OPEN || performance.now() >= stop)
          throw Error(`Expected ${n} frames, got ${JSON.stringify(frames)}`)
        await delay(10)
      }
      return frames.slice(0, n)
    },
    async close() {
      const closed = once(socket, 'close', { signal: AbortSignal.timeout(5000) })
      socket.close(1000)
      await closed
    },
  }
}
function rejectUpgrade(device, after, role = 'backend') {
  const socket = websocket(device, after, role)
  return new Promise((resolve, reject) => {
    socket.once('open', () => { socket.terminate(); reject(Error('unexpected upgrade')) })
    socket.on('error', reject)
    socket.once('unexpected-response', async (_req, res) => {
      try {
        const chunks = []
        for await (const chunk of res) chunks.push(chunk)
        resolve({ status: res.statusCode, body: JSON.parse(Buffer.concat(chunks).toString()) })
      } catch (err) { reject(err) }
      finally { socket.terminate() }
    })
  })
}
const facts = frames => frames.filter(f => f.type === 'event')
  .map(({ event: e }) => [e.cursor, e.kind, e.commandId, e.deviceId === ids.A ? 'A' : e.deviceId === ids.B ? 'B' : e.deviceId])

if (remote) {
  for (const id of ['A', 'B']) {
    const e = await call('backend', '/devices/' + id + '/events?after=0')
    const p = await pending(id)
    assert(e.status === 200 && e.body.events?.length === 0 && !e.body.hasMore, 'Production test stream must exist and be empty before any publish')
    assert(p.status === 200 && p.body.commands?.length === 0, 'Production test device must authenticate and have no commands before any publish')
  }
}

test('HTTPS-only device: queue -> poll -> result -> backend; safe retries', async t => {
  const queued = await command('A', 'https-1', { on: true })
  assert.equal(queued.status, 201)
  assert.equal((await result('A', 'https-1')).body.status, 'pending')
  assert.deepEqual((await pending('A')).body.commands, [queued.body.event])
  const data = { ok: true, payload: { applied: true } }
  const sent = await report('A', 'https-1', data)
  assert.equal(sent.status, 201)
  assert.deepEqual((await result('A', 'https-1')).body, { status: 'reported', result: sent.body.event })
  assert.deepEqual((await pending('A')).body.commands, [])
  assert.deepEqual(await command('A', 'https-1', { on: true }), {
    status: 200, body: { event: queued.body.event, duplicate: true },
  })
  assert.deepEqual(await report('A', 'https-1', data), {
    status: 200, body: { event: sent.body.event, duplicate: true },
  })
  assert.equal((await report('A', 'https-1', { ok: false })).status, 409)
  t.diagnostic(`command ${queued.body.event.cursor}; result ${sent.body.event.cursor}; backend saw applied=true; retries did not create events`)
})

test('WSS idle, then live, clean close, offline replay and live continuation', async t => {
  const first = await stream('A', undefined, 'A')
  const [ready] = await first.through(1)
  assert.equal(ready.type, 'ready')
  const start = performance.now()
  await delay(idleMs)
  const idleSeconds = (performance.now() - start) / 1000
  assert.equal(first.frames.length, 1)
  const live = await command('A', 'ws-first')
  assert.equal(live.status, 201)
  const [firstEvent] = facts(await first.through(2))
  assert.deepEqual(firstEvent, [live.body.event.cursor, 'command', 'ws-first', 'A'])
  await first.close()
  const offline = await command('A', 'ws-offline')
  const offlineResult = await report('A', 'ws-offline', { ok: true, payload: 'saved while disconnected' })
  assert.equal(offline.status, 201)
  assert.equal(offlineResult.status, 201)
  const resumed = await stream('A', firstEvent[0], 'A')
  const backend = await stream('A', firstEvent[0])
  assert.deepEqual(facts(await resumed.through(2)), [[offline.body.event.cursor, 'command', 'ws-offline', 'A']])
  assert.deepEqual(facts(await backend.through(3)), [
    [offline.body.event.cursor, 'command', 'ws-offline', 'A'],
    [offlineResult.body.event.cursor, 'result', 'ws-offline', 'A'],
  ])
  const liveNext = await command('A', 'ws-next')
  assert.equal(liveNext.status, 201)
  const during = facts(await resumed.through(3))
  assert.deepEqual(during, [
    [offline.body.event.cursor, 'command', 'ws-offline', 'A'],
    [liveNext.body.event.cursor, 'command', 'ws-next', 'A'],
  ])
  const report1 = await report('A', 'ws-first', { ok: true })
  const report2 = await report('A', 'ws-next', { ok: true })
  const backendEvents = facts(await backend.through(6))
  assert.deepEqual(backendEvents.slice(-2), [
    [report1.body.event.cursor, 'result', 'ws-first', 'A'],
    [report2.body.event.cursor, 'result', 'ws-next', 'A'],
  ])
  await Promise.all([resumed.close(), backend.close()])
  assert.equal(resumed.frames.length, 3)
  t.diagnostic(`device idle ${idleSeconds.toFixed(3)} s without ping; first live ${JSON.stringify(firstEvent)}; reconnect after=${firstEvent[0]}; device replay and live ${JSON.stringify(during)}; backend ${JSON.stringify(backendEvents)}`)
})

test('two independent device feeds; B targeting A and wrong roles fail', async t => {
  const [a, b] = await Promise.all([stream('A'), stream('B')])
  const [ca, cb] = await Promise.all([command('A', 'only-A'), command('B', 'only-B')])
  assert.equal(ca.status, 201)
  assert.equal(cb.status, 201)
  const [pa, pb] = await Promise.all([pending('A'), pending('B')])
  assert.deepEqual(pa.body.commands.map(e => e.commandId), ['only-A'])
  assert.deepEqual(pb.body.commands.map(e => e.commandId), ['only-B'])
  assert.deepEqual(await pending('A', 'B'), { status: 403, body: { error: 'forbidden' } })
  assert.equal((await report('A', 'only-A', { ok: true }, 'B')).status, 403)
  assert.equal((await command('A', 'spoofed', {}, 'B')).status, 403)
  assert.equal((await rejectUpgrade('A', undefined, 'B')).status, 403)
  assert.equal((await report('B', 'only-A', { ok: true })).status, 404)
  assert.equal((await call(null, '/devices/A/commands')).status, 401)
  assert.equal((await result('A', 'only-A')).body.status, 'pending')
  const [ra, rb] = await Promise.all([
    report('A', 'only-A', { ok: true, payload: 'from-A' }),
    report('B', 'only-B', { ok: false, payload: 'from-B' }),
  ])
  assert.equal(ra.status, 201)
  assert.equal(rb.status, 201)
  assert.equal((await result('A', 'only-A')).body.result.data.payload, 'from-A')
  assert.equal((await result('B', 'only-B')).body.result.data.payload, 'from-B')
  assert.equal((await result('B', 'only-A')).status, 404)
  assert.equal((await result('A', 'only-B')).status, 404)
  assert.deepEqual(facts(await a.through(3)), [
    [ca.body.event.cursor, 'command', 'only-A', 'A'], [ra.body.event.cursor, 'result', 'only-A', 'A'],
  ])
  assert.deepEqual(facts(await b.through(3)), [
    [cb.body.event.cursor, 'command', 'only-B', 'B'], [rb.body.event.cursor, 'result', 'only-B', 'B'],
  ])
  await Promise.all([a.close(), b.close()])
  assert.equal(a.frames.length, 3)
  assert.equal(b.frames.length, 3)
  t.diagnostic('A: only-A/from-A; B: only-B/from-B; B targeting A: HTTP and WSS 403')
})

test('expired cursor is rejected before upgrade; pending commands survive event retention', async t => {
  assert.equal((await command('B', 'keep-pending')).status, 201)
  for (let i = 0; i < 129; i++) {
    assert.equal((await command('B', 'rotate-' + i)).status, 201)
    assert.equal((await report('B', 'rotate-' + i, { ok: true })).status, 201)
  }
  const expired = await rejectUpgrade('B', 0)
  assert.deepEqual(await rejectUpgrade('B', 0, 'B'), expired)
  assert.equal(expired.status, 410)
  const { error, oldestCursor, latestCursor, resumeAfter } = expired.body
  assert.equal(error, 'cursor_expired')
  assert.equal(resumeAfter, oldestCursor - 1)
  assert.equal(latestCursor - oldestCursor + 1, 256)
  assert.deepEqual(await call('backend', '/devices/B/events?after=0'), expired)
  const recovered = await call('backend', '/devices/B/events?after=' + resumeAfter)
  assert.equal(recovered.body.events[0].cursor, oldestCursor)
  assert.equal(recovered.body.hasMore, true)
  assert.equal((await rejectUpgrade('B', latestCursor + 1)).status, 409)
  assert.deepEqual((await pending('B')).body.commands.map(e => e.commandId), ['keep-pending'])
  assert.equal((await report('B', 'keep-pending', { ok: true })).status, 201)
  t.diagnostic(`HTTP/WSS 410 ${JSON.stringify(expired.body)}; old pending command remained reportable`)
})

test('poll page stays small and advances as each command is reported', async () => {
  const ids = ['page-1', 'page-2', 'page-3', 'page-4', 'page-5']
  for (const id of ids) assert.equal((await command('A', id)).status, 201)
  const first = (await pending('A')).body
  assert.equal(first.hasMore, true)
  assert.deepEqual(first.commands.map(e => e.commandId), ids.slice(0, 4))
  assert.equal((await report('A', ids[0], { ok: true })).status, 201)
  const next = (await pending('A')).body
  assert.equal(next.hasMore, false)
  assert.deepEqual(next.commands.map(e => e.commandId), ids.slice(1))
})

test('temporary auth keys are separate and stop being issued at expiry', { skip: Boolean(remote) }, async () => {
  const config = await pilotCredentials(fixturePassword, PILOT_EXPIRES_AT - 1)
  assert.deepEqual([...config.devices.keys()], PILOT_DEVICES)
  assert.equal(new Set([config.backend, ...config.devices.values()]).size, 3)
  assert.equal(await pilotCredentials(fixturePassword, PILOT_EXPIRES_AT), null)
})
