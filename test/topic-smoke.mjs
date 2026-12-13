import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { Agent } from 'node:https'
import { once } from 'node:events'
import { setTimeout as delay } from 'node:timers/promises'
import { WebSocket } from 'ws'

const url = new URL(process.argv[2] ?? 'ws://127.0.0.1:8785/v1/ws')
const remote = url.hostname === 'broker.qqboxy.com' && url.protocol === 'wss:' && url.port === ''
if (url.pathname !== '/v1/ws' || !(remote || ['localhost', '127.0.0.1'].includes(url.hostname)))
  throw Error('Use the broker /v1/ws endpoint on localhost or its known production domain')
const token = process.env.BROKER_TOKEN
if (!token) throw Error('BROKER_TOKEN is required')
const namespace = 'sim-' + randomUUID()
const topic = namespace + '/command'
const state = namespace + '/state'
const other = namespace + '/other'
const sockets = new Set()
const agent = remote ? new Agent({ proxyEnv: process.env }) : undefined
const wsOptions = (id, auth = token) => ({
  agent, handshakeTimeout: 7000,
  headers: { Authorization: 'Bearer ' + auth, 'X-Client-ID': namespace + '-' + id },
})

async function connect(id) {
  const ws = new WebSocket(url, wsOptions(id))
  sockets.add(ws)
  const frames = []
  ws.on('message', bytes => frames.push(JSON.parse(bytes.toString())))
  ws.on('error', () => {})
  async function next() {
    const deadline = Date.now() + 7000
    while (!frames.length && ws.readyState === WebSocket.OPEN && Date.now() < deadline) await delay(10)
    assert.ok(frames.length, 'Missing message')
    return frames.shift()
  }
  await once(ws, 'open', { signal: AbortSignal.timeout(8000) })
  assert.deepEqual(await next(), { type: 'ready' })
  return { frames, next, send: body => ws.send(JSON.stringify(body)), close: async () => {
    const closing = once(ws, 'close', { signal: AbortSignal.timeout(7000) })
    ws.close(1000)
    await closing
    sockets.delete(ws)
  } }
}
async function subscribe(ws, topic) {
  ws.send({ type: 'subscribe', topic })
  assert.deepEqual(await ws.next(), { type: 'subscribed', topic })
}
async function publish(ws, topic, payload) {
  ws.send({ topic, payload })
  assert.deepEqual(await ws.next(), { type: 'published', topic })
}
async function receive(ws, topic, payload, ack = true) {
  const frame = await ws.next()
  assert.deepEqual({ type: frame.type, topic: frame.topic, payload: frame.payload }, { type: 'message', topic, payload })
  assert.ok(Number.isSafeInteger(frame.deliveryId))
  if (ack) ws.send({ type: 'ack', topic, deliveryId: frame.deliveryId })
  return frame.deliveryId
}
async function rejected(options) {
  const ws = new WebSocket(url, options)
  try {
    return await new Promise((resolve, reject) => {
      ws.once('open', () => reject(Error('Unexpected authenticated upgrade')))
      ws.once('error', reject)
      ws.once('unexpected-response', (_, res) => { res.resume(); resolve(res.statusCode) })
    })
  } finally { ws.terminate(); ws.on('error', () => {}) }
}

try {
  assert.equal(await rejected(wsOptions('bad', randomUUID())), 401)
  assert.equal(await rejected({ agent, headers: { Authorization: 'Bearer ' + token } }), 400)
  console.log('PASS: wrong token = 401; missing Client ID = 400')
  const [sender, a, b] = await Promise.all([connect('sender'), connect('a'), connect('b')])
  await Promise.all([subscribe(sender, state), subscribe(a, topic), subscribe(b, topic)])
  const first = { value: 1, nested: { data: [null, 'x', false] } }
  await publish(sender, topic, first)
  await Promise.all([receive(a, topic, first), receive(b, topic, first)])
  await publish(a, state, { value: 0 })
  await receive(sender, state, { value: 0 })
  console.log('PASS: two subscribers receive the exact JSON; device publishes state on same socket')

  await b.close()
  await publish(sender, topic, { value: 2 })
  await receive(a, topic, { value: 2 })
  const b2 = await connect('b')
  await subscribe(b2, topic)
  await receive(b2, topic, { value: 2 })
  const fresh = await connect('fresh')
  await subscribe(fresh, topic)
  await delay(200)
  assert.deepEqual(fresh.frames, [])
  await fresh.close()
  console.log('PASS: reconnect resumes without a client cursor; a new subscriber gets no replay')

  // An unacknowledged delivery is eligible on reconnect; the older acknowledged event is not.
  await publish(sender, topic, { value: 3 })
  const [unacked] = await Promise.all([receive(b2, topic, { value: 3 }, false), receive(a, topic, { value: 3 })])
  await b2.close()
  const b3 = await connect('b')
  await subscribe(b3, topic)
  assert.equal(await receive(b3, topic, { value: 3 }), unacked)
  await b3.close()
  console.log('PASS: unacknowledged delivery is retried with the same delivery ID')

  await publish(sender, topic, { expired: true })
  await receive(a, topic, { expired: true })
  const start = performance.now()
  await delay(31_000)
  const b4 = await connect('b')
  await subscribe(b4, topic)
  await publish(sender, other, ['not-subscribed'])
  await publish(sender, topic, { value: 4 })
  await Promise.all([receive(a, topic, { value: 4 }), receive(b4, topic, { value: 4 })])
  console.log('PASS: ' + ((performance.now() - start) / 1000).toFixed(2) + ' s offline; expired message and other topic not delivered; new live message delivered')

  b4.send({ type: 'unsubscribe', topic })
  assert.deepEqual(await b4.next(), { type: 'unsubscribed', topic })
  await publish(sender, topic, { value: 5 })
  await receive(a, topic, { value: 5 })
  await delay(200)
  assert.deepEqual(b4.frames, [])
  console.log('PASS: unsubscribe stops delivery')
} finally {
  for (const socket of sockets) socket.terminate()
  agent?.destroy()
}
