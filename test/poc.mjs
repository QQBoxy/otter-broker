import assert from 'node:assert/strict'
import { once } from 'node:events'
import { connectAsync } from 'mqtt'
import { unstable_startWorker } from 'wrangler'
import { publish } from '../src/wire.js'
const TOPIC = 'example/fan/command'
const worker = await unstable_startWorker({
  config: 'wrangler.jsonc',
  envFiles: ['test/dev.vars'],
  dev: { remote: false, server: { hostname: '127.0.0.1', port: 0, secure: true, httpsKeyPath: process.env.FAN_TEST_KEY, httpsCertPath: process.env.FAN_TEST_CERT }, inspector: { port: 0 }, persist: false, logLevel: 'warn' },
})
const url = new URL(await worker.url)
const dispatch = (path, init) => fetch(new URL(path, url), init)
const sockets = []
const history = []
let client
function pass(s) { history.push(s); console.log('PASS', s) }
const utf = s => [s.length >> 8, s.length & 255, ...Buffer.from(s)]
const packet = (h, ...b) => Uint8Array.of(h, b.length, ...b)
const login = (secret = 'isolated-device-key', id = 'duck-test') =>
  packet(0x10, ...utf('MQTT'), 4, 0xc2, 0, 30, ...utf(id), ...utf('example-device'), ...utf(secret))
const sub = (topic = TOPIC, id = 1) => packet(0x82, 0, id, ...utf(topic), 0)
async function open() {
  const endpoint = new URL('/mqtt', url)
  endpoint.protocol = 'wss:'
  const ws = new WebSocket(endpoint, 'mqtt')
  ws.binaryType = 'arraybuffer'
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(Error('WebSocket connect timeout')), 3000)
    ws.addEventListener('open', () => { clearTimeout(timer); resolve() }, { once: true })
    ws.addEventListener('error', e => { clearTimeout(timer); reject(Error(e.message ?? 'WebSocket error')) }, { once: true })
  })
  assert.equal(ws.protocol, 'mqtt')
  sockets.push(ws)
  const queue = []
  const readers = []
  ws.addEventListener('message', e => {
    const b = [...new Uint8Array(e.data)]
    if (readers.length) readers.shift()(b)
    else queue.push(b)
  })
  const closed = new Promise(r => ws.addEventListener('close', e => r(e.code)))
  return { ws, closed, next() {
    if (queue.length) return Promise.resolve(queue.shift())
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(Error('timed out waiting for MQTT response')), 3000)
      readers.push(v => { clearTimeout(timer); resolve(v) })
    })
  } }
}
async function send(value, token = 'isolated-publisher-key', topic = TOPIC) {
  return dispatch('/publish', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + token, 'x-mqtt-topic': topic, 'x-fan-command': value },
  })
}
try {
  assert.equal((await dispatch('/health')).status, 200)
  assert.equal((await dispatch('/mqtt')).status, 426)
  pass('health and WebSocket-only MQTT endpoint')
  const wrong = await open()
  wrong.ws.send(login('wrong'))
  assert.deepEqual(await wrong.next(), [0x20, 2, 0, 5])
  assert.equal(await wrong.closed, 1008)
  pass('wrong device credentials rejected')
  const fan = await open()
  const c = login()
  fan.ws.send(c.slice(0, 5))
  fan.ws.send(c.slice(5))
  assert.deepEqual(await fan.next(), [0x20, 2, 0, 0])
  pass('MQTT 3.1.1 CONNECT over split binary frames')
  fan.ws.send(sub('#'))
  assert.deepEqual(await fan.next(), [0x90, 3, 0, 1, 0x80])
  pass('device cannot subscribe outside its topic')
  fan.ws.send(sub(TOPIC, 2))
  assert.deepEqual(await fan.next(), [0x90, 3, 0, 2, 0])
  assert.equal((await send('1', 'wrong')).status, 401)
  assert.equal((await send('1', 'isolated-device-key')).status, 401)
  assert.equal((await send('1', undefined, 'another/device')).status, 403)
  assert.equal((await send('2')).status, 400)
  pass('publisher authorization, topic and command scope')
  // Test independent subscribers and the two commands in order.
  const fan2 = await open()
  fan2.ws.send(login(undefined, 'fan-second-client'))
  assert.deepEqual(await fan2.next(), [0x20, 2, 0, 0])
  fan2.ws.send(sub())
  assert.deepEqual(await fan2.next(), [0x90, 3, 0, 1, 0])
  for (const command of ['1', '0']) {
    const res = await send(command)
    assert.equal(res.status, 200)
    assert.deepEqual(await res.json(), { sent: 2 })
    assert.deepEqual(await fan.next(), [...publish(TOPIC, command)])
    assert.deepEqual(await fan2.next(), [...publish(TOPIC, command)])
  }
  pass('ON and OFF fan out to two authenticated clients')
  fan.ws.send(packet(0xc0))
  assert.deepEqual(await fan.next(), [0xd0, 0])
  fan2.ws.send(packet(0xa2, 0, 3, ...utf(TOPIC)))
  assert.deepEqual(await fan2.next(), [0xb0, 2, 0, 3])
  pass('MQTT ping and unsubscribe')
  fan.ws.send(publish(TOPIC, '1'))
  assert.equal(await fan.closed, 1008)
  pass('device role cannot publish control commands')
  assert.equal((await send('1')).status, 409)
  const reconnect = await open()
  reconnect.ws.send(login())
  assert.deepEqual(await reconnect.next(), [0x20, 2, 0, 0])
  reconnect.ws.send(sub())
  assert.deepEqual(await reconnect.next(), [0x90, 3, 0, 1, 0])
  reconnect.ws.send(packet(0xc0))
  assert.deepEqual(await reconnect.next(), [0xd0, 0])
  assert.deepEqual(await (await send('0')).json(), { sent: 1 })
  assert.deepEqual(await reconnect.next(), [...publish(TOPIC, '0')])
  pass('reconnect + resubscribe, no offline command replay')
  reconnect.ws.send(packet(0xe0))
  await reconnect.closed
  const endpoint = new URL('/mqtt', url)
  endpoint.protocol = 'wss:'
  client = await connectAsync(endpoint.href, {
    protocolVersion: 4, username: 'example-device', password: 'isolated-device-key',
    clientId: 'mqttjs-fan', keepalive: 5, reconnectPeriod: 0, connectTimeout: 4000,
  })
  await client.subscribeAsync(TOPIC, { qos: 0 })
  const received = once(client, 'message', { signal: AbortSignal.timeout(4000) })
  assert.deepEqual(await (await send('1')).json(), { sent: 1 })
  const [topic, payload] = await received
  assert.equal(topic, TOPIC)
  assert.equal(payload.toString(), '1')
  pass('standard MQTT.js client uses TLS-verified WSS and receives a fan command')
  console.log(history.length + ' checks passed')
} finally {
  if (client) await client.endAsync(true)
  for (const s of sockets) try { s.close(1000) } catch {}
  await worker.dispose()
}
