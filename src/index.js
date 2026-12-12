import { DurableObject } from 'cloudflare:workers'
import { frames, join, MAX_PACKET, publish, reader } from './wire.js'
const encode = new TextEncoder()
async function equal(a, b) {
  if (!a || !b || a.length > 256) return false
  const digest = (s) => crypto.subtle.digest('SHA-256', encode.encode(s))
  const [x, y] = await Promise.all([digest(a), digest(b)])
  return crypto.subtle.timingSafeEqual(x, y)
}
function ready(env) {
  return Boolean(env.FAN_USER && env.FAN_SECRET && env.PUBLISH_TOKEN &&
    env.FAN_SECRET !== env.PUBLISH_TOKEN && typeof env.BROKER_TOPIC === 'string' &&
    /^[a-zA-Z0-9_/-]{1,160}$/.test(env.BROKER_TOPIC))
}
export default {
  fetch(req, env) {
    const path = new URL(req.url).pathname
    if (path === '/health' && req.method === 'GET') return Response.json({ ok: true })
    if (path !== '/mqtt' && path !== '/publish') return new Response(null, { status: 404 })
    if (!ready(env)) return Response.json({ error: 'not_configured' }, { status: 503 })
    return env.BROKER.getByName('pilot').fetch(req)
  },
}
export class Broker extends DurableObject {
  async fetch(req) {
    const path = new URL(req.url).pathname
    if (path === '/publish') {
      if (req.method !== 'POST') return new Response(null, { status: 405 })
      if (!await equal(req.headers.get('authorization'), this.env.PUBLISH_TOKEN && 'Bearer ' + this.env.PUBLISH_TOKEN))
        return new Response(null, { status: 401 })
      const topic = req.headers.get('x-mqtt-topic')
      const value = req.headers.get('x-fan-command')
      if (topic !== this.env.BROKER_TOPIC) return new Response(null, { status: 403 })
      if (value !== '0' && value !== '1') return new Response(null, { status: 400 })
      let sent = 0
      for (const ws of this.ctx.getWebSockets('fan')) {
        if (!ws.deserializeAttachment()?.subscribed) continue
        try { ws.send(publish(topic, value)); sent++ } catch { ws.close(1011, 'delivery failed') }
      }
      return Response.json({ sent }, { status: sent ? 200 : 409 })
    }
    const protocols = req.headers.get('sec-websocket-protocol')?.split(',').map(s => s.trim()) ?? []
    if (req.method !== 'GET' || req.headers.get('upgrade')?.toLowerCase() !== 'websocket' || !protocols.includes('mqtt'))
      return new Response(null, { status: 426 })
    if (this.ctx.getWebSockets('fan').length >= 8) return new Response(null, { status: 503 })
    const [client, server] = Object.values(new WebSocketPair())
    this.ctx.acceptWebSocket(server, ['fan'])
    server.serializeAttachment({ id: null, subscribed: false, rest: '' })
    return new Response(null, { status: 101, webSocket: client, headers: { 'Sec-WebSocket-Protocol': 'mqtt' } })
  }
  pending = new WeakMap()
  async webSocketMessage(ws, data) {
    const job = (this.pending.get(ws) ?? Promise.resolve()).then(() => this.handleMessage(ws, data))
    this.pending.set(ws, job)
    try { await job } finally {
      if (this.pending.get(ws) === job) this.pending.delete(ws)
    }
  }
  async handleMessage(ws, data) {
    try {
      if (!(data instanceof ArrayBuffer) || data.byteLength > MAX_PACKET * 2) throw Error('invalid frame')
      const a = ws.deserializeAttachment()
      const { packets, rest } = frames(join(Uint8Array.from(atob(a.rest), ch => ch.charCodeAt(0)), new Uint8Array(data)))
      a.rest = btoa(String.fromCharCode(...rest))
      for (const { header, body } of packets) {
        const read = reader(body)
        if (header === 0x10 && !a.id) {
          if (read.str() !== 'MQTT' || read.byte() !== 4 || read.byte() !== 0xc2) throw Error('unsupported CONNECT')
          read.word() // keepalive value; the prototype answers PING but does not schedule keepalive timeouts
          const id = read.str()
          const name = read.str()
          const secret = read.str()
          if (!id || id.length > 40 || !read.done()) throw Error('invalid CONNECT')
          if (name !== this.env.FAN_USER || !await equal(secret, this.env.FAN_SECRET)) {
            ws.send(Uint8Array.of(0x20, 2, 0, 5))
            ws.close(1008, 'not authorized')
            return
          }
          a.id = id
          ws.send(Uint8Array.of(0x20, 2, 0, 0))
          continue
        }
        if (!a.id) throw Error('CONNECT required')
        if (header === 0x82) {
          const pid = read.word()
          const results = []
          while (!read.done()) {
            const topic = read.str()
            const qos = read.byte()
            if (qos > 2) throw Error('invalid QoS')
            const allowed = topic === this.env.BROKER_TOPIC
            if (allowed) a.subscribed = true
            results.push(allowed ? 0x00 : 0x80)
          }
          if (!pid || !results.length || results.length > 20) throw Error('invalid SUBSCRIBE')
          ws.send(Uint8Array.of(0x90, 2 + results.length, pid >> 8, pid & 255, ...results))
        } else if (header === 0xa2) {
          const pid = read.word()
          if (!pid || read.done()) throw Error('invalid UNSUBSCRIBE')
          while (!read.done()) if (read.str() === this.env.BROKER_TOPIC) a.subscribed = false
          ws.send(Uint8Array.of(0xb0, 2, pid >> 8, pid & 255))
        } else if (header === 0xc0 && !body.length) {
          ws.send(Uint8Array.of(0xd0, 0))
        } else if (header === 0xe0 && !body.length) {
          ws.close(1000, 'disconnect')
          return
        } else {
          ws.close(1008, 'packet not allowed') // device role cannot publish
          return
        }
      }
      ws.serializeAttachment(a)
    } catch {
      ws.close(1002, 'invalid MQTT packet')
    }
  }
  webSocketClose(ws, code) { ws.close(code === 1006 || code === 1005 ? 1000 : code) }
  webSocketError(ws) { ws.close(1011, 'connection error') }
}
