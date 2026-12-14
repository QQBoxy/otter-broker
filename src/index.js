import { DurableObject } from 'cloudflare:workers'

const TTL = 30_000
const MAX_FRAME = 4096
const MAX_TOPICS = 16
const MAX_BUFFER = 2048
const WINDOW = 16
const TOKEN = /^[A-Za-z0-9._~+/=-]{24,256}$/
const CLIENT = /^[A-Za-z0-9_-]{1,64}$/
const TOPIC = /^[A-Za-z0-9_.-]+(?:\/[A-Za-z0-9_.-]+)*$/
const encoder = new TextEncoder()
const json = (body, status = 200) => Response.json(body, { status, headers: { 'Cache-Control': 'no-store' } })
const respond = (error, status) => json({ error }, status)

async function equal(a, b) {
  const hash = value => crypto.subtle.digest('SHA-256', encoder.encode(value))
  const [x, y] = await Promise.all([hash(a), hash(b)])
  return crypto.subtle.timingSafeEqual(x, y)
}

export default {
  fetch(req, env) {
    const path = new URL(req.url).pathname
    if (path === '/v1/ws') return upgrade(req, env)
    if (path === '/health' && req.method === 'GET') return json({ ok: true })
    return respond('not_found', 404)
  },
}

async function upgrade(req, env) {
  if (req.method !== 'GET') return respond('method_not_allowed', 405)
  const token = env.BROKER_TOKEN
  if (typeof token !== 'string' || !TOKEN.test(token))
    return respond('broker_token_not_configured', 503)
  const supplied = /^Bearer ([A-Za-z0-9._~+/=-]{24,256})$/i.exec(req.headers.get('Authorization') ?? '')?.[1]
  if (!supplied || !await equal(token, supplied)) return respond('unauthorized', 401)
  if (req.headers.get('Upgrade')?.toLowerCase() !== 'websocket')
    return respond('websocket_required', 426)
  if (!CLIENT.test(req.headers.get('X-Client-ID') ?? ''))
    return respond('invalid_client_id', 400)
  const headers = new Headers(req.headers)
  headers.delete('Authorization')
  return env.BROKER.getByName('topic-broker:v1').fetch(new Request(req, { headers }))
}

export class Broker extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env)
    this.sql = ctx.storage.sql
    this.sql.exec(`CREATE TABLE IF NOT EXISTS topic_messages (
      seq INTEGER PRIMARY KEY AUTOINCREMENT, topic TEXT NOT NULL, payload TEXT NOT NULL, expires INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS topic_sequence ON topic_messages(topic, seq);
    CREATE INDEX IF NOT EXISTS topic_expiry ON topic_messages(expires);
    CREATE TABLE IF NOT EXISTS topic_progress (
      client TEXT NOT NULL, topic TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(client, topic)
    );`)
  }

  fetch(req) {
    const client = req.headers.get('X-Client-ID') ?? ''
    if (!CLIENT.test(client)) return respond('invalid_client_id', 400)
    const [socket, server] = Object.values(new WebSocketPair())
    for (const previous of this.ctx.getWebSockets(client)) {
      previous.serializeAttachment({ inactive: true })
      previous.close(4001, 'Client ID replaced')
    }
    this.ctx.acceptWebSocket(server, [client])
    server.serializeAttachment({ client, topics: [] })
    this.send(server, { type: 'ready' })
    return new Response(null, { status: 101, webSocket: socket })
  }

  send(ws, frame) {
    try {
      if (ws.readyState !== WebSocket.OPEN) return false
      ws.send(JSON.stringify(frame))
      return true
    } catch { return false }
  }

  progress(client, topic) {
    return this.sql.exec('SELECT seq FROM topic_progress WHERE client=? AND topic=?', client, topic).toArray()[0]?.seq
  }

  deliver(ws, session, sub) {
    const now = Date.now()
    const confirmed = this.progress(session.client, sub.topic)
    const rows = this.sql.exec(
      'SELECT seq,payload FROM topic_messages WHERE topic=? AND seq>? AND expires>? ORDER BY seq LIMIT ?',
      sub.topic, confirmed, now, WINDOW).toArray()
    for (const row of rows) {
      if (row.seq <= sub.sent) continue
      if (!this.send(ws, { type: 'message', topic: sub.topic, payload: JSON.parse(row.payload), deliveryId: row.seq })) break
      sub.sent = row.seq
    }
    ws.serializeAttachment(session)
  }

  async webSocketMessage(ws, raw) {
    const session = ws.deserializeAttachment()
    if (!session || session.inactive) return
    const reject = error => this.send(ws, { type: 'error', error })
    if (typeof raw !== 'string' || raw.length > MAX_FRAME || encoder.encode(raw).length > MAX_FRAME)
      return reject('invalid_frame')
    let data
    try { data = JSON.parse(raw) } catch { return reject('invalid_json') }
    if (!data || typeof data.topic !== 'string' || data.topic.length > 128 || !TOPIC.test(data.topic))
      return reject('invalid_topic')
    const topic = data.topic
    const sub = session.topics.find(item => item.topic === topic)
    if (data.type === 'subscribe') {
      if (sub) return this.send(ws, { type: 'subscribed', topic })
      if (session.topics.length >= MAX_TOPICS) return reject('subscription_limit')
      // A new subscription starts at the current head, not at another client's backlog.
      const latest = this.sql.exec('SELECT COALESCE(MAX(seq),0) AS seq FROM topic_messages').one().seq
      this.sql.exec('INSERT OR IGNORE INTO topic_progress VALUES(?,?,?)', session.client, topic, latest)
      const added = { topic, sent: this.progress(session.client, topic) }
      session.topics.push(added)
      this.send(ws, { type: 'subscribed', topic })
      this.deliver(ws, session, added)
      return
    }
    if (data.type === 'unsubscribe') {
      session.topics = session.topics.filter(item => item !== sub)
      ws.serializeAttachment(session)
      this.sql.exec('DELETE FROM topic_progress WHERE client=? AND topic=?', session.client, topic)
      return this.send(ws, { type: 'unsubscribed', topic })
    }
    if (data.type === 'ack') {
      const id = data.deliveryId
      if (!sub || !Number.isSafeInteger(id) || id < 1 || id > sub.sent) return reject('invalid_ack')
      // ACK is cumulative: the subscriber confirms all previously offered messages for this topic.
      const belongs = this.sql.exec('SELECT 1 FROM topic_messages WHERE seq=? AND topic=?', id, topic).toArray().length
      if (belongs) this.sql.exec(
        'UPDATE topic_progress SET seq=MAX(seq,?) WHERE client=? AND topic=?', id, session.client, topic)
      this.deliver(ws, session, sub)
      return
    }
    if (Object.keys(data).length !== 2 || !Object.hasOwn(data, 'payload')) return reject('invalid_message')
    const now = Date.now()
    this.sql.exec('DELETE FROM topic_messages WHERE expires<=?', now)
    if (this.sql.exec('SELECT COUNT(*) AS count FROM topic_messages').one().count >= MAX_BUFFER)
      return reject('buffer_full')
    this.sql.exec('INSERT INTO topic_messages(topic,payload,expires) VALUES(?,?,?)', topic, JSON.stringify(data.payload), now + TTL)
    for (const peer of this.ctx.getWebSockets()) {
      const target = peer.deserializeAttachment()
      const subscribed = target?.topics?.find(item => item.topic === topic)
      if (subscribed) this.deliver(peer, target, subscribed)
    }
    this.send(ws, { type: 'published', topic })
    // Each write prunes old rows; this alarm also prunes them after the last publisher goes quiet.
    await this.ctx.storage.setAlarm(now + TTL)
  }

  webSocketClose(socket, code) {
    socket.close(code === 1005 || code === 1006 ? 1000 : code)
  }

  webSocketError(socket) { socket.close(1011, 'stream error') }

  alarm() {
    this.sql.exec('DELETE FROM topic_messages WHERE expires<=?', Date.now())
  }
}
