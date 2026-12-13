import { DurableObject } from 'cloudflare:workers'
import { pilotCredentials } from './pilot-auth.js'
import { TopicRelay, topicUpgrade } from './topics.js'

const ID = /^[A-Za-z0-9_-]{1,64}$/
const TOKEN = /^[A-Za-z0-9._~+/=-]{24,256}$/
const ROUTE = /^\/devices\/([A-Za-z0-9_-]{1,64})\/(commands|results|events|stream)(?:\/([A-Za-z0-9_-]{1,64}))?$/
const encoder = new TextEncoder()
const HISTORY = 256
const MAX_PENDING = 64
const MAX_BODY = 4096
const STREAM_ROLE = 'x-otter-internal-stream-role'

function json(body, status = 200) {
  return Response.json(body, { status, headers: { 'Cache-Control': 'no-store' } })
}
function fail(error, status) { return json({ error }, status) }
function route(req) {
  const match = ROUTE.exec(new URL(req.url).pathname)
  if (!match) return null
  const [, deviceId, collection, commandId] = match
  const key = [req.method, collection, commandId ? 'item' : 'list'].join(' ')
  switch (key) {
    case 'GET commands list': return { deviceId, op: 'pending', role: 'device' }
    case 'PUT commands item': return { deviceId, commandId, op: 'command', role: 'backend' }
    case 'PUT results item': return { deviceId, commandId, op: 'result', role: 'device' }
    case 'GET results item': return { deviceId, commandId, op: 'result-status', role: 'backend' }
    case 'GET events list': return { deviceId, op: 'events', role: 'backend' }
    case 'GET stream list': return { deviceId, op: 'stream', role: 'stream' }
    default: return null
  }
}
async function authConfig(env) {
  // Never fall back to the pilot if even one permanent credential is configured.
  if (env.BACKEND_TOKEN === undefined && env.DEVICE_TOKENS_JSON === undefined)
    return pilotCredentials(env.PASSWORD)
  try {
    if (!TOKEN.test(env.BACKEND_TOKEN ?? '')) return null
    const devices = JSON.parse(env.DEVICE_TOKENS_JSON ?? 'null')
    if (!devices || typeof devices !== 'object' || Array.isArray(devices)) return null
    const entries = Object.entries(devices)
    const configured = new Set([env.BACKEND_TOKEN])
    for (const [id, token] of entries) {
      if (!ID.test(id) || typeof token !== 'string' || !TOKEN.test(token) || configured.has(token)) return null
      configured.add(token)
    }
    return { backend: env.BACKEND_TOKEN, devices: new Map(entries) }
  } catch { return null }
}
async function equal(a, b) {
  const hash = s => crypto.subtle.digest('SHA-256', encoder.encode(s))
  const [x, y] = await Promise.all([hash(a), hash(b)])
  return crypto.subtle.timingSafeEqual(x, y)
}

export default {
  async fetch(req, env) {
    if (req.method === 'GET' && new URL(req.url).pathname === '/health') return json({ ok: true })
    if (new URL(req.url).pathname === '/v1/ws') return topicUpgrade(req, env, equal)
    const target = route(req)
    if (!target) return fail('not_found', 404)
    const auth = await authConfig(env)
    if (!auth) return fail('auth_not_configured', 503)
    const match = /^Bearer ([^ ]+)$/i.exec(req.headers.get('Authorization') ?? '')
    if (!match) return fail('unauthorized', 401)
    const token = match[1]
    if (!TOKEN.test(token)) return fail('forbidden', 403)
    const deviceToken = auth.devices.get(target.deviceId)
    const backend = target.role !== 'device' && await equal(token, auth.backend)
    if (!backend && (target.role === 'backend' || !deviceToken || !await equal(token, deviceToken)))
      return fail('forbidden', 403)
    if (!deviceToken) return fail('device_not_found', 404)

    // Secrets are checked at the public entry point and never forwarded to storage.
    const headers = new Headers(req.headers)
    headers.delete('Authorization')
    headers.delete(STREAM_ROLE)
    if (target.op === 'stream') headers.set(STREAM_ROLE, backend ? 'backend' : 'device')
    return env.BROKER.getByName('device-relay:v1:' + target.deviceId).fetch(new Request(req, { headers }))
  },
}

async function requestBody(req, kind) {
  if (!/^application\/json(?:\s*;|$)/i.test(req.headers.get('Content-Type') ?? '') || !req.body)
    return { error: fail('expected_json', 415) }
  const reader = req.body.getReader()
  const bytes = new Uint8Array(MAX_BODY)
  let size = 0
  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      if (value.length > MAX_BODY - size) {
        await reader.cancel()
        return { error: fail('body_too_large', 413) }
      }
      bytes.set(value, size)
      size += value.length
    }
    const data = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes.subarray(0, size)))
    if (!data || typeof data !== 'object' || Array.isArray(data)) return { error: fail('invalid_body', 400) }
    if (kind === 'command' && typeof data.type === 'string' && ID.test(data.type))
      return { value: { type: data.type, payload: data.payload ?? null } }
    if (kind === 'result' && typeof data.ok === 'boolean')
      return { value: { ok: data.ok, payload: data.payload ?? null } }
    return { error: fail('invalid_body', 400) }
  } catch { return { error: fail('invalid_body', 400) } }
  finally { reader.releaseLock() }
}

export class Broker extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env)
    this.sql = ctx.storage.sql
    this.sql.exec(`CREATE TABLE IF NOT EXISTS events (
      cursor INTEGER PRIMARY KEY AUTOINCREMENT,
      event TEXT NOT NULL
    )`)
    this.sql.exec(`CREATE TABLE IF NOT EXISTS commands (
      id TEXT PRIMARY KEY,
      command_event TEXT NOT NULL,
      command_cursor INTEGER NOT NULL,
      result_event TEXT,
      result_cursor INTEGER
    )`)
    this.sql.exec('CREATE INDEX IF NOT EXISTS pending_commands ON commands(command_cursor) WHERE result_event IS NULL')
    this.sql.exec('CREATE INDEX IF NOT EXISTS completed_commands ON commands(result_cursor) WHERE result_cursor IS NOT NULL')
  }

  topicRelay() {
    return this.topics ??= new TopicRelay(this.ctx)
  }

  webSocketMessage(ws, raw) {
    // Existing device-relay streams are server-push only.
    if (ws.deserializeAttachment()?.client) return this.topicRelay().message(ws, raw)
    ws.close(1008, 'read-only stream')
  }

  alarm() {
    this.topicRelay().alarm()
  }

  async fetch(req) {
    if (new URL(req.url).pathname === '/v1/ws') return this.topicRelay().connect(req)
    const target = route(req)
    if (!target) return fail('not_found', 404)
    const url = new URL(req.url)
    const { op, commandId } = target
    if (op === 'pending') {
      const commands = this.sql.exec('SELECT command_event FROM commands WHERE result_event IS NULL ORDER BY command_cursor LIMIT 5')
        .toArray().map(row => JSON.parse(row.command_event))
      // A small first page keeps the polling response practical for low-memory devices.
      return json({ commands: commands.slice(0, 4), hasMore: commands.length > 4 })
    }
    if (op === 'result-status') {
      const row = this.getCommand(commandId)
      if (!row) return fail('command_not_found', 404)
      return json(row.result_event
        ? { status: 'reported', result: JSON.parse(row.result_event) }
        : { status: 'pending', result: null })
    }
    if (op === 'events' || op === 'stream') return this.readEvents(req, url, op)
    const { value, error } = await requestBody(req, op)
    if (error) return error
    const outcome = this.ctx.storage.transactionSync(() => this.mutate(target, value))
    if (outcome.error) return fail(outcome.error, outcome.status)
    if (!outcome.duplicate) {
      const frame = JSON.stringify({ type: 'event', event: outcome.event })
      const sockets = op === 'result' ? this.ctx.getWebSockets('backend') : this.ctx.getWebSockets()
      for (const socket of sockets) {
        try { socket.send(frame) } catch {
          try { socket.close(1011, 'delivery failed; reconnect with cursor') } catch {}
        }
      }
    }
    return json({ event: outcome.event, duplicate: outcome.duplicate }, outcome.duplicate ? 200 : 201)
  }

  getCommand(id) {
    return this.sql.exec('SELECT command_event, result_event FROM commands WHERE id = ?', id).toArray()[0]
  }

  mutate({ op, deviceId, commandId }, value) {
    const row = this.getCommand(commandId)
    if (op === 'result' && !row) return { error: 'command_not_found', status: 404 }
    const original = op === 'command' ? row?.command_event : row?.result_event
    if (original) {
      const event = JSON.parse(original)
      return JSON.stringify(event.data) === JSON.stringify(value)
        ? { event, duplicate: true } : { error: 'id_conflict', status: 409 }
    }
    if (op === 'command' && this.sql.exec('SELECT COUNT(*) AS n FROM commands WHERE result_event IS NULL').one().n >= MAX_PENDING)
      return { error: 'device_queue_full', status: 409 }

    const { cursor } = this.sql.exec("INSERT INTO events(event) VALUES ('') RETURNING cursor").one()
    const event = { cursor, kind: op, deviceId, commandId, at: new Date().toISOString(), data: value }
    const serialized = JSON.stringify(event)
    this.sql.exec('UPDATE events SET event = ? WHERE cursor = ?', serialized, cursor)
    if (op === 'command')
      this.sql.exec('INSERT INTO commands(id, command_event, command_cursor) VALUES (?, ?, ?)', commandId, serialized, cursor)
    else
      this.sql.exec('UPDATE commands SET result_event = ?, result_cursor = ? WHERE id = ?', serialized, cursor, commandId)
    this.sql.exec('DELETE FROM events WHERE cursor <= ?', cursor - HISTORY)
    this.sql.exec('DELETE FROM commands WHERE result_cursor <= ?', cursor - HISTORY)
    return { event, duplicate: false }
  }

  readEvents(req, url, op) {
    const stream = op === 'stream'
    if (stream && req.headers.get('Upgrade')?.toLowerCase() !== 'websocket') return fail('websocket_required', 426)
    const { oldestCursor, latestCursor } = this.sql.exec(
      'SELECT COALESCE(MIN(cursor), 0) AS oldestCursor, COALESCE(MAX(cursor), 0) AS latestCursor FROM events').one()
    const raw = url.searchParams.get('after') ?? (stream ? String(latestCursor) : '0')
    const after = Number(raw)
    if (!/^\d+$/.test(raw) || !Number.isSafeInteger(after)) return fail('invalid_cursor', 400)
    if (after > latestCursor) return json({ error: 'cursor_ahead', latestCursor }, 409)
    if (oldestCursor > 0 && after < oldestCursor - 1)
      return json({ error: 'cursor_expired', oldestCursor, latestCursor, resumeAfter: oldestCursor - 1 }, 410)

    const role = stream ? req.headers.get(STREAM_ROLE) : null
    if (stream && role !== 'device' && role !== 'backend') return fail('forbidden', 403)
    const take = stream ? HISTORY : 50
    const rows = this.sql.exec('SELECT event FROM events WHERE cursor > ? ORDER BY cursor LIMIT ?', after, take + 1).toArray()
    const events = rows.slice(0, take).map(row => JSON.parse(row.event))
    if (!stream) return json({ events, nextCursor: events.at(-1)?.cursor ?? after, hasMore: rows.length > take })
    if (this.ctx.getWebSockets().length >= 16) return fail('too_many_streams', 503)

    // No await between reading the replay and attaching the socket: a write cannot fall between them.
    const [client, server] = Object.values(new WebSocketPair())
    this.ctx.acceptWebSocket(server, [role])
    server.send(JSON.stringify({ type: 'ready', after, latestCursor }))
    for (const event of events) {
      if (role === 'backend' || event.kind === 'command')
        server.send(JSON.stringify({ type: 'event', event }))
    }
    return new Response(null, { status: 101, webSocket: client })
  }

  webSocketClose(socket, code) { socket.close(code === 1005 || code === 1006 ? 1000 : code) }
  webSocketError(socket) { socket.close(1011, 'stream error') }
}
