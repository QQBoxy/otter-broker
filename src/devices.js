const channels = {
  fan: { input: 'duckfan/power/inTopic', output: 'duckfan/power/outTopic', query: 'getPower', snapshot: 'powerState', max: 1 },
  power: { input: 'nightlight/switch/inTopic', output: 'nightlight/switch/outTopic', query: 'getPower', snapshot: 'powerState', max: 1 },
  brightness: { input: 'nightlight/brightness/inTopic', output: 'nightlight/brightness/outTopic', query: 'getBrightness', snapshot: 'brightnessState', max: 255 },
}
const channelNames = Object.keys(channels)
const viewerTag = 'cloud-otter:viewer'
const commandTimeoutMs = 4_000
const validValue = (channel, value) => Number.isInteger(value) && value >= 0 && value <= channel.max

export class Devices {
  constructor(ctx, publish) {
    this.ctx = ctx
    this.sql = ctx.storage.sql
    this.publish = publish
    this.pending = new Map()
    this.queues = new Map()
    this.sql.exec(`CREATE TABLE IF NOT EXISTS device_readings (
      channel TEXT PRIMARY KEY, connection TEXT NOT NULL, value INTEGER NOT NULL
    )`)
  }

  subscribed(peer, topic) {
    const name = channelNames.find(key => channels[key].input === topic)
    if (!name) return
    return this.syncChannel(peer, name)
  }

  async syncChannel(peer, name) {
    const session = peer.deserializeAttachment()
    if (session.synced?.includes(name)) return
    session.synced = [...(session.synced ?? []), name]
    peer.serializeAttachment(session)
    this.changed()
    const channel = channels[name]
    if (!await this.publish(channel.input, { type: channel.query })) {
      const active = peer.deserializeAttachment()
      if (active?.synced) {
        active.synced = active.synced.filter(key => key !== name)
        peer.serializeAttachment(active)
      }
    }
  }

  unsubscribed(peer, session, topic) {
    const name = channelNames.find(key => channels[key].input === topic)
    if (name) {
      this.sql.exec('DELETE FROM device_readings WHERE channel=? AND connection=?', name, this.connection(peer))
      session.synced = session.synced?.filter(key => key !== name)
    }
    peer.serializeAttachment(session)
    if (name) this.disconnected()
  }

  subscribers(name) {
    return this.ctx.getWebSockets().filter(peer => {
      const session = peer.deserializeAttachment()
      return peer.readyState === WebSocket.OPEN && !session?.inactive &&
        session?.topics?.some(({ topic }) => topic === channels[name].input)
    })
  }

  reading(name) {
    const row = this.sql.exec('SELECT connection,value FROM device_readings WHERE channel=?', name).toArray()[0]
    return row && this.subscribers(name).some(peer => this.connection(peer) === row.connection)
      ? row.value : null
  }

  connection(peer) {
    const session = peer.deserializeAttachment()
    return session.generation ?? session.client
  }

  state() {
    const fan = this.reading('fan')
    const power = this.reading('power')
    const brightnessPeers = new Set(this.subscribers('brightness'))
    return {
      fan: { id: 'fan', on: fan === null ? null : fan === 1 },
      light: {
        id: 'night-light',
        online: this.subscribers('power').some(peer => brightnessPeers.has(peer)),
        on: power === null ? null : power === 1,
        brightness: this.reading('brightness'),
        powerPending: this.pending.has('power'),
        brightnessPending: this.pending.has('brightness'),
      },
    }
  }

  reported(peer, topic, payload) {
    const name = channelNames.find(key => channels[key].output === topic)
    if (!name || !this.subscribers(name).includes(peer)) return
    const channel = channels[name]
    if (!validValue(channel, payload?.value) ||
        (payload.type !== undefined && payload.type !== channel.snapshot)) return
    const connection = this.connection(peer)
    this.sql.exec(`INSERT INTO device_readings VALUES (?,?,?)
      ON CONFLICT(channel) DO UPDATE SET connection=excluded.connection,value=excluded.value
      WHERE connection<>excluded.connection OR value<>excluded.value`, name, connection, payload.value)
    const pending = this.pending.get(name)
    if (pending?.peers.includes(peer) && payload.type === undefined && pending.value === payload.value) {
      pending.finish('confirmed')
    } else this.changed()
  }

  disconnected() {
    for (const pending of this.pending.values()) {
      if (!pending.peers.some(pending.connected)) pending.finish('unavailable')
    }
    this.changed()
  }

  command(name, value) {
    if (!Object.hasOwn(channels, name) || !validValue(channels[name], value)) return 'invalid'
    const deadline = Date.now() + commandTimeoutMs
    const next = (this.queues.get(name) ?? Promise.resolve()).then(() => this.send(name, value, deadline))
    this.queues.set(name, next)
    return next.finally(() => {
      if (this.queues.get(name) === next) this.queues.delete(name)
    })
  }

  async send(name, value, deadline) {
    const peers = this.subscribers(name)
    const remaining = deadline - Date.now()
    if (!peers.length || remaining <= 0) return 'unavailable'
    let finish
    const result = new Promise(resolve => { finish = resolve })
    const timer = setTimeout(() => finish('timeout'), remaining)
    this.pending.set(name, {
      value, peers, finish,
      connected: peer => this.subscribers(name).includes(peer),
    })
    try {
      if (!await this.publish(channels[name].input, { value })) return 'unavailable'
      this.changed()
      const outcome = await result
      return name === 'fan' && outcome !== 'confirmed' ? 'published' : outcome
    } finally {
      clearTimeout(timer)
      this.pending.delete(name)
      this.changed()
    }
  }

  broadcast(frame, peer, deduplicate = true) {
    const session = peer.deserializeAttachment()
    if (!session || session.expiresAt <= Date.now()) {
      peer.close(4002, 'Session expired')
      return
    }
    if (peer.readyState !== WebSocket.OPEN || (deduplicate && session.lastFrame === frame)) return
    try {
      peer.send(frame)
      if (deduplicate) peer.serializeAttachment({ ...session, lastFrame: frame })
    } catch {
      peer.close(1011, 'Unable to send state')
    }
  }

  changed() {
    const peers = this.ctx.getWebSockets(viewerTag)
    if (!peers.length) return
    const frame = JSON.stringify({ type: 'devices', ...this.state() })
    for (const peer of peers) this.broadcast(frame, peer)
  }

  vacuumChanged() {
    for (const peer of this.ctx.getWebSockets(viewerTag)) {
      this.broadcast(JSON.stringify({ type: 'vacuum' }), peer, false)
    }
  }

  async watch(request) {
    if (request.headers.get('Upgrade')?.toLowerCase() !== 'websocket') return new Response(null, { status: 426 })
    const expiresAt = Math.min(Number(request.headers.get('X-Session-Expires')), Date.now() + 5 * 60_000)
    const hash = request.headers.get('X-Session-Hash')
    if (!/^[0-9a-f]{64}$/.test(hash ?? '') || !Number.isFinite(expiresAt) || expiresAt <= Date.now()) {
      return new Response(null, { status: 401 })
    }
    const [socket, peer] = Object.values(new WebSocketPair())
    this.ctx.acceptWebSocket(peer, [viewerTag])
    peer.serializeAttachment({ viewer: true, expiresAt, hash })
    this.broadcast(JSON.stringify({ type: 'devices', ...this.state() }), peer)
    // Devices already connected when the Broker was upgraded also need an initial reading.
    for (const name of channelNames) {
      for (const subscriber of this.subscribers(name)) {
        this.ctx.waitUntil(this.syncChannel(subscriber, name))
      }
    }
    return new Response(null, { status: 101, webSocket: socket })
  }

  revoke(hash) {
    const peers = this.ctx.getWebSockets(viewerTag)
    for (const peer of peers) {
      const session = peer.deserializeAttachment()
      if (session?.hash !== hash) continue
      peer.serializeAttachment({ ...session, expiresAt: 0 })
      if (peer.readyState === WebSocket.OPEN) peer.send(JSON.stringify({ type: 'session-ended' }))
      peer.close(4003, 'Session revoked')
    }
  }
}
