const enc = new TextEncoder()
const dec = new TextDecoder('utf-8', { fatal: true })
export const MAX_PACKET = 512
export function join(a, b) {
  const bytes = new Uint8Array(a.length + b.length)
  bytes.set(a)
  bytes.set(b, a.length)
  return bytes
}
export function frames(bytes) {
  const packets = []
  let p = 0
  while (p + 1 < bytes.length) {
    let n = bytes[p + 1] & 127
    let head = 2
    if (bytes[p + 1] & 128) {
      if (p + 2 >= bytes.length) break
      const next = bytes[p + 2]
      if (next === 0 || next & 128) throw Error('invalid length')
      n += next * 128
      head++
    }
    if (n + head > MAX_PACKET) throw Error('size limit')
    if (p + head + n > bytes.length) break
    packets.push({ header: bytes[p], body: bytes.subarray(p + head, p + head + n) })
    p += head + n
  }
  return { packets, rest: bytes.subarray(p) }
}
export function reader(bytes) {
  let p = 0
  function byte() {
    if (p >= bytes.length) throw Error('short packet')
    return bytes[p++]
  }
  function word() { return byte() * 256 + byte() }
  function str() {
    const n = word()
    if (p + n > bytes.length) throw Error('short string')
    const s = dec.decode(bytes.subarray(p, p += n))
    if (s.includes('\u0000')) throw Error('invalid string')
    return s
  }
  return { byte, word, str, done: () => p === bytes.length }
}
export function publish(name, payload) {
  const topic = enc.encode(name)
  const n = topic.length + 3
  const size = n < 128 ? [n] : [(n & 127) | 128, n >> 7]
  return Uint8Array.of(0x30, ...size, topic.length >> 8, topic.length & 255, ...topic, payload === '1' ? 49 : 48)
}
