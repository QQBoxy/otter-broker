// Pilot only: the public test window ends at 11:30 Taipei on 2026-12-13.
// Permanent auth (BACKEND_TOKEN/DEVICE_TOKENS_JSON) does not use this path.
export const PILOT_EXPIRES_AT = Date.parse('2026-12-13T03:30:00Z')
export const PILOT_DEVICES = ['sim-20261213-relay-a', 'sim-20261213-relay-b']
const UTF8 = new TextEncoder()

export async function pilotCredentials(password, now = Date.now()) {
  if (now >= PILOT_EXPIRES_AT || typeof password !== 'string' || password.length < 18) return null
  const key = await crypto.subtle.importKey('raw', UTF8.encode(password), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign'])
  async function token(label) {
    const sig = await crypto.subtle.sign('HMAC', key, UTF8.encode('otter-relay-pilot-20261213/v1/' + label))
    return Array.from(new Uint8Array(sig), b => b.toString(16).padStart(2, '0')).join('')
  }
  return {
    backend: await token('backend'),
    devices: new Map(await Promise.all(PILOT_DEVICES.map(async id => [id, await token('device/' + id)]))),
  }
}
