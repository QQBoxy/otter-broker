import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { unstable_startWorker } from 'wrangler'

const worker = await unstable_startWorker({
  config: 'wrangler.jsonc',
  envFiles: ['test/topics.vars'],
  dev: { remote: false, inspector: { port: 0 }, persist: false, logLevel: 'warn',
    server: { hostname: '127.0.0.1', port: 0, secure: true, httpsKeyPath: process.env.TEST_TLS_KEY, httpsCertPath: process.env.TEST_TLS_CERT } },
})
try {
  const base = await worker.url
  const health = await fetch(new URL('/health', base))
  assert.equal(health.status, 200)
  assert.deepEqual(await health.json(), { ok: true })
  for (const [method, path] of [
    ['GET', '/mqtt'],
    ['GET', '/internal/devices'],
    ['GET', '/internal/devices/events'],
    ['POST', '/internal/device-commands'],
    ['POST', '/internal/vacuum-commands'],
    ['GET', '/devices/sim/commands'],
    ['PUT', '/devices/sim/commands/sample'],
    ['GET', '/devices/sim/results/sample'],
    ['PUT', '/devices/sim/results/sample'],
    ['GET', '/devices/sim/events'],
    ['GET', '/devices/sim/stream'],
  ]) {
    const response = await fetch(new URL(path, base), { method })
    assert.equal(response.status, 404, method + ' ' + path)
    assert.deepEqual(await response.json(), { error: 'not_found' })
  }
  console.log('PASS: health works; removed and internal routes return 404')

  const url = new URL('/v1/ws', base)
  url.protocol = 'wss:'
  const child = spawn(process.execPath, ['test/topic-smoke.mjs', url.href], { stdio: 'inherit',
    env: { ...process.env, BROKER_TOKEN: 'local-fixture-token-topic-only-99999' } })
  const [code] = await once(child, 'exit')
  process.exitCode = code ?? 1
} finally {
  await worker.dispose()
}
