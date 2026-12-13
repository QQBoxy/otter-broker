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
  const url = new URL('/v1/ws', await worker.url)
  url.protocol = 'wss:'
  const child = spawn(process.execPath, ['test/topic-smoke.mjs', url.href], { stdio: 'inherit',
    env: { ...process.env, BROKER_TOKEN: 'local-fixture-token-topic-only-99999' } })
  const [code] = await once(child, 'exit')
  process.exitCode = code ?? 1
} finally {
  await worker.dispose()
}
