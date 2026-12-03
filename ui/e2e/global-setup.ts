// Starts what the journeys run against and stops it afterwards: the server binary (E2E_SERVER;
// `just ui-e2e` builds it after the UI, so it embeds the production build) on a database that
// E2E_SCRATCHDB creates on the PostgreSQL of the postgrestest launcher, on a port the system
// picks. The journeys reach it as http://localhost:<port>: a browser keeps the session's Secure
// cookie on localhost, so the cookie is tested as it ships.
import { spawn, spawnSync, type ChildProcess } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { resolve } from 'node:path'

/** Resolves with the API's port once the server's startup.listen event names it. */
function started(server: ChildProcess, timeout = 60_000): Promise<string> {
  return new Promise((resolved, fail) => {
    let output = ''
    const timer = setTimeout(() => fail(new Error(`the server named no address within ${timeout / 1000} s:\n${output.slice(-4000)}`)), timeout)
    server.stderr?.on('data', (chunk: Buffer) => {
      output += chunk.toString()
      for (const line of output.split('\n')) {
        try {
          const event = JSON.parse(line) as { name?: string; listen?: { api?: string } }
          if (event.name === 'startup.listen' && event.listen?.api !== undefined) {
            clearTimeout(timer)
            resolved(event.listen.api.split(':').pop()!)
            return
          }
        } catch {
          // not a whole JSON line yet
        }
      }
    })
    server.on('exit', (code) => {
      clearTimeout(timer)
      fail(new Error(`the server exited (${code}) before it started:\n${output.slice(-4000)}`))
    })
  })
}

export default async function setup(): Promise<() => Promise<void>> {
  const binary = process.env['E2E_SERVER']
  const scratch = process.env['E2E_SCRATCHDB']
  if (binary === undefined || scratch === undefined) throw new Error('E2E_SERVER and E2E_SCRATCHDB are not set: run just ui-e2e')
  const database = spawnSync(resolve(import.meta.dirname, '..', scratch), [], { encoding: 'utf8' })
  if (database.status !== 0) throw new Error(`no scratch database: ${database.stderr}`)
  const adminKey = `e2e-admin-${randomBytes(24).toString('hex')}`
  const server = spawn(resolve(import.meta.dirname, '..', binary), [], {
    env: {
      ...process.env,
      DATABASE_URL: database.stdout.trim(), BOOTSTRAP_ADMIN_KEY: adminKey,
      LISTEN_ADDRESS: '127.0.0.1:0', METRICS_ADDRESS: '127.0.0.1:0', READINESS_DELAY_SECONDS: '0',
    },
    stdio: ['ignore', 'ignore', 'pipe'],
  })
  const stop = async (): Promise<void> => {
    if (server.exitCode !== null || server.signalCode !== null) return
    server.kill('SIGTERM')
    await new Promise((done) => server.once('exit', done))
  }
  try {
    const port = await started(server)
    process.env['E2E_BASE_URL'] = `http://localhost:${port}`
    process.env['E2E_ADMIN_KEY'] = adminKey
    return stop
  } catch (error) {
    await stop()
    throw error
  }
}
