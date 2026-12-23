// Starts what the journeys run against and stops it afterwards: the server binary (E2E_SERVER;
// `just ui-e2e` builds it after the UI, so it embeds the production build) on a database that
// E2E_SCRATCHDB creates on the PostgreSQL of the postgrestest launcher, on a port the system
// picks, with a data directory of its own and the end-to-end suite's fake container runtime
// (E2E_FAKEDOCKER, test/fakedocker), which runs a recipe as a process on this host. The journeys reach it as http://localhost:<port>: a browser keeps the session's Secure
// cookie on localhost, so the cookie is tested as it ships.
import { spawn, spawnSync, type ChildProcess } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'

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

/**
 * Resolves once the server serves: it listens as a standby first and answers 503 until it leads
 * its database and ran its startup tasks (design B81), so the journeys wait for /api/ready.
 * The one wait in a setup that has no event for it; bounded.
 */
async function ready(base: string, timeout = 60_000): Promise<void> {
  const deadline = Date.now() + timeout
  let last = 'no answer'
  while (Date.now() < deadline) {
    try {
      const response = await fetch(`${base}/api/ready`)
      if (response.ok) return
      last = `${response.status} ${await response.text()}`
    } catch (error) {
      last = String(error)
    }
    await new Promise((done) => setTimeout(done, 100))
  }
  throw new Error(`the server was not ready within ${timeout / 1000} s: ${last}`)
}

/** A server the journeys run against: its base URL, its bootstrap admin key and its stop. */
export interface Server { base: string; adminKey: string; stop: () => Promise<void> }

/**
 * Starts the server binary on a scratch database of its own, with a data directory of its own, on
 * a port the system picks, and waits until it serves. `server` executes the runs itself (M1's
 * executor over the fake runtime, E2E_FAKEDOCKER); `agent` leaves them to agents (B80), whose
 * hello a `server` server refuses with 4410, so a journey that connects an agent needs one. Its
 * stop removes its temporary directories after the server ended.
 */
export async function startServer(execution: 'server' | 'agent', port = '0', settings: Record<string, string> = {}): Promise<Server> {
  const binary = process.env['E2E_SERVER']
  const scratch = process.env['E2E_SCRATCHDB']
  const fakeDocker = process.env['E2E_FAKEDOCKER']
  if (binary === undefined || scratch === undefined || fakeDocker === undefined || process.env['E2E_BUILDER'] === undefined || process.env['E2E_FAKEAGENT'] === undefined || process.env['E2E_FAKEISSUER'] === undefined) {
    throw new Error('E2E_SERVER, E2E_SCRATCHDB, E2E_FAKEDOCKER, E2E_FAKEAGENT, E2E_FAKEISSUER and E2E_BUILDER are not set: run just ui-e2e')
  }
  const database = spawnSync(resolve(import.meta.dirname, '..', scratch), [], { encoding: 'utf8' })
  if (database.status !== 0) throw new Error(`no scratch database: ${database.stderr}`)
  const adminKey = `e2e-admin-${randomBytes(24).toString('hex')}`
  const data = mkdtempSync(join(tmpdir(), 'builder-ui-e2e-data-'))
  const directories = [data]
  // the agents' server keeps the binaries of units runs: no floor under the free disk of the host
  let runtime: Record<string, string> = { BLOB_DISK_FLOOR_GIBIBYTES: '0' }
  if (execution === 'server') {
    const state = mkdtempSync(join(tmpdir(), 'builder-ui-e2e-docker-'))
    directories.push(state)
    runtime = { DOCKER_BINARY: resolve(import.meta.dirname, '..', fakeDocker), FAKEDOCKER_STATE: state }
  }
  const server = spawn(resolve(import.meta.dirname, '..', binary), [], {
    env: {
      ...process.env,
      DATABASE_URL: database.stdout.trim(), BOOTSTRAP_ADMIN_KEY: adminKey,
      LISTEN_ADDRESS: `127.0.0.1:${port}`, METRICS_ADDRESS: '127.0.0.1:0', READINESS_DELAY_SECONDS: '0',
      DATA_DIRECTORY: data,
      ...runtime,
      // explicit either way: the server's default is agent (W8g), the journeys' runs need M1's executor
      EXECUTION: execution,
      ...settings,
    },
    stdio: ['ignore', 'ignore', 'pipe'],
  })
  const stop = async (): Promise<void> => {
    if (server.exitCode === null && server.signalCode === null) {
      server.kill('SIGTERM')
      await new Promise((done) => server.once('exit', done))
    }
    for (const directory of directories) rmSync(directory, { recursive: true, force: true })
  }
  try {
    const base = `http://localhost:${await started(server)}`
    await ready(base)
    return { base, adminKey, stop }
  } catch (error) {
    await stop()
    throw error
  }
}

/**
 * The journeys' server, which executes their runs itself; a journey that connects an agent starts
 * a server of its own (agentServer in helpers.ts) until every journey runs on a test agent (W8g-2).
 */
export default async function setup(): Promise<() => Promise<void>> {
  const server = await startServer('server')
  process.env['E2E_BASE_URL'] = server.base
  process.env['E2E_ADMIN_KEY'] = server.adminKey
  return server.stop
}
