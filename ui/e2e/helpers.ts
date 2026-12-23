// The journeys' helpers: the admin's API calls (the key in a header of a request context of its
// own, never the browser's) and a browser session signed in through POST /auth/login.
import { expect, request as playwrightRequest, test, type APIRequestContext, type Page, type WebSocketRoute } from '@playwright/test'
import { spawn, spawnSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { startServer, type Server } from './global-setup'

export const adminKey = (): string => process.env['E2E_ADMIN_KEY']!

/** A name of this journey's own: no other journey sees its project or runs. */
export const unique = (prefix: string): string => `${prefix}-${randomBytes(4).toString('hex')}`

/** The API as a script with a key calls it, on the journeys' server or on base. */
export async function api(key = adminKey(), base = process.env['E2E_BASE_URL']!): Promise<APIRequestContext> {
  return playwrightRequest.newContext({ baseURL: `${base}/api/v1/`, extraHTTPHeaders: { Authorization: `Bearer ${key}` } })
}

/**
 * A journey on a server that leaves its runs to agents (EXECUTION=agent): the journeys' own server
 * executes them itself and refuses an agent's hello with 4410 (W8g-1). The worker starts it once
 * for its journeys and stops it after them; the page's baseURL is that server, and `agentServer`
 * gives its base and admin key. It goes once every journey runs on a test agent (W8g-2).
 */
export const onAgentServer = test.extend<object, { agentServer: Server }>({
  agentServer: [
    // Playwright reads a fixture's dependencies from its first parameter: none here
    async ({}, use) => {
      const server = await startServer('agent')
      try {
        await use(server)
      } finally {
        await server.stop()
      }
    },
    { scope: 'worker', timeout: 90_000 },
  ],
  baseURL: async ({ agentServer }, use) => use(agentServer.base),
})

export async function createProject(client: APIRequestContext, name: string, command: string[] = ['just', 'check']): Promise<void> {
  const response = await client.post('projects', { data: { name, image: 'example.com/builder/go:1', recipes: [{ name: 'check', command, timeoutSeconds: 600, kind: 'check' }] } })
  expect(response.status(), await response.text()).toBe(201)
}

/** What a checkout of builderRun holds and where its run goes; the journeys' server's `check` by default. */
export interface BuilderRunOptions {
  recipe?: string
  /** The checkout's files by path. */
  files?: Record<string, string>
  server?: { base: string; adminKey: string }
}

/**
 * A step of a recipe that waits until the journey opens it: `wait` is the shell command for the
 * recipe (bounded to a minute), `open` lets it through. The recipe runs on this host (fakedocker).
 */
export function gate(): { wait: string; open: () => void } {
  const file = join(tmpdir(), `builder-ui-e2e-gate-${randomBytes(8).toString('hex')}`)
  return {
    wait: `n=0; until [ -e '${file}' ]; do n=$((n+1)); [ $n -lt 600 ] || exit 9; sleep 0.1; done`,
    open: () => writeFileSync(file, ''),
  }
}

/**
 * Runs `builder run <recipe> --no-follow` (the built CLI, E2E_BUILDER) in a fresh git repository
 * against the server: the CLI snapshots the tree, requests the run and pushes it
 * (B10, B11). Answers the run's id from the CLI's JSON events; removes the repository and the CLI's
 * home afterwards.
 */
export function builderRun(project: string, options: BuilderRunOptions = {}): string {
  const { recipe = 'check', files = { README: 'a checkout of the journeys\n' } } = options
  const { base, adminKey: key } = options.server ?? { base: process.env['E2E_BASE_URL']!, adminKey: adminKey() }
  const work = mkdtempSync(join(tmpdir(), 'builder-ui-e2e-checkout-'))
  const home = mkdtempSync(join(tmpdir(), 'builder-ui-e2e-home-'))
  const environment = {
    ...process.env, HOME: home, XDG_CONFIG_HOME: home, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1',
    GIT_AUTHOR_NAME: 'e2e', GIT_AUTHOR_EMAIL: 'e2e@example.com', GIT_COMMITTER_NAME: 'e2e', GIT_COMMITTER_EMAIL: 'e2e@example.com',
    BUILDER_URL: base, BUILDER_API_KEY: key, BUILDER_PROJECT: project,
  }
  const run = (command: string, ...arguments_: string[]): string => {
    const result = spawnSync(command, arguments_, { cwd: work, env: environment, encoding: 'utf8' })
    expect(result.status, `${command} ${arguments_.join(' ')}: ${result.stdout}${result.stderr}`).toBe(0)
    return result.stdout
  }
  try {
    for (const [path, content] of Object.entries(files)) {
      mkdirSync(dirname(join(work, path)), { recursive: true })
      writeFileSync(join(work, path), content)
    }
    run('git', 'init', '--quiet')
    run('git', 'add', '.')
    run('git', 'commit', '--quiet', '-m', 'start')
    const events = run(resolve(import.meta.dirname, '..', process.env['E2E_BUILDER']!), 'run', recipe, '--no-follow', '--json')
      .split('\n').filter((line) => line.trim() !== '').map((line) => JSON.parse(line) as { event?: string; run?: string })
    const requested = events.find((event) => event.event === 'requested')
    expect(requested?.run, events.map((event) => JSON.stringify(event)).join('\n')).toBeDefined()
    return requested!.run!
  } finally {
    for (const directory of [work, home]) rmSync(directory, { recursive: true, force: true })
  }
}

/** Requests a run; with a ref it is queued at once, without one it waits for its push. */
export async function requestRun(client: APIRequestContext, project: string, ref?: string): Promise<string> {
  const response = await client.post('runs', { data: { project, recipe: 'check', ...(ref === undefined ? {} : { ref }) } })
  expect(response.status(), await response.text()).toBe(201)
  return ((await response.json()) as { id: string }).id
}

export async function cancelRun(client: APIRequestContext, id: string): Promise<void> {
  const response = await client.post(`runs/${id}/cancel`)
  expect(response.status(), await response.text()).toBe(200)
}

/** Issues a key of the role and answers its secret. */
export async function issueKey(client: APIRequestContext, role: 'admin' | 'member'): Promise<string> {
  const response = await client.post('keys', { data: { name: unique(role), role } })
  expect(response.status(), await response.text()).toBe(201)
  return ((await response.json()) as { key: string }).key
}

/** Signs the page's browser in with a key, as the sign-in page does. */
export async function signIn(page: Page, key = adminKey()): Promise<void> {
  const response = await page.request.post('/auth/login', { data: { key } })
  expect(response.status()).toBe(200)
}

/**
 * Waits through the API until the run reached the state: how long the server's executor takes is
 * not the page's to judge, what the page shows after it is (then within the default 5 s).
 */
export async function awaitState(client: APIRequestContext, id: string, state: string): Promise<void> {
  await expect.poll(async () => ((await (await client.get(`runs/${id}`)).json()) as { state: string }).state, { timeout: 30_000 }).toBe(state)
}

/**
 * Connects an agent with the key (test/fakeagent, E2E_FAKEAGENT): it says hello with two slots and
 * holds the connection until stopped, which ends it, so the server records the agent as gone. env
 * is what else the agent reads, such as the units it takes (test/fakeagent/units.go).
 */
export async function connectAgent(key: string, base = process.env['E2E_BASE_URL']!, env: Record<string, string> = {}): Promise<{ drain: () => void; stop: () => Promise<void> }> {
  const agent = spawn(resolve(import.meta.dirname, '..', process.env['E2E_FAKEAGENT']!), [], {
    env: { ...process.env, ...env, FAKEAGENT_URL: base, FAKEAGENT_KEY: key }, stdio: ['ignore', 'pipe', 'pipe'],
  })
  await new Promise<void>((connected, fail) => {
    let output = ''
    agent.stdout.on('data', (chunk: Buffer) => {
      output += chunk.toString()
      if (output.includes('connected')) connected()
    })
    agent.stderr.on('data', (chunk: Buffer) => (output += chunk.toString()))
    agent.on('exit', (code) => fail(new Error(`the agent ended (${code}) before its welcome: ${output}`)))
  })
  return {
    drain: () => void agent.kill('SIGUSR1'),
    stop: async () => {
      if (agent.exitCode !== null || agent.signalCode !== null) return
      agent.kill('SIGTERM')
      await new Promise((done) => agent.once('exit', done))
    },
  }
}

export interface Frame { id: string; op?: string; target?: string; params?: Record<string, unknown>; body?: { id?: string }; idempotencyKey?: string }

/**
 * Routes the live socket through the test: `sent` sees every frame the page sends and may answer it
 * itself (returning true keeps it from the server); `answered` sees every answer of the server
 * to a frame the page sent and may hold it back (returning true), with the page's socket; `pushed`
 * sees every push of a subscription after its answer, with the subscribe frame, and may delay it
 * (pushes reach the page in their order, a delayed one holding back those after it).
 */
export async function hookSocket(page: Page, hooks: {
  sent?: (frame: Frame, page: WebSocketRoute) => boolean
  answered?: (request: Frame, answer: { id: string }, page: WebSocketRoute) => boolean | Promise<boolean>
  pushed?: (subscribe: Frame) => Promise<void>
}): Promise<void> {
  await page.routeWebSocket(/\/api\/v1\/socket/, (socket) => {
    const server = socket.connectToServer()
    const requests = new Map<string, Frame>()
    const subscriptions = new Map<string, Frame>()
    let delivered = Promise.resolve()
    socket.onMessage((message) => {
      const frame = typeof message === 'string' ? (JSON.parse(message) as Frame) : undefined
      if (frame !== undefined) {
        requests.set(frame.id, frame)
        if (hooks.sent?.(frame, socket) === true) return
      }
      server.send(message)
    })
    server.onMessage(async (message) => {
      if (typeof message === 'string') {
        // an answer carries the id of its request (a subscribe's, its subscription too); a push, its subscription as sub
        const answer = JSON.parse(message) as { id?: string; subscription?: string; sub?: string }
        const request = answer.id === undefined ? undefined : requests.get(answer.id)
        if (request?.op === 'subscribe' && answer.subscription !== undefined) subscriptions.set(answer.subscription, request)
        const subscribe = answer.sub === undefined ? undefined : subscriptions.get(answer.sub)
        if (subscribe !== undefined && hooks.pushed !== undefined) {
          const before = delivered
          delivered = (async () => {
            await before
            await hooks.pushed!(subscribe)
            socket.send(message)
          })()
          return
        }
        if (request !== undefined && hooks.answered !== undefined && (await hooks.answered(request, answer as { id: string }, socket))) return
      }
      socket.send(message)
    })
  })
}
