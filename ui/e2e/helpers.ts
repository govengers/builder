// The journeys' helpers: the admin's API calls (the key in a header of a request context of its
// own, never the browser's) and a browser session signed in through POST /auth/login.
import { expect, request as playwrightRequest, type APIRequestContext, type Page } from '@playwright/test'
import { spawnSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

export const adminKey = (): string => process.env['E2E_ADMIN_KEY']!

/** A name of this journey's own: no other journey sees its project or runs. */
export const unique = (prefix: string): string => `${prefix}-${randomBytes(4).toString('hex')}`

/** The API as a script with a key calls it. */
export async function api(key = adminKey()): Promise<APIRequestContext> {
  return playwrightRequest.newContext({ baseURL: `${process.env['E2E_BASE_URL']}/api/v1/`, extraHTTPHeaders: { Authorization: `Bearer ${key}` } })
}

export async function createProject(client: APIRequestContext, name: string, command: string[] = ['just', 'check']): Promise<void> {
  const response = await client.post('projects', { data: { name, image: 'example.com/builder/go:1', recipes: [{ name: 'check', command, timeoutSeconds: 600, kind: 'check' }] } })
  expect(response.status(), await response.text()).toBe(201)
}

/** Requests a run that waits for its push and answers its id and push token. */
export async function requestPushedRun(client: APIRequestContext, project: string): Promise<{ id: string; pushToken: string }> {
  const response = await client.post('runs', { data: { project, recipe: 'check' } })
  expect(response.status(), await response.text()).toBe(201)
  return (await response.json()) as { id: string; pushToken: string }
}

/** Pushes a snapshot of one file to the run's ref over the server's git remote, as `builder run` does (B10, B64). */
export function pushSnapshot(project: string, run: { id: string; pushToken: string }): void {
  const work = mkdtempSync(join(tmpdir(), 'builder-ui-e2e-push-'))
  const environment = { ...process.env, GIT_AUTHOR_NAME: 'e2e', GIT_AUTHOR_EMAIL: 'e2e@example.com', GIT_COMMITTER_NAME: 'e2e', GIT_COMMITTER_EMAIL: 'e2e@example.com', GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' }
  const git = (...arguments_: string[]): void => {
    const result = spawnSync('git', arguments_, { cwd: work, env: environment, encoding: 'utf8' })
    expect(result.status, `git ${arguments_.join(' ')}: ${result.stderr}`).toBe(0)
  }
  writeFileSync(join(work, 'README'), 'a snapshot of the journeys\n')
  git('init', '--quiet')
  git('add', 'README')
  git('commit', '--quiet', '-m', 'snapshot')
  const remote = new URL(`/git/${project}.git`, process.env['E2E_BASE_URL'])
  remote.username = run.id
  remote.password = run.pushToken
  git('push', '--quiet', remote.toString(), `HEAD:refs/runs/${run.id}`)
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
