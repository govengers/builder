// The journeys' helpers: the admin's API calls (the key in a header of a request context of its
// own, never the browser's) and a browser session signed in through POST /auth/login.
import { expect, request as playwrightRequest, type APIRequestContext, type Page } from '@playwright/test'
import { randomBytes } from 'node:crypto'

export const adminKey = (): string => process.env['E2E_ADMIN_KEY']!

/** A name of this journey's own: no other journey sees its project or runs. */
export const unique = (prefix: string): string => `${prefix}-${randomBytes(4).toString('hex')}`

/** The API as a script with a key calls it. */
export async function api(key = adminKey()): Promise<APIRequestContext> {
  return playwrightRequest.newContext({ baseURL: `${process.env['E2E_BASE_URL']}/api/v1/`, extraHTTPHeaders: { Authorization: `Bearer ${key}` } })
}

export async function createProject(client: APIRequestContext, name: string): Promise<void> {
  const response = await client.post('projects', { data: { name, image: 'example.com/builder/go:1', recipes: [{ name: 'check', command: ['just', 'check'], timeoutSeconds: 600, kind: 'check' }] } })
  expect(response.status(), await response.text()).toBe(201)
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
