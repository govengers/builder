// covers: ui/src/pages/Login ui/src/session.ts internal/authentication internal/testissuer test/fakeissuer
// Single sign-on (design B159): a server of its own with a test identity provider, whose one user
// is an admin.
import { expect, test } from '@playwright/test'
import { spawn, type ChildProcess } from 'node:child_process'
import { createServer } from 'node:net'
import { resolve } from 'node:path'
import { startServer, type Server } from './global-setup'

/** A port nothing listens on now: the server has to know its external URL before it starts. */
function freePort(): Promise<string> {
  return new Promise((found, fail) => {
    const probe = createServer().once('error', fail)
    probe.listen(0, '127.0.0.1', () => {
      const address = probe.address()
      probe.close(() => found(String(typeof address === 'object' && address !== null ? address.port : 0)))
    })
  })
}

let provider: ChildProcess
let server: Server

test.beforeAll(async () => {
  provider = spawn(resolve(import.meta.dirname, '..', process.env['E2E_FAKEISSUER']!), [], { stdio: ['ignore', 'pipe', 'inherit'] })
  const issuer = await new Promise<string>((named, fail) => {
    provider.stdout!.once('data', (line: Buffer) => named(line.toString().trim()))
    provider.once('exit', (code) => fail(new Error(`the issuer exited (${code})`)))
  })
  const port = await freePort()
  server = await startServer('agent', port, {
    OIDC_ISSUER: issuer, OIDC_CLIENT_ID: 'builder', OIDC_CLIENT_SECRET: 'test-client-secret', EXTERNAL_URL: `http://localhost:${port}`,
  })
})

test.afterAll(async () => {
  await server?.stop()
  provider?.kill('SIGTERM')
})

test('a deep link signs in without any form; a sign-out stays out until the button', async ({ page, context }) => {
  await page.goto(`${server.base}/projects`)
  await expect(page.getByRole('heading', { name: 'Projects', level: 1 })).toBeVisible()
  await expect(page).toHaveURL(`${server.base}/projects`)
  await expect(page.getByText(/alex · admin/)).toBeVisible()
  expect(await context.cookies()).toMatchObject([{ httpOnly: true, sameSite: 'Lax' }])
  await expect(page.getByRole('status').filter({ hasText: 'live' })).toBeVisible()

  const other = await context.newPage()
  await other.goto(`${server.base}/keys`)
  await expect(other.locator('[data-key="alex"] [data-single-sign-on]')).toBeVisible()

  await page.getByRole('button', { name: 'Sign out' }).click()
  await expect(page).toHaveURL(`${server.base}/login?signedOut=1`)
  await expect(page.getByText('You are signed out of builder.')).toBeVisible()
  // the other tab follows and is not signed in again
  await expect(other.getByText('Use an API key')).toBeVisible()
  expect((await page.request.get(`${server.base}/auth/me`)).status()).toBe(401)

  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Live runs' })).toBeVisible()
})

test('a failed sign-in says why and the API key form still works', async ({ page }) => {
  await page.goto(`${server.base}/login?code=no_role`)
  await expect(page.getByText('Your account has no role in builder.')).toBeVisible()
  await expect(page.getByLabel('API key')).toHaveCount(0)
  await page.getByRole('button', { name: 'Use an API key' }).click()
  await expect(page.getByLabel('API key')).toBeFocused()
  await page.getByLabel('API key').fill(server.adminKey)
  await page.getByRole('button', { name: 'Sign in with this key' }).click()
  await expect(page.getByRole('heading', { name: 'Live runs' })).toBeVisible()
})

test('a sign-in another tab finished goes on; a failed one keeps the page it was for', async ({ page }) => {
  await page.goto(`${server.base}/login?code=no_role`)
  await page.evaluate(() => sessionStorage.setItem('builder.returnTo', '/projects'))
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page).toHaveURL(`${server.base}/projects`)

  await page.goto(`${server.base}/login?code=state_mismatch`)
  await expect(page).toHaveURL(`${server.base}/projects`)
})
