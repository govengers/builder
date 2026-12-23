// covers: ui/src/pages/Login ui/src/session.ts ui/src/shell internal/authentication
import { expect, test, type Route } from '@playwright/test'
import { adminKey, api, issueKey, signIn } from './helpers'

test('@smoke a key signs the browser in; afterwards no script, URL or storage holds it', async ({ page, context }) => {
  await page.goto('/projects')
  await expect(page).toHaveURL(/\/login\?redirect=(%2F|\/)projects$/)
  await page.getByLabel('API key').fill(adminKey())
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Projects', level: 1 })).toBeVisible()
  expect(page.url()).not.toContain(adminKey())
  await expect(page.getByLabel('API key')).toHaveCount(0)

  const cookies = await context.cookies()
  expect(cookies).toHaveLength(1)
  expect(cookies[0]).toMatchObject({ httpOnly: true, secure: true, sameSite: 'Strict' })
  expect(cookies[0]!.value).not.toContain(adminKey())
  const visible = await page.evaluate(() => [document.cookie, JSON.stringify({ ...localStorage }), JSON.stringify({ ...sessionStorage })].join('|'))
  expect(visible).not.toContain(adminKey())
  expect(visible).not.toContain(cookies[0]!.value)

  // the socket is signed in by the cookie: the live status turns live
  await expect(page.getByRole('status').filter({ hasText: 'live' })).toBeVisible()

  await page.getByRole('button', { name: 'Sign out' }).click()
  await expect(page).toHaveURL(/\/login/)
  expect((await page.request.get('/api/v1/projects')).status()).toBe(401)
})

test('an unknown key is refused with a sentence and the field emptied', async ({ page }) => {
  await page.goto('/login')
  await expect(page.getByLabel('API key')).toBeFocused()
  await page.getByLabel('API key').fill('bld_not-a-key')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByText('This key is unknown or revoked.')).toBeVisible()
  await expect(page.getByLabel('API key')).toHaveValue('')
  await expect(page.getByLabel('API key')).toBeFocused()
  expect((await page.context().cookies())).toHaveLength(0)
})

test('a member sees projects but may not create one', async ({ page }) => {
  const member = await issueKey(await api(), 'member')
  await page.goto('/login?redirect=/projects')
  await page.getByLabel('API key').fill(member)
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Projects', level: 1 })).toBeVisible()
  await expect(page.getByRole('button', { name: 'New project' })).toHaveCount(0)
})

test('a sign-out the server did not confirm keeps the page, says so and tries again', async ({ page }) => {
  await signIn(page)
  await page.goto('/projects')
  await expect(page.getByRole('heading', { name: 'Projects', level: 1 })).toBeVisible()
  // a paused server (B81) answers 503 to the sign-out and to the read-back of who is signed in
  let refuse = true
  const paused = async (route: Route): Promise<void> => {
    if (refuse) await route.fulfill({ status: 503, contentType: 'application/json', body: '{"code":"internal","message":"internal error"}', headers: { 'Retry-After': '5' } })
    else await route.continue()
  }
  await page.route('/auth/logout', paused)
  await page.route('/auth/me', paused)
  await page.getByRole('button', { name: 'Sign out' }).click()
  // at once, not after the pause: one read-back, no wait for the server's return
  await expect(page.getByText('The sign-out failed: the server waits for its database')).toBeVisible({ timeout: 3000 })
  await expect(page.getByRole('button', { name: 'Sign out' })).not.toHaveAttribute('aria-busy', 'true')
  await expect(page).toHaveURL(/\/projects$/)
  await expect(page.getByText(/· admin/)).toBeVisible() // the identity stays
  expect((await page.request.get('/api/v1/projects')).status()).toBe(200)

  refuse = false
  await page.getByRole('button', { name: 'Try again' }).click()
  await expect(page).toHaveURL(/\/login/)
  expect((await page.request.get('/api/v1/projects')).status()).toBe(401)
})

test('an admin reaches every page from the top bar of a phone, and no page scrolls sideways', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 })
  await signIn(page)
  await page.goto('/')
  const nav = page.getByRole('navigation', { name: 'Main' })
  const sideways = () => page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)
  const pages = [['Insights', 'Insights'], ['Projects', 'Projects'], ['Keys', 'API keys'], ['Fleet', 'Fleet'], ['Live', 'Live runs']] as const
  for (const [name, heading] of pages) {
    const tab = nav.getByRole('link', { name, exact: true })
    await expect(tab).toBeInViewport({ ratio: 1 })
    await tab.click()
    await expect(tab).toHaveAttribute('aria-current', 'page')
    await expect(page.getByRole('heading', { name: heading, exact: true })).toBeVisible()
    await expect.poll(sideways, { message: `the ${name} page` }).toBe(0)
  }
  await expect(page.getByRole('button', { name: 'Sign out' })).toBeInViewport({ ratio: 1 })
  // a short page fills the screen under the bar's two rows and no more
  await page.goto('/nowhere')
  await expect(page.locator('[data-page="notFound"]')).toBeVisible()
  await expect.poll(() => page.evaluate(() => document.documentElement.scrollHeight - document.documentElement.clientHeight)).toBe(0)
})
