// covers: ui/src/pages/Keys
import { expect, test } from '@playwright/test'
import { api, signIn, unique } from './helpers'

test('an admin creates an agent key and sees its secret once; the key signs no browser in', async ({ page }) => {
  await signIn(page)
  await page.goto('/keys')
  await expect(page.getByRole('heading', { name: 'API keys', level: 1 })).toBeVisible()
  const name = unique('agent')
  await page.getByRole('button', { name: 'New key' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('Name').fill(name)
  await dialog.getByLabel('Role').selectOption('agent')
  await dialog.getByRole('button', { name: 'Create key' }).click()
  await expect(dialog.getByText('it is shown this once')).toBeVisible()
  const secret = await dialog.locator('input[name="issuedKey"]').inputValue()
  expect(secret.length).toBeGreaterThan(20)
  // the dialog holds it until the admin says it is copied; then nothing on the page shows it
  await dialog.getByRole('button', { name: 'I copied it' }).click()
  await expect(page.getByRole('dialog')).toHaveCount(0)
  const row = page.locator(`[data-key="${name}"]`)
  await expect(row).toContainText('agent')
  expect(await page.content()).not.toContain(secret)
  // an agent key dials only the agents' socket (B82)
  const refused = await page.request.post('/auth/login', { data: { key: secret }, headers: { Origin: new URL(page.url()).origin } })
  expect(refused.status()).toBe(401)
})

test('an admin revokes a member key behind a confirmation; the member\'s browser goes to sign-in', async ({ page, browser }) => {
  const name = unique('member')
  const issued = await (await api()).post('keys', { data: { name, role: 'member' } })
  expect(issued.status()).toBe(201)
  const member = ((await issued.json()) as { key: string }).key
  // the member's own browser, signed in; a member has no Keys tab
  const other = await browser.newContext()
  const memberPage = await other.newPage()
  await signIn(memberPage, member)
  await memberPage.goto('/projects')
  await expect(memberPage.getByRole('heading', { name: 'Projects', level: 1 })).toBeVisible()
  await expect(memberPage.getByRole('link', { name: 'Keys' })).toHaveCount(0)

  await signIn(page)
  await page.goto('/keys')
  const row = page.locator(`[data-key="${name}"]`)
  const revoke = row.getByRole('button', { name: `Revoke ${name}` })
  await revoke.click()
  await page.getByRole('dialog').getByRole('button', { name: 'Keep it' }).click()
  await expect(page.getByRole('dialog')).toHaveCount(0)
  await expect(row).not.toHaveAttribute('data-revoked')
  await revoke.click()
  await page.getByRole('dialog').getByRole('button', { name: 'Revoke' }).click()
  await expect(page.getByText(`The member key ${name} is revoked.`)).toBeVisible()
  await expect(row).toHaveAttribute('data-revoked', 'true')
  await expect(revoke).toHaveCount(0)
  // the revocation is pushed (B1): the member's socket closes with 4401 and its page goes to sign-in
  await expect(memberPage).toHaveURL(/\/login/)
  await other.close()
})
