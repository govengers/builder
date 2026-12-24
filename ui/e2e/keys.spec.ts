// covers: ui/src/pages/Keys
import { expect, test, type Page } from '@playwright/test'
import { api, createProject, hookSocket, signIn, unique, type Frame } from './helpers'

/** Creates a key of the name and role through the page's dialog, up to its answer. */
async function startCreate(page: Page, name: string, role = 'member'): Promise<void> {
  await page.getByRole('button', { name: 'New key' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('Name').fill(name)
  await dialog.getByLabel('Role').selectOption(role)
  await dialog.getByRole('button', { name: 'Create key' }).click()
}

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

test('a create whose answer is lost goes again as the same request; its repeat names the key, revoked after a confirmation', async ({ page }) => {
  const creates: Frame[] = []
  let dropped = false
  await hookSocket(page, {
    sent: (frame) => {
      if (frame.op === 'call' && frame.target === 'createKey') creates.push(frame)
      return false
    },
    answered: (request, _answer, socket) => {
      if (request.target !== 'createKey' || dropped) return false
      dropped = true
      socket.close({ code: 1011, reason: 'the journey loses the answer' }) // the key is made, its answer lost
      return true
    },
  })
  await signIn(page)
  await page.goto('/keys')
  const name = unique('lost')
  await startCreate(page, name)
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByText('The server did not answer.')).toBeVisible()
  // the fields stay as sent until an answer comes: Try again is the same request
  await expect(dialog.getByLabel('Name')).toBeDisabled()
  await expect(dialog.getByLabel('Role')).toBeDisabled()
  await dialog.getByRole('button', { name: 'Try again' }).click()
  // the same request: its id and Idempotency-Key; the server made the key once and keeps no secret
  await expect(dialog.getByText('its secret was shown once and is gone')).toBeVisible()
  expect(creates).toHaveLength(2)
  expect(creates[1]!.idempotencyKey).toBe(creates[0]!.idempotencyKey)
  expect(creates[1]!.body?.id).toBe(creates[0]!.body?.id)
  const id = creates[0]!.body!.id!
  await dialog.getByRole('button', { name: 'Revoke it' }).click()
  await expect(dialog.getByRole('group', { name: 'Revoke the key whose secret was lost' })).toContainText(id)
  await dialog.getByRole('button', { name: 'Revoke', exact: true }).click()
  await expect(page.getByText(`The member key ${name} whose secret was lost is revoked.`)).toBeVisible()
  await expect(page.locator(`[data-key="${name}"]`)).toHaveAttribute('data-revoked', 'true')
})

test('while a create is on its way the dialog stays; its late answer is shown once', async ({ page }) => {
  await hookSocket(page, {
    answered: async (request, answer, socket) => {
      if (request.target !== 'createKey') return false
      await new Promise((resolve) => setTimeout(resolve, 1500))
      socket.send(JSON.stringify(answer))
      return true
    },
  })
  await signIn(page)
  await page.goto('/keys')
  await startCreate(page, unique('slow'))
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByRole('button', { name: 'Cancel' })).toBeDisabled()
  await page.keyboard.press('Escape')
  await expect(dialog).toBeVisible()
  await expect(dialog.getByText('it is shown this once')).toBeVisible()
  expect((await dialog.locator('input[name="issuedKey"]').inputValue()).length).toBeGreaterThan(20)
})

test('an admin who revokes the key of this browser is told so and signed out', async ({ page }) => {
  const name = unique('own')
  const issued = await (await api()).post('keys', { data: { name, role: 'admin' } })
  const own = ((await issued.json()) as { key: string }).key
  await signIn(page, own)
  await page.goto('/keys')
  await page.locator(`[data-key="${name}"]`).getByRole('button', { name: `Revoke ${name}` }).click()
  await expect(page.getByRole('dialog')).toContainText('This browser is signed in with it: this session ends too')
  await page.getByRole('dialog').getByRole('button', { name: 'Revoke' }).click()
  await expect(page).toHaveURL(/\/login/)
})

test('a refused revocation of the last admin key says so', async ({ page }) => {
  // the shared server has several admin keys: the journey plays the server's 409 for the last one
  await hookSocket(page, {
    sent: (frame, socket) => {
      if (frame.op !== 'call' || frame.target !== 'revokeKey') return false
      socket.send(JSON.stringify({ id: frame.id, ok: false, status: 409, error: { code: 'conflict', message: 'conflict' } }))
      return true
    },
  })
  const name = unique('last')
  await (await api()).post('keys', { data: { name, role: 'admin' } })
  await signIn(page)
  await page.goto('/keys')
  const row = page.locator(`[data-key="${name}"]`)
  await row.getByRole('button', { name: `Revoke ${name}` }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Revoke' }).click()
  await expect(page.getByText('The last active admin key cannot be revoked')).toBeVisible()
  await expect(row).not.toHaveAttribute('data-revoked')
})

test('a browser that refuses the clipboard is told to copy the key by hand', async ({ page }) => {
  await page.addInitScript(() => {
    Object.defineProperty(navigator, 'clipboard', { value: { writeText: () => Promise.reject(new Error('denied')) } })
  })
  await signIn(page)
  await page.goto('/keys')
  await startCreate(page, unique('clip'))
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByText('it is shown this once')).toBeVisible()
  await dialog.getByRole('button', { name: 'Copy' }).click()
  await expect(page.getByText('The browser refused the clipboard: select the key and copy it.')).toBeVisible()
  await expect(dialog.getByRole('button', { name: 'Copy' })).toBeVisible() // not "Copied"
})

test('a create without an answer, closed, names the key that may exist', async ({ page }) => {
  let dropped = false
  let id: string | undefined
  await hookSocket(page, {
    sent: (frame) => {
      if (frame.op === 'call' && frame.target === 'createKey') id = frame.body?.id
      return false
    },
    answered: (request, _answer, socket) => {
      if (request.target !== 'createKey' || dropped) return false
      dropped = true
      socket.close({ code: 1011, reason: 'the journey loses the answer' })
      return true
    },
  })
  await signIn(page)
  await page.goto('/keys')
  const name = unique('closed')
  await startCreate(page, name)
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByText('The server did not answer.')).toBeVisible()
  await dialog.getByRole('button', { name: 'Cancel' }).click()
  await expect(page.getByText(`The member key ${name} may have been created without its answer: if the list shows it (id ${id}), revoke it.`)).toBeVisible()
  await expect(page.locator(`[data-key="${name}"]`)).toBeVisible() // it was made
})

test('a key an admin made a cache writer shows it, live (B94)', async ({ page }) => {
  const name = unique('writer')
  const client = await api()
  const issued = await client.post('keys', { data: { name, role: 'member' } })
  expect(issued.status()).toBe(201)
  const { id } = (await issued.json()) as { id: string }
  await signIn(page)
  await page.goto('/keys')
  const row = page.locator(`[data-key="${name}"]`)
  await expect(row).toBeVisible()
  await expect(row.locator('[data-cache-writer]')).toHaveCount(0)
  const set = await client.post(`keys/${id}/cache-writer`, { data: { cacheWriter: true } })
  expect(set.status()).toBe(200)
  await expect(row.locator('[data-cache-writer]')).toHaveText('cache writer')
})

test('an admin binds an agent key to a project at its creation and widens it again (B175)', async ({ page }) => {
  const project = unique('bound')
  await createProject(await api(), project)
  await signIn(page)
  await page.goto('/keys')
  const name = unique('bound-agent')
  await page.getByRole('button', { name: 'New key' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('Name').fill(name)
  await dialog.getByLabel('Role').selectOption('agent')
  await dialog.getByLabel('Projects').fill(project)
  await dialog.getByRole('button', { name: 'Create key' }).click()
  await dialog.getByRole('button', { name: 'I copied it' }).click()
  const row = page.locator(`[data-key="${name}"]`)
  await expect(row.locator('[data-projects]')).toHaveText(`only ${project}`)

  await row.getByRole('button', { name: `Projects of ${name}` }).click()
  await dialog.getByLabel('Projects').fill(`${project}, no-such-project`)
  await dialog.getByRole('button', { name: 'Bind' }).click()
  await expect(dialog.getByText('no project is named no-such-project')).toBeVisible()
  await dialog.getByRole('button', { name: 'Every project' }).click()
  await expect(page.getByRole('dialog')).toHaveCount(0)
  await expect(row.locator('[data-projects]')).toHaveCount(0)
})
