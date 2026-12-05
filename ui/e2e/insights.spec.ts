// covers: ui/src/pages/Insights ui/src/charts
import { expect, test, type Page } from '@playwright/test'
import { api, awaitState, createProject, hookSocket, issueKey, requestRun, signIn, unique } from './helpers'

/** Types the scope into its field and takes it, as Enter does. */
async function chooseScope(page: Page, scope: string): Promise<void> {
  const field = page.getByLabel('Scope')
  await field.fill(scope)
  await field.press('Enter')
}

test('a run that ended reaches Insights live, and a project narrows it', async ({ page }) => {
  const admin = await api()
  const project = unique('insights')
  await createProject(admin, project)
  await signIn(page)
  await page.goto('/insights')
  await expect(page.getByRole('heading', { name: 'Insights', level: 1 })).toBeVisible()
  await expect(page.locator('[data-note="counted"]')).toContainText('a replayed run counts in the verdicts and the time saved')
  await chooseScope(page, project)
  const runs = page.getByRole('group', { name: /^Runs ended/ }).locator('.stat-tile__value')
  await expect(runs).toHaveText('0')

  // a run with a commit the server lacks ends errored; its fact's batch rolls it up and the read is pushed
  const id = await requestRun(admin, project, 'c'.repeat(40))
  await awaitState(admin, id, 'finished')
  await expect(runs).toHaveText('1', { timeout: 15_000 })
  const verdicts = page.getByRole('region', { name: 'Verdicts' })
  await verdicts.getByText('Table').click()
  const thisWeek = verdicts.getByRole('row').last()
  await expect(thisWeek.getByRole('cell')).toHaveText(['0', '0', '1']) // green, red, errored

  // every project holds it too
  await chooseScope(page, '')
  await expect.poll(async () => Number(await runs.textContent())).toBeGreaterThanOrEqual(1)
})

test('a member reads Insights', async ({ page }) => {
  await signIn(page, await issueKey(await api(), 'member'))
  await page.goto('/projects')
  await page.getByRole('link', { name: 'Insights', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Insights', level: 1 })).toBeVisible()
  await expect(page.getByRole('region', { name: 'Where the time goes' })).toBeVisible()
})

test('a changed scope keeps the figures of the answer named and marked as updating until its own answer arrives', async ({ page }) => {
  const admin = await api()
  const project = unique('insights-slow')
  await createProject(admin, project)
  let release: () => void = () => undefined
  const held = new Promise<void>((resolve) => { release = resolve })
  // the new scope's read is answered, but its figures are held back
  await hookSocket(page, {
    pushed: async (subscribe) => {
      if (subscribe.target === 'insights' && subscribe.params?.['project'] === project) await held
    },
  })
  await signIn(page)
  await page.goto('/insights')
  const answered = page.locator('[data-note="answered"]')
  await expect(answered).toHaveText('Every project · 8 weeks')

  await chooseScope(page, project)
  await expect(answered).toContainText('Every project · 8 weeks · updating')
  await expect(page.locator('.figures')).toHaveAttribute('aria-busy', 'true')
  release()
  await expect(answered).toHaveText(`${project} · 8 weeks`)
  await expect(page.locator('.figures')).toHaveAttribute('aria-busy', 'false')
})

test('a scope no project has is said so, and the page keeps its figures', async ({ page }) => {
  await signIn(page)
  await page.goto('/insights')
  await chooseScope(page, unique('no-such-project'))
  await expect(page.locator('[data-note="unknown-scope"]')).toContainText('the page still shows Every project')
  await expect(page.locator('[data-note="answered"]')).toHaveText('Every project · 8 weeks')
})
