// covers: ui/src/pages/Insights ui/src/charts
import { expect, test } from '@playwright/test'
import { api, awaitState, createProject, issueKey, requestRun, signIn, unique } from './helpers'

test('a run that ended reaches Insights live, and a project narrows it', async ({ page }) => {
  const admin = await api()
  const project = unique('insights')
  await createProject(admin, project)
  await signIn(page)
  await page.goto('/insights')
  await expect(page.getByRole('heading', { name: 'Insights', level: 1 })).toBeVisible()
  await expect(page.locator('[data-note="counted"]')).toContainText('a replayed run counts in the verdicts and the time saved')
  await page.getByLabel('Scope').selectOption(project)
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
  await page.getByLabel('Scope').selectOption('')
  await expect.poll(async () => Number(await runs.textContent())).toBeGreaterThanOrEqual(1)
})

test('a member reads Insights', async ({ page }) => {
  await signIn(page, await issueKey(await api(), 'member'))
  await page.goto('/projects')
  await page.getByRole('link', { name: 'Insights' }).click()
  await expect(page.getByRole('heading', { name: 'Insights', level: 1 })).toBeVisible()
  await expect(page.getByRole('region', { name: 'Where the time goes' })).toBeVisible()
})
