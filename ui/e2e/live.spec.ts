// covers: ui/src/pages/Live ui/src/charts ui/src/runs ui/src/clock.ts
import { expect, test } from '@playwright/test'
import { api, awaitState, cancelRun, createProject, requestRun, signIn, unique } from './helpers'

test('@smoke the Live page shows a run and follows it as it changes state', async ({ page }) => {
  const admin = await api()
  const project = unique('live')
  await createProject(admin, project)
  await signIn(page)
  await page.goto('/')
  await expect(page.getByRole('heading', { name: 'Live runs' })).toBeVisible()

  const id = await requestRun(admin, project)
  const row = page.locator(`[data-run="${id}"]`)
  await expect(row).toBeVisible()
  await expect(row.getByText('Waiting for push')).toBeVisible()
  await expect(row.getByText(project)).toBeVisible()
  // the clock ticks from the request
  const first = await row.locator('.run__clock').textContent()
  await expect(row.locator('.run__clock')).not.toHaveText(first!)

  await cancelRun(admin, id)
  const ended = page.locator('section', { has: page.getByRole('heading', { name: 'Ended today' }) }).locator(`[data-run="${id}"]`)
  await expect(ended.getByText('Cancelled')).toBeVisible()
  await expect(page.getByRole('region', { name: 'Live runs' }).locator(`[data-run="${id}"]`)).toHaveCount(0)
})

test('a run with a commit goes to the executor and ends errored live when the commit is missing', async ({ page }) => {
  test.setTimeout(45_000)
  const admin = await api()
  const project = unique('queue')
  await createProject(admin, project)
  await signIn(page)
  await page.goto('/')
  const id = await requestRun(admin, project, 'a'.repeat(40))
  const ended = page.locator('section', { has: page.getByRole('heading', { name: 'Ended today' }) }).locator(`[data-run="${id}"]`)
  await awaitState(admin, id, 'finished')
  await expect(ended.getByText('Errored')).toBeVisible()
  await expect(ended).toContainText('not in the project')
  // the day's verdicts are the server's live figures (W7, B43): this one is among them
  const verdicts = page.getByRole('group', { name: /^Verdicts, today/ }).locator('.stat-tile__value')
  await expect.poll(async () => Number(await verdicts.textContent())).toBeGreaterThanOrEqual(1)
})

// The runs stay open: cancelled, 105 runs would fill the other journeys' "Ended today".
test('every open run is listed and counted, past a page of the list', async ({ page }) => {
  const admin = await api()
  const project = unique('many')
  await createProject(admin, project)
  await Promise.all(Array.from({ length: 105 }, () => requestRun(admin, project)))
  await signIn(page)
  await page.goto('/')
  const live = page.getByRole('region', { name: 'Live runs' })
  await expect(live.locator('[data-run]').filter({ hasText: project })).toHaveCount(105)
  const active = Number(await page.getByRole('group', { name: 'Active runs, now' }).locator('.stat-tile__value').textContent())
  expect(active).toBeGreaterThanOrEqual(105)
})
