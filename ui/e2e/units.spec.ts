// covers: ui/src/pages/Run ui/src/log ui/src/runs/units.ts test/fakeagent
import { expect, type Page } from '@playwright/test'
import { api, awaitState, builderRun, connectAgent, onAgentServer, signIn, unique } from './helpers'

const image = 'example.com/builder/go:1'
const files = {
  'go.mod': 'module example.com/journey\n',
  'main.go': 'package main\n',
  'sum/sum.go': 'package sum\n',
  'text/text.go': 'package text\n',
}

/** How far the page and the card with the units stick out of the window sideways. */
const overflow = (page: Page): Promise<number[]> =>
  page.getByRole('region', { name: 'Units' }).evaluate((card) => [
    card.scrollWidth - card.clientWidth,
    Math.max(0, card.getBoundingClientRect().right - window.innerWidth),
  ])

onAgentServer('a units run shows its red unit first, and that unit\'s log opens, on a desktop and on a phone', async ({ page, agentServer }) => {
  onAgentServer.setTimeout(60_000)
  const admin = await api(agentServer.adminKey, agentServer.base)
  const project = unique('units')
  const created = await admin.post('projects', { data: { name: project, image, recipes: [{ name: 'units', units: { kind: 'go', packages: ['./...'] }, timeoutSeconds: 60, kind: 'check' }] } })
  expect(created.status(), await created.text()).toBe(201)
  const issued = await admin.post('keys', { data: { name: unique('agent'), role: 'agent' } })
  expect(issued.status(), await issued.text()).toBe(201)
  const agent = await connectAgent(((await issued.json()) as { key: string }).key, agentServer.base, {
    FAKEAGENT_UNITS_PROJECT: ((await created.json()) as { id: string }).id, FAKEAGENT_IMAGE: image, FAKEAGENT_RED_UNIT: 'sum',
  })
  try {
    const id = builderRun(project, { recipe: 'units', files, server: agentServer })
    await awaitState(admin, id, 'finished')
    await signIn(page, agentServer.adminKey)

    for (const viewport of [{ width: 1280, height: 800 }, { width: 390, height: 844 }]) {
      await page.setViewportSize(viewport)
      await page.goto(`/runs/${id}`)
      const card = page.getByRole('region', { name: 'Units' })
      await expect(card.getByText('1 red · 2 ok')).toBeVisible()
      await expect(card.getByText(/^First failure: .*sum/)).toBeVisible()
      const red = card.locator('li[data-unit="sum"]')
      await expect(red.getByText('red', { exact: true })).toBeVisible()
      await expect(red.getByText('TestAddsUp')).toBeVisible()
      await expect(card.locator('li.unit').first()).toHaveAttribute('data-unit', 'sum')

      // a window a few rows high, as a phone is under a long list: the log opens below the rows
      await page.setViewportSize({ width: viewport.width, height: 320 })
      await red.getByRole('button', { name: 'Log' }).click()
      const opened = card.locator('.opened')
      await expect(opened).toBeFocused()
      await expect(opened.getByText(/^Log of .*sum, attempt 1/)).toBeInViewport()
      await expect(opened.getByText('2+2 = 5 in sum')).toBeVisible()
      await expect(opened.getByRole('status')).toHaveText('complete')
      expect(await overflow(page), `at ${viewport.width} px`).toEqual([0, 0])
      await opened.getByRole('button', { name: 'Close' }).click()
      await expect(opened).toHaveCount(0)

      await card.getByRole('button', { name: 'Its log' }).click()
      await expect(opened.getByText(/^Log of .*sum, attempt 1/)).toBeInViewport()
      await expect(opened.getByText('2+2 = 5 in sum')).toBeVisible()
    }
  } finally {
    await agent.stop()
  }
})

onAgentServer('a unit\'s log that is open while another agent takes the unit goes on with that agent\'s', async ({ page, agentServer }) => {
  onAgentServer.setTimeout(60_000)
  const admin = await api(agentServer.adminKey, agentServer.base)
  const project = unique('retaken')
  const created = await admin.post('projects', { data: { name: project, image, recipes: [{ name: 'units', units: { kind: 'go', packages: ['./...'] }, timeoutSeconds: 60, kind: 'check' }] } })
  expect(created.status(), await created.text()).toBe(201)
  const projectID = ((await created.json()) as { id: string }).id
  const agentKey = async (): Promise<{ id: string; key: string }> => {
    const issued = await admin.post('keys', { data: { name: unique('agent'), role: 'agent' } })
    expect(issued.status(), await issued.text()).toBe(201)
    return (await issued.json()) as { id: string; key: string }
  }
  const environment = { FAKEAGENT_UNITS_PROJECT: projectID, FAKEAGENT_IMAGE: image }
  const first = await agentKey()
  const holding = await connectAgent(first.key, agentServer.base, { ...environment, FAKEAGENT_HELD_UNIT: 'sum' })
  let next: { stop: () => Promise<void> } | undefined
  try {
    const id = builderRun(project, { recipe: 'units', files, server: agentServer })
    await signIn(page, agentServer.adminKey)
    await page.goto(`/runs/${id}`)
    const card = page.getByRole('region', { name: 'Units' })
    await card.locator('li[data-unit="sum"]').getByRole('button', { name: 'Log' }).click()
    const opened = card.locator('.opened')
    await expect(opened.getByText('held by the first agent')).toBeVisible({ timeout: 30_000 })
    await expect(opened.getByRole('status')).toHaveText('live')

    // its key revoked, the agent is lost: the unit waits, then another agent takes it
    expect((await admin.delete(`keys/${first.id}`)).status()).toBe(200)
    const second = await agentKey()
    next = await connectAgent(second.key, agentServer.base, { ...environment, FAKEAGENT_RED_UNIT: 'sum' })

    await expect(opened.getByText('2+2 = 5 in sum')).toBeVisible({ timeout: 30_000 })
    await expect(opened.getByText(/taken back from its agent: this is the next agent's log/)).toBeVisible()
    await expect(opened.getByText('held by the first agent')).toHaveCount(0)
    await expect(opened.getByRole('status')).toHaveText('complete')
  } finally {
    await holding.stop()
    await next?.stop()
  }
})
