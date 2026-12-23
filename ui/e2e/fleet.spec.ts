// covers: ui/src/pages/Fleet ui/src/pages/Run test/fakeagent
import { expect, test } from '@playwright/test'
import { api, builderRun, connectAgent, createProject, issueKey, onAgentServer, signIn, unique } from './helpers'

// On a server of its own that leaves its runs to agents: the journeys' server refuses an agent (4410).
onAgentServer('a connected agent shows live with its limits and slots; gone, it is forgotten behind a confirmation', async ({ page, agentServer }) => {
  const name = unique('agent')
  const issued = await (await api(agentServer.adminKey, agentServer.base)).post('keys', { data: { name, role: 'agent' } })
  expect(issued.status()).toBe(201)
  await signIn(page, agentServer.adminKey)
  await page.goto('/fleet')
  await expect(page.getByRole('heading', { name: 'Fleet', level: 1 })).toBeVisible()

  const key = ((await issued.json()) as { key: string }).key
  // every agent the journey starts stops, also when an expectation fails
  const started: { stop: () => Promise<void> }[] = []
  try {
    const agent = await connectAgent(key, agentServer.base)
    started.push(agent)
    const section = page.locator(`[data-agent="${name}"]`)
    await expect(section).toHaveAttribute('data-state', 'connected')
    await expect(section).toContainText('fakeagent') // its version
    const runtime = section.locator('dt:text-is("Runtime") + dd')
    await expect(runtime).toHaveText('docker') // a hello that names none (B150)
    await expect(section).toContainText('2 CPUs · 1 GB · 512 processes')
    await expect(section).toContainText('0 of 2 slots running')
    await expect(section.getByRole('button', { name: 'Forget' })).toHaveCount(0) // the server refuses a connected agent

    agent.drain()
    await expect(section).toHaveAttribute('data-state', 'draining')
    await expect(section).toContainText('0 running, takes none')

    // its process ends: the record says it is gone, live (B1)
    await agent.stop()
    await expect(section).toHaveAttribute('data-state', 'gone')
    await expect(runtime).toHaveText('docker') // kept once it is gone
    await section.getByRole('button', { name: 'Forget' }).click()
    await page.getByRole('dialog').getByRole('button', { name: 'Keep it' }).click()
    await expect(section).toHaveAttribute('data-state', 'gone')
    await section.getByRole('button', { name: 'Forget' }).click()
    await page.getByRole('dialog').getByRole('button', { name: 'Forget' }).click()
    await expect(page.getByText(`The agent ${name} is forgotten.`)).toBeVisible()
    await expect(section).toHaveAttribute('data-state', 'forgotten')
    await expect(section.getByRole('button', { name: 'Forget' })).toHaveCount(0)

    // it comes back: connected again, and once that connection ends gone, forgettable anew (B85)
    const back = await connectAgent(key, agentServer.base)
    started.push(back)
    await expect(section).toHaveAttribute('data-state', 'connected')
    await expect(section).toContainText('0 of 2 slots running')
    await back.stop()
    await expect(section).toHaveAttribute('data-state', 'gone')
    await expect(section.getByRole('button', { name: 'Forget' })).toBeVisible()
  } finally {
    await Promise.all(started.map((each) => each.stop()))
  }
})

onAgentServer('the image an agent pulls shows on the fleet and on the run that waits for it, until no agent brings it', async ({ page, agentServer }) => {
  const admin = await api(agentServer.adminKey, agentServer.base)
  const name = unique('agent')
  const issued = await admin.post('keys', { data: { name, role: 'agent' } })
  expect(issued.status()).toBe(201)
  const project = unique('pulled')
  await createProject(admin, project)
  const image = 'example.com/builder/go:1' // createProject's

  await signIn(page, agentServer.adminKey)
  const agent = await connectAgent(((await issued.json()) as { key: string }).key, agentServer.base, { FAKEAGENT_PULLING: image })
  try {
    await page.goto('/fleet')
    const pulling = page.locator(`[data-agent="${name}"]`).locator('dt:text-is("Pulling") + dd')
    await expect(pulling).toHaveText(image)

    await page.goto(`/runs/${builderRun(project, { server: agentServer })}`)
    const waiting = page.getByText('waiting for the image to be pulled')
    await expect(waiting).toBeVisible()
    await agent.stop()
    await expect(waiting).toHaveCount(0)
    await page.goto('/fleet')
    await expect(page.locator(`[data-agent="${name}"]`)).toHaveAttribute('data-state', 'gone')
    await expect(pulling).toHaveCount(0)
  } finally {
    await agent.stop()
  }
})

test('a member sees no fleet', async ({ page }) => {
  await signIn(page, await issueKey(await api(), 'member'))
  await page.goto('/projects')
  await expect(page.getByRole('link', { name: 'Fleet' })).toHaveCount(0)
  await page.goto('/fleet')
  await expect(page.getByText('Only an admin key may see the fleet.')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Run housekeeping now' })).toHaveCount(0)
})

test('an admin requests a housekeeping pass from the Fleet page', async ({ page }) => {
  await signIn(page)
  await page.goto('/fleet')
  await page.getByRole('button', { name: 'Run housekeeping now' }).click()
  await expect(page.getByText(/Housekeeping requested \(job [0-9a-f]{8}\): a worker starts it within a minute\./)).toBeVisible()
})
