// covers: ui/src/pages/Run ui/src/log
import { expect, test } from '@playwright/test'
import { api, awaitState, builderRun, createProject, gate, issueKey, onAgentServer, requestRun, signIn, unique } from './helpers'

test('a waiting run streams its empty log live, and its requester cancels it: the real stream ends', async ({ page }) => {
  const admin = await api()
  const project = unique('run')
  await createProject(admin, project)
  const id = await requestRun(admin, project)
  await signIn(page)
  await page.goto(`/runs/${id}`)
  await expect(page.getByRole('heading', { name: `${project} · check` })).toBeVisible()
  await expect(page.getByText('Waiting for push').first()).toBeVisible()
  const log = page.getByRole('region', { name: 'Log' })
  await expect(log.getByRole('status')).toHaveText('live')
  await expect(log.getByText('No output yet: the log follows the run live.')).toBeVisible()

  await page.getByRole('button', { name: 'Cancel run' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Cancel run' }).click()
  await expect(page.getByText('Cancelled', { exact: true }).first()).toBeVisible()
  await expect(page.getByRole('button', { name: 'Cancel run' })).toHaveCount(0)
  // the server's stream sends its end frame and closes: the log is complete
  await expect(log.getByRole('status')).toHaveText('complete')
  await expect(log.getByText('The run wrote no output.')).toBeVisible()
})

test('a run whose commit the server lacks is errored live, its stream ends', async ({ page }) => {
  test.setTimeout(45_000)
  const admin = await api()
  const project = unique('errored')
  await createProject(admin, project)
  await signIn(page)
  const id = await requestRun(admin, project, 'b'.repeat(40))
  await page.goto(`/runs/${id}`)
  await awaitState(admin, id, 'finished')
  await expect(page.getByText('Errored', { exact: true }).first()).toBeVisible()
  await expect(page.getByRole('region', { name: 'Log' }).getByRole('status')).toHaveText('complete')
})

test('the log streams in with its colours as text, resumes by offset and ends with the frame', async ({ page }) => {
  const admin = await api()
  const project = unique('log')
  await createProject(admin, project)
  const id = await requestRun(admin, project)
  const offsets: string[] = []
  // the server's log route is another package's (B72): the journey plays its contract
  await page.routeWebSocket(new RegExp(`/api/v1/runs/${id}/log`), (socket) => {
    const offset = new URL(socket.url()).searchParams.get('offset')!
    offsets.push(offset)
    if (offset === '0') {
      socket.send(Buffer.from('\u001b[32mok\u001b[0m  first line\n<img src=x onerror="window.injected=1">\n'))
      socket.close({ code: 1006 })
      return
    }
    socket.send(Buffer.from('\u001b[1;31mFAIL\u001b[0m second\n'))
    socket.send(JSON.stringify({ type: 'end', state: 'finished', verdict: 'red', exitCode: 1, offset: 80 }))
    socket.close()
  })
  await signIn(page)
  await page.goto(`/runs/${id}`)
  const log = page.getByRole('region', { name: 'Log' })
  await expect(log.getByText('FAIL')).toBeVisible()
  await expect(log.getByText('<img src=x onerror="window.injected=1">')).toBeVisible()
  expect(await page.evaluate(() => (window as { injected?: number }).injected)).toBeUndefined()
  // the light theme's green of the log palette (log.css --log-ansi-2)
  await expect(log.getByText('ok', { exact: true })).toHaveCSS('color', 'rgb(15, 123, 42)')
  await expect(log.getByText('FAIL')).toHaveCSS('color', 'rgb(192, 38, 38)')
  expect(offsets).toEqual(['0', String(Buffer.byteLength('\u001b[32mok\u001b[0m  first line\n<img src=x onerror="window.injected=1">\n'))])
  await expect(log.getByRole('status')).toHaveText('complete')
})

test('a run the CLI pushed prints coloured output live, resumes by offset after a drop, and ends with its verdict', async ({ page }) => {
  test.setTimeout(60_000)
  const admin = await api()
  const project = unique('real')
  // the recipe prints three coloured lines, each after the first only once the journey has seen the one before
  const second = gate()
  const third = gate()
  const script = `printf '\\033[32mfirst ok\\033[0m\\n'; ${second.wait}; printf '\\033[31msecond\\033[0m\\n'; ${third.wait}; printf 'third\\n'`
  await createProject(admin, project, ['sh', '-c', script])
  // the real stream through the page, its first socket dropped after the first bytes
  const offsets: string[] = []
  await page.routeWebSocket(/\/api\/v1\/runs\/[^/]+\/log/, (socket) => {
    offsets.push(new URL(socket.url()).searchParams.get('offset')!)
    const server = socket.connectToServer()
    const first = offsets.length === 1
    server.onMessage((message) => {
      socket.send(message)
      if (first && typeof message !== 'string') socket.close({ code: 4000, reason: 'dropped by the journey' })
    })
  })
  await signIn(page)
  const id = builderRun(project)
  await page.goto(`/runs/${id}`)
  const log = page.getByRole('region', { name: 'Log' })
  // when the executor starts the run is the server's (a busy runner starts it late); what the page
  // shows once it runs is the page's: then the default 5 s
  await awaitState(admin, id, 'running')
  // live: the first line shows while the run still runs, before the others exist
  await expect(log.getByText('first ok')).toHaveCSS('color', 'rgb(15, 123, 42)')
  await expect(log.getByText('third')).toHaveCount(0)
  await expect(page.getByText('Running', { exact: true }).first()).toBeVisible()
  second.open()
  await expect(log.getByText('second')).toHaveCSS('color', 'rgb(192, 38, 38)')
  third.open()
  await expect(log.getByText('third')).toBeVisible()
  // when the run ends is the server's again (its verdict and the sandbox's removal wait on the runtime, which a
  // busy runner answers late); once it ended, the end frame on the page is the page's: the default 5 s
  await awaitState(admin, id, 'finished')
  await expect(log.getByRole('status')).toHaveText('complete')
  await expect(page.getByText('Green', { exact: true }).first()).toBeVisible()
  // the end frame's own verdict, as the server sent it
  await expect(log.getByText(/end of log at byte \d+ · finished, verdict green, exit code 0/)).toBeVisible()
  // the stages the server measured (W7, B8), with the command's own and the total
  const stages = page.getByRole('region', { name: 'Stages' })
  await expect(stages.getByText('Command', { exact: true })).toBeVisible()
  await expect(stages.getByText('Total', { exact: true })).toBeVisible()
  // resumed after the drop at the bytes it had, never from the start: every line once
  expect(offsets.length).toBeGreaterThanOrEqual(2)
  expect(Number(offsets[1])).toBeGreaterThan(0)
  await expect(log.getByText('first ok')).toHaveCount(1)
  // a reload attaches again and reads the whole log once, to its end frame
  await page.reload()
  await expect(log.getByText('third')).toBeVisible()
  await expect(log.getByText('first ok')).toHaveCount(1)
  await expect(log.getByRole('status')).toHaveText('complete')
})

test('a sign-out in one tab closes the log stream of another and that tab goes to sign-in', async ({ page, context }) => {
  const admin = await api()
  const project = unique('tabs')
  await createProject(admin, project)
  const id = await requestRun(admin, project)
  await signIn(page)
  await page.goto(`/runs/${id}`)
  await expect(page.getByRole('region', { name: 'Log' }).getByRole('status')).toHaveText('live')
  const other = await context.newPage()
  await other.goto('/')
  await other.getByRole('button', { name: 'Sign out' }).click()
  await expect(other).toHaveURL(/\/login/)
  // the first tab's log stream and socket were closed with 4401: it lands on sign-in, with the way back
  await expect(page).toHaveURL(new RegExp(`/login\\?redirect=%2Fruns%2F${id}`))
})

test('a split run lists its parts, and a red part\'s log opens while another part still runs', async ({ page }) => {
  test.setTimeout(60_000)
  const admin = await api()
  const project = unique('split')
  const long = 'l'.repeat(63) // the longest name, with nothing to break it at
  const slow = gate()
  const parts = [
    { name: long, command: ['true'] },
    { name: 'broken', command: ['sh', '-c', 'echo boom; exit 1'] },
    { name: 'slow', command: ['sh', '-c', slow.wait] }, // runs until the journey has looked at it
  ]
  const created = await admin.post('projects', { data: { name: project, image: 'example.com/builder/go:1', recipes: [{ name: 'check', parts, timeoutSeconds: 600, kind: 'check' }] } })
  expect(created.status(), await created.text()).toBe(201)
  const id = builderRun(project)
  await signIn(page)
  await page.setViewportSize({ width: 390, height: 844 }) // a phone
  await page.goto(`/runs/${id}`)

  const broken = page.locator('[data-part="broken"]')
  await expect(broken.getByText('Red', { exact: true })).toBeVisible({ timeout: 30_000 })
  await expect(page.locator('[data-part="slow"]').getByText('Running', { exact: true })).toBeVisible()
  await expect(broken.getByText(/^ran /)).toBeVisible()
  await expect(page.locator(`[data-part="${long}"]`)).toBeVisible()
  // the card stays within the phone and holds its names; the top bar's own width is not its matter
  const card = page.getByRole('region', { name: 'Parts' })
  expect(await card.evaluate((element) => [element.scrollWidth - element.clientWidth, Math.max(0, element.getBoundingClientRect().right - 390)])).toEqual([0, 0])
  await expect(page.getByText('Image digest')).toHaveCount(0) // a split run has no sandbox
  await broken.getByRole('link', { name: 'broken' }).click()
  await expect(page.locator('[data-part-of]')).toContainText('Part broken of the split run') // the part's page, then its log
  const log = page.getByRole('region', { name: 'Log' })
  await expect(log.getByText('boom')).toBeVisible()
  await expect(log.getByText('[builder]')).toHaveCount(0) // only the split run's log has the merge's lines

  await page.locator('[data-part-of] a').click()
  await expect(broken).toBeVisible()
  // a dialog left open on a part does not come back to the split run, where it would cancel every part
  await page.locator('[data-part="slow"]').getByRole('link', { name: 'slow' }).click()
  await page.getByRole('button', { name: 'Cancel run' }).click()
  await expect(page.getByRole('dialog')).toBeVisible()
  await page.goBack()
  await expect(broken).toBeVisible()
  await expect(page.getByRole('dialog')).toHaveCount(0)
  slow.open()
  await awaitState(admin, id, 'finished')
  await expect(page.locator('[data-part="slow"]').getByText('Green', { exact: true })).toBeVisible()
})

test('a member sees the name of the agent a run was taken by, and its short id from a server that sends none', async ({ page }) => {
  const admin = await api()
  const project = unique('agent')
  await createProject(admin, project)
  const id = await requestRun(admin, project)
  // no agent runs here: the read of the run names one, as the server's does once an agent took it
  const agentId = '0192f0aa-0000-7000-8000-00000000abcd'
  let agentName: string | undefined = 'agent-1'
  await page.routeWebSocket(/\/api\/v1\/socket/, (socket) => {
    const server = socket.connectToServer()
    socket.onMessage((message) => server.send(message))
    server.onMessage((message) => {
      if (typeof message !== 'string') return socket.send(message)
      socket.send(JSON.stringify(JSON.parse(message), (_, value: unknown) =>
        value !== null && typeof value === 'object' && 'agentId' in value ? { ...value, agentId, agentName } : value))
    })
  })
  await signIn(page, await issueKey(admin, 'member'))
  await page.goto(`/runs/${id}`)
  await expect(page.locator('dt:text-is("Agent") + dd')).toHaveText('agent-1')

  agentName = undefined
  await page.reload()
  await expect(page.locator('dt:text-is("Agent") + dd')).toHaveText('agent 0000abcd')
})

// The journeys' server takes `needs`, which the shipped one does not yet (cmd/server, B168).
onAgentServer('a part that needs another is said to wait for it, and not to run once the run ended without it', async ({ page, agentServer }) => {
  const admin = await api(agentServer.adminKey, agentServer.base)
  const project = unique('needs')
  const parts = [{ name: 'build', command: ['true'], outputs: ['out'] }, { name: 'service', command: ['true'], needs: ['build'] }]
  const created = await admin.post('projects', { data: { name: project, image: 'example.com/builder/go:1', recipes: [{ name: 'check', parts, timeoutSeconds: 600, kind: 'check' }] } })
  expect(created.status(), await created.text()).toBe(201)
  const id = builderRun(project, { server: agentServer }) // no agent runs: the build stays queued
  await signIn(page, agentServer.adminKey)
  await page.goto(`/runs/${id}`)
  await expect(page.locator('[data-followers]')).toHaveText('service waits for build')

  expect((await admin.post(`runs/${id}/cancel`)).status()).toBe(200)
  await expect(page.locator('[data-followers]')).toHaveText('service not run: build is cancelled')
})
