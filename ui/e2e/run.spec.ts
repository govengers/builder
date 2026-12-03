// covers: ui/src/pages/Run ui/src/log
import { expect, test } from '@playwright/test'
import { api, createProject, pushSnapshot, requestPushedRun, requestRun, signIn, unique } from './helpers'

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
  const admin = await api()
  const project = unique('errored')
  await createProject(admin, project)
  await signIn(page)
  const id = await requestRun(admin, project, 'b'.repeat(40))
  await page.goto(`/runs/${id}`)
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

test('a pushed run prints coloured output live, resumes by offset after a drop, and ends with its verdict', async ({ page }) => {
  const admin = await api()
  const project = unique('real')
  // the recipe prints three coloured lines with pauses, so the page sees them arrive
  const script = "printf '\\033[32mfirst ok\\033[0m\\n'; sleep 1; printf '\\033[31msecond\\033[0m\\n'; sleep 1; printf 'third\\n'"
  await createProject(admin, project, ['sh', '-c', script])
  const run = await requestPushedRun(admin, project)
  // the real stream through the page, its first socket dropped after the first bytes
  const offsets: string[] = []
  await page.routeWebSocket(new RegExp(`/api/v1/runs/${run.id}/log`), (socket) => {
    offsets.push(new URL(socket.url()).searchParams.get('offset')!)
    const server = socket.connectToServer()
    const first = offsets.length === 1
    server.onMessage((message) => {
      socket.send(message)
      if (first && typeof message !== 'string') socket.close({ code: 4000, reason: 'dropped by the journey' })
    })
  })
  await signIn(page)
  await page.goto(`/runs/${run.id}`)
  const log = page.getByRole('region', { name: 'Log' })
  pushSnapshot(project, run)
  await expect(log.getByText('first ok')).toHaveCSS('color', 'rgb(15, 123, 42)')
  await expect(log.getByText('second')).toHaveCSS('color', 'rgb(192, 38, 38)', { timeout: 10_000 })
  await expect(log.getByText('third')).toBeVisible({ timeout: 10_000 })
  await expect(log.getByRole('status')).toHaveText('complete', { timeout: 10_000 })
  await expect(page.getByText('Green', { exact: true }).first()).toBeVisible()
  // the end frame's own verdict, as the server sent it
  await expect(log.getByText(/end of log at byte \d+ · finished, verdict green, exit code 0/)).toBeVisible()
  // resumed after the drop at the bytes it had, never from the start: every line once
  expect(offsets.length).toBeGreaterThanOrEqual(2)
  expect(Number(offsets[1])).toBeGreaterThan(0)
  await expect(log.getByText('first ok')).toHaveCount(1)
  // a reload attaches again and reads the whole log to its end frame
  await page.reload()
  await expect(log.getByText('third')).toBeVisible()
  await expect(log.getByText('first ok')).toHaveCount(1)
  await expect(log.getByRole('status')).toHaveText('complete')
})
