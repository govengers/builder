// covers: ui/src/pages/Run ui/src/log
import { expect, test } from '@playwright/test'
import { api, createProject, requestRun, signIn, unique } from './helpers'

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
