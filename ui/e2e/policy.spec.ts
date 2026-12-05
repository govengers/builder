// covers: internal/web ui/src/main.ts ui/src/App.vue ui/src/ui
import { expect, test } from '@playwright/test'
import { api, createProject, requestRun, signIn, unique } from './helpers'

test('every page runs under the content security policy without a violation', async ({ page }) => {
  await page.addInitScript(() => {
    const seen: string[] = []
    ;(window as unknown as { violations: string[] }).violations = seen
    document.addEventListener('securitypolicyviolation', (event) => seen.push(`${event.violatedDirective} ${event.blockedURI}`))
  })
  const admin = await api()
  const project = unique('policy')
  await createProject(admin, project)
  const id = await requestRun(admin, project)
  await page.routeWebSocket(new RegExp(`/api/v1/runs/${id}/log`), (socket) => {
    socket.send(Buffer.from('\u001b[31mred\u001b[0m and \u001b[38;2;10;20;30mrgb\u001b[0m\n'))
  })
  const response = await page.goto('/login')
  expect(response?.headers()['content-security-policy']).toContain("frame-ancestors 'none'")
  await expect(page.getByLabel('API key')).toBeVisible()
  await signIn(page)
  for (const path of ['/', '/projects', `/projects/${project}`, `/runs/${id}`, '/keys', '/fleet', '/insights']) {
    await page.goto(path)
    await expect(page.locator('[data-page]')).toBeVisible()
    if (path.startsWith('/runs/')) await expect(page.getByText('red', { exact: true })).toBeVisible()
    expect(await page.evaluate(() => (window as unknown as { violations: string[] }).violations), path).toEqual([])
  }
})
