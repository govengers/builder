// covers: ui/src/pages/Projects
import { expect, test } from '@playwright/test'
import { api, signIn, unique } from './helpers'

test('an admin creates a project with a recipe and edits its image', async ({ page }) => {
  const name = unique('created')
  await signIn(page)
  await page.goto('/projects')
  await page.getByRole('button', { name: 'New project' }).click()
  const dialog = page.getByRole('dialog', { name: 'New project' })
  await dialog.locator('input[name="name"]').fill(name)
  await dialog.getByLabel('Image').fill('example.com/builder/go:1')
  await dialog.getByRole('button', { name: 'Create project' }).click()
  await expect(page.getByRole('heading', { name, level: 1 })).toBeVisible()
  await expect(page.getByRole('cell', { name: 'just check' })).toBeVisible()

  await page.getByRole('button', { name: 'Edit' }).click()
  const edit = page.getByRole('dialog', { name: `Edit ${name}` })
  await edit.getByLabel('Image').fill('example.com/builder/go:2')
  await edit.getByRole('button', { name: 'Save' }).click()
  await expect(page.getByText('example.com/builder/go:2')).toBeVisible()
})

test('a refused name shows under its field', async ({ page }) => {
  await signIn(page)
  await page.goto('/projects')
  await page.getByRole('button', { name: 'New project' }).click()
  const dialog = page.getByRole('dialog', { name: 'New project' })
  await dialog.locator('input[name="name"]').fill('Not A Slug')
  await dialog.getByLabel('Image').fill('example.com/builder/go:1')
  await dialog.getByRole('button', { name: 'Create project' }).click()
  await expect(dialog.getByText('The project was not saved. Check the fields.')).toBeVisible()
})

test('an admin gives a project an https origin with its default branch and moves it', async ({ page }) => {
  const name = unique('mirrored')
  await signIn(page)
  await page.goto('/projects')
  await page.getByRole('button', { name: 'New project' }).click()
  const dialog = page.getByRole('dialog', { name: 'New project' })
  await dialog.locator('input[name="name"]').fill(name)
  await dialog.getByLabel('Image').fill('example.com/builder/go:1')
  await dialog.getByLabel('Origin URL').fill('https://example.com/shop.git')
  await dialog.getByRole('button', { name: 'Create project' }).click()
  await expect(dialog.getByText('required with an https origin')).toBeVisible()
  await dialog.getByLabel('Default branch').fill('main')
  await dialog.getByLabel('Protected branches').fill('main\nrelease/*')
  await dialog.getByRole('button', { name: 'Create project' }).click()
  await expect(page.getByRole('heading', { name, level: 1 })).toBeVisible()
  await expect(page.getByText('main, release/*')).toBeVisible()

  await page.getByRole('button', { name: 'Edit' }).click()
  const edit = page.getByRole('dialog', { name: `Edit ${name}` })
  await edit.getByLabel('Origin URL').fill('https://example.com/shop-moved.git')
  await edit.getByLabel('Protected branches').fill('main\n\nrelease/*\nrelease/*')
  await edit.getByRole('button', { name: 'Save' }).click()
  await expect(edit.getByText(/^Line 4: /)).toBeVisible()
  await edit.getByLabel('Protected branches').fill('main')
  await edit.getByRole('button', { name: 'Save' }).click()
  await expect(page.getByText('https://example.com/shop-moved.git')).toBeVisible()
})

test('a recipe with units shows read-only, and an edit of the image keeps it as stored', async ({ page }) => {
  const name = unique('units')
  const admin = await api()
  const units = { kind: 'go', packages: ['./...'], flags: ['-race'], timeoutSeconds: 300 }
  const created = await admin.post('projects', { data: { name, image: 'example.com/builder/go:1', recipes: [
    { name: 'check', command: ['just', 'check'], timeoutSeconds: 600, kind: 'check' },
    { name: 'units', command: null, units, timeoutSeconds: 1800, kind: 'check' },
  ] } })
  expect(created.status(), await created.text()).toBe(201)
  await signIn(page)
  await page.goto(`/projects/${name}`)
  await expect(page.getByRole('cell', { name: 'units: go ./... (-race; 300 s a unit)' })).toBeVisible()

  await page.getByRole('button', { name: 'Edit' }).click()
  const edit = page.getByRole('dialog', { name: `Edit ${name}` })
  await expect(edit.locator('[data-units="units"]')).toContainText('go ./... (-race; 300 s a unit)')
  await edit.getByLabel('Image').fill('example.com/builder/go:2')
  await edit.getByRole('button', { name: 'Save' }).click()
  await expect(page.getByText('example.com/builder/go:2')).toBeVisible()
  const read = await (await admin.get(`projects/${name}`)).json() as { recipes: { name: string; command: string[] | null; units?: unknown }[] }
  expect(read.recipes[1]).toMatchObject({ name: 'units', command: null, units })
})
