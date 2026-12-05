// covers: ui/src/pages/Projects
import { expect, test } from '@playwright/test'
import { signIn, unique } from './helpers'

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
