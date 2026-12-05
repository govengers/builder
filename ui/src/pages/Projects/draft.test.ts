import { expect, test } from 'bun:test'
import type { ProjectItem } from '@/api/types'
import { createRequest, draftOf, recipesOf, updateRequest } from './draft'

const awkward = ['sh', '-c', 'echo first\necho second', '  leading spaces', '', 'trailing ']
const project: ProjectItem = {
  id: 'p', name: 'shop', image: 'example.com/go:1', originUrl: null, defaultBranch: null, protectedBranches: null, warmRecipes: null,
  recipes: [{ name: 'check', command: awkward, timeoutSeconds: 600, kind: 'check' }, { name: 'none', command: null, timeoutSeconds: 60, kind: 'full' }],
  createdBy: 'k', updatedBy: 'k', createdAt: '2026-12-03T10:00:00Z', updatedAt: '2026-12-03T10:00:00Z',
}

test('a round trip keeps every argument exactly: a newline, leading spaces, an empty one', () => {
  const draft = draftOf(project)
  expect(recipesOf(draft)[0]!.command).toEqual(awkward)
  expect(updateRequest(project, draft)).toEqual({})
})

test('changing the image sends the image alone, never the recipes', () => {
  const draft = draftOf(project)
  draft.image = 'example.com/go:2'
  expect(updateRequest(project, draft)).toEqual({ image: 'example.com/go:2' })
})

test('a changed argument sends the recipes, the others unchanged; an emptied origin is cleared', () => {
  const draft = draftOf({ ...project, originUrl: 'https://example.com/shop.git' })
  draft.recipes[0]!.arguments[4] = 'now filled'
  draft.origin = ''
  const request = updateRequest({ ...project, originUrl: 'https://example.com/shop.git' }, draft)
  expect(request.clearOriginUrl).toBe(true)
  expect(request.recipes?.[0]!.command).toEqual(['sh', '-c', 'echo first\necho second', '  leading spaces', 'now filled', 'trailing '])
  expect(request.recipes?.[1]!.command).toEqual([])
})

test('a new project starts with one recipe and sends no empty origin', () => {
  const draft = draftOf(undefined)
  draft.name = ' shop '
  draft.image = 'example.com/go:1'
  expect(createRequest(draft)).toEqual({ name: 'shop', image: 'example.com/go:1', recipes: [{ name: 'check', command: ['just', 'check'], timeoutSeconds: 600, kind: 'check' }] })
})
