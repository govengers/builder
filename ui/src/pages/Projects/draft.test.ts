import { expect, test } from 'bun:test'
import type { ProjectItem, RecipeUnits } from '@/api/types'
import { createRequest, draftOf, editOf, lineOfEntry, partsSummary, recipesOf, unitTimeoutConflict, unitsSummary, updateRequest } from './draft'

const awkward = ['sh', '-c', 'echo first\necho second', '  leading spaces', '', 'trailing ']
const project: ProjectItem = {
  id: 'p', name: 'shop', image: 'example.com/go:1', originUrl: null, defaultBranch: null, protectedBranches: null, warmRecipes: null, maximumRunning: null,
  originCredential: { set: false, setAt: null, clearedAt: null, reason: null }, originWebhookSecretRotatedAt: null,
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

test('a new project with an https origin sends its default branch and its lists, one entry per line', () => {
  const draft = draftOf(undefined)
  Object.assign(draft, { name: 'shop', image: 'example.com/go:1', origin: ' https://example.com/shop.git ', defaultBranch: ' main ', protectedBranches: 'main\n  release/*  \n\n', warmRecipes: 'check' })
  expect(createRequest(draft)).toMatchObject({ originUrl: 'https://example.com/shop.git', defaultBranch: 'main', protectedBranches: ['main', 'release/*'], warmRecipes: ['check'] })
})

test('a project without an origin sends none of its settings', () => {
  const draft = draftOf(undefined)
  Object.assign(draft, { name: 'shop', image: 'example.com/go:1', defaultBranch: 'main', protectedBranches: 'main' })
  const request = createRequest(draft)
  expect(request.defaultBranch).toBeUndefined()
  expect(request.protectedBranches).toBeUndefined()
})

test('a changed origin sends its default branch even when the branch stays', () => {
  const mirrored: ProjectItem = { ...project, originUrl: 'https://example.com/a.git', defaultBranch: 'main', protectedBranches: ['main'] }
  const draft = draftOf(mirrored)
  draft.origin = 'https://example.com/b.git'
  expect(updateRequest(mirrored, draft)).toEqual({ originUrl: 'https://example.com/b.git', defaultBranch: 'main' })
})

test('an emptied list sends the empty list, an emptied origin clears it with its settings', () => {
  const mirrored: ProjectItem = { ...project, originUrl: 'https://example.com/a.git', defaultBranch: 'main', protectedBranches: ['release/*'], warmRecipes: [] }
  const draft = draftOf(mirrored)
  draft.protectedBranches = ''
  expect(updateRequest(mirrored, draft)).toEqual({ protectedBranches: [] })
  draft.origin = ''
  expect(updateRequest(mirrored, draft)).toEqual({ clearOriginUrl: true })
})

test('an entry is found on the line it was typed on, empty lines counted', () => {
  expect(lineOfEntry('main\n\n  \nrelease/*\nrelease/*', 2)).toBe(5)
  expect(lineOfEntry('main', 0)).toBe(1)
})

test('an emptied default branch is sent empty, which clears it', () => {
  const mirrored: ProjectItem = { ...project, originUrl: 'ssh://example.com/a.git', defaultBranch: 'main' }
  const draft = draftOf(mirrored)
  draft.defaultBranch = ''
  expect(updateRequest(mirrored, draft)).toEqual({ defaultBranch: '' })
})

test('a recipe with units is kept as stored: no command, its declaration unchanged, and no update when nothing changed', () => {
  const units: RecipeUnits = { kind: 'go', packages: ['./...'], tags: ['integration'], flags: ['-race'], timeoutSeconds: 300 }
  const project = {
    id: '0192f0aa-0000-7000-8000-000000000001', name: 'shop', image: 'example.com/go:1', originUrl: null, defaultBranch: null, protectedBranches: [], warmRecipes: [],
    originCredential: { set: false, setAt: null, clearedAt: null, reason: null }, originWebhookSecretRotatedAt: null,
    recipes: [{ name: 'units', command: null, units, timeoutSeconds: 1800, kind: 'check' as const }, { name: 'lint', command: ['just', 'lint'], timeoutSeconds: 600, kind: 'check' as const }],
    maximumRunning: null, createdBy: '0192f0aa-0000-7000-8000-000000000002', updatedBy: '0192f0aa-0000-7000-8000-000000000002', createdAt: '2026-12-06T10:00:00Z', updatedAt: '2026-12-06T10:00:00Z',
  }
  const draft = draftOf(project)
  expect(recipesOf(draft)[0]).toEqual({ name: 'units', command: null, units, timeoutSeconds: 1800, kind: 'check' })
  expect(recipesOf(draft)[1]).toEqual({ name: 'lint', command: ['just', 'lint'], timeoutSeconds: 600, kind: 'check' })
  expect(updateRequest(project, draft)).toEqual({})
  draft.image = 'example.com/go:2'
  expect(updateRequest(project, draft)).toEqual({ image: 'example.com/go:2' })
  expect(unitsSummary(units)).toBe('go ./... (tags integration; -race; 300 s a unit)')
})

test('a units recipe\'s timeout below its unit timeout is named beside the field', () => {
  const recipe = { name: 'units', arguments: [], units: { kind: 'go' as const, packages: ['./...'], timeoutSeconds: 600 }, timeoutSeconds: 1800, kind: 'check' as const }
  expect(unitTimeoutConflict(recipe)).toBeUndefined()
  expect(unitTimeoutConflict({ ...recipe, timeoutSeconds: 300 })).toBe('At least 600 s: this recipe\'s unit timeout, which is set through the API.')
  expect(unitTimeoutConflict({ name: 'check', arguments: ['just'], timeoutSeconds: 1, kind: 'check' })).toBeUndefined()
})

test('a recipe with parts is kept as stored: an edit of the image sends no recipes', () => {
  const parts = [{ name: 'lint', command: ['just', 'lint'], shards: 1, timeoutSeconds: 600 }, { name: 'unit', command: ['just', 'test'], shards: 4, timeoutSeconds: 900 }]
  const project = {
    id: '0192f0aa-0000-7000-8000-000000000001', name: 'shop', image: 'example.com/go:1', originUrl: null, defaultBranch: null, protectedBranches: [], warmRecipes: [], maximumRunning: null,
    originCredential: { set: false, setAt: null, clearedAt: null, reason: null }, originWebhookSecretRotatedAt: null,
    recipes: [{ name: 'check', command: null, parts, timeoutSeconds: 900, kind: 'check' as const }],
    createdBy: '0192f0aa-0000-7000-8000-000000000002', updatedBy: '0192f0aa-0000-7000-8000-000000000002', createdAt: '2026-12-06T10:00:00Z', updatedAt: '2026-12-06T10:00:00Z',
  }
  const draft = draftOf(project)
  expect(recipesOf(draft)).toEqual([{ name: 'check', command: null, parts, timeoutSeconds: 900, kind: 'check' }])
  expect(updateRequest(project, draft)).toEqual({})
  draft.image = 'example.com/go:2'
  expect(updateRequest(project, draft)).toEqual({ image: 'example.com/go:2' })
  expect(partsSummary(parts)).toBe('lint, unit (4 shards)')
  // outputs and the closing part (B140) are kept the same way
  const closing = { command: ['just', 'cover'], timeoutSeconds: 60 }
  const gathering = { ...project, recipes: [{ name: 'check', command: null, parts: [{ ...parts[1]!, outputs: ['cover.out'] }], closing, timeoutSeconds: 900, kind: 'check' as const }] } // as the server orders it
  expect(recipesOf(draftOf(gathering))).toEqual(gathering.recipes)
  expect(updateRequest(gathering, draftOf(gathering))).toEqual({})
  expect(partsSummary(parts, closing)).toBe('lint, unit (4 shards), then closing')
  expect(partsSummary([{ name: 'cli', command: ['just', 'test'], shards: 8, targetSeconds: 45 }])).toBe('cli (up to 8 shards, 45 s)')
  expect(partsSummary([{ name: 'build', command: ['just'] }, { name: 'service', command: ['just'], shards: 3, needs: ['build'] }])).toBe('build, service (3 shards, after build)')
})

test('the run limit is sent when it changed, an emptied one clears it', () => {
  const draft = draftOf(project)
  draft.maximumRunning = 4
  expect(updateRequest(project, draft)).toEqual({ maximumRunning: 4 })
  const limited: ProjectItem = { ...project, maximumRunning: 4 }
  const emptied = draftOf(limited)
  expect(updateRequest(limited, emptied)).toEqual({})
  emptied.maximumRunning = null
  expect(updateRequest(limited, emptied)).toEqual({ clearMaximumRunning: true })
})

test('an edit compares with the project as it was opened, so a change made meanwhile is not undone', () => {
  const live: ProjectItem = JSON.parse(JSON.stringify(project)) as ProjectItem
  const edit = editOf(live)
  Object.assign(live, { maximumRunning: 1, image: 'example.com/go:9', originUrl: 'https://example.com/shop.git' })
  expect(edit.request(edit.draft)).toEqual({})
  edit.draft.image = 'example.com/go:2'
  expect(edit.request(edit.draft)).toEqual({ image: 'example.com/go:2' })
})
