// The edit state of a project's form and the request it sends (design B13, B70, B110): a recipe's
// command is an argument list kept exactly as stored, an argument per field, never split, joined
// or trimmed; an update sends only the fields that changed, so editing the image leaves the
// recipes untouched. The origin's settings (its default branch, the protected patterns and the
// warm recipes) are edited one per line. A recipe with units (B119) or parts (B135) is shown and
// kept as stored: its declaration is not edited here yet, and its command stays null.
import type { CreateProjectRequest, ProjectItem, Recipe, RecipeClosing, RecipeKind, RecipePart, RecipeUnits, UpdateProjectRequest } from '@/api/types'

export interface RecipeDraft {
  name: string
  arguments: string[]
  /** The recipe's units declaration, kept exactly as stored; none for a command recipe. */
  units?: RecipeUnits
  /** The recipe's parts declaration, kept exactly as stored; none for a command recipe. */
  parts?: RecipePart[]
  /** The part that runs after the others (B140), kept like the parts. */
  closing?: RecipeClosing
  timeoutSeconds: number | null
  kind: RecipeKind
}

export interface ProjectDraft {
  name: string
  image: string
  origin: string
  defaultBranch: string
  /** One pattern per line. */
  protectedBranches: string
  /** One recipe's name per line. */
  warmRecipes: string
  /** The most runs executing at once, null for no limit; a new project has none. */
  maximumRunning: number | null
  recipes: RecipeDraft[]
}

/** The recipe a new project starts with. */
export const firstRecipe = (): RecipeDraft => ({ name: 'check', arguments: ['just', 'check'], timeoutSeconds: 600, kind: 'check' })

/** The form's state of a project, or of a new one. */
export function draftOf(project: ProjectItem | undefined): ProjectDraft {
  if (project === undefined) return { name: '', image: '', origin: '', defaultBranch: '', protectedBranches: '', warmRecipes: '', maximumRunning: null, recipes: [firstRecipe()] }
  return {
    name: project.name, image: project.image, origin: project.originUrl ?? '', defaultBranch: project.defaultBranch ?? '',
    protectedBranches: (project.protectedBranches ?? []).join('\n'), warmRecipes: (project.warmRecipes ?? []).join('\n'),
    maximumRunning: project.maximumRunning,
    recipes: (project.recipes ?? []).map((recipe) => ({
      name: recipe.name, arguments: [...(recipe.command ?? [])], ...(recipe.units ? { units: recipe.units } : {}), ...(recipe.parts ? { parts: recipe.parts } : {}), ...(recipe.closing ? { closing: recipe.closing } : {}),
      timeoutSeconds: recipe.timeoutSeconds, kind: recipe.kind,
    })),
  }
}

/** The recipes of a draft as the API takes them: the arguments exactly as typed, or the units or parts as stored with no command. */
export function recipesOf(draft: ProjectDraft): Recipe[] {
  return draft.recipes.map((recipe) => recipe.units || recipe.parts
    ? {
        name: recipe.name.trim(), command: null, ...(recipe.units ? { units: recipe.units } : {}), ...(recipe.parts ? { parts: recipe.parts } : {}), ...(recipe.closing ? { closing: recipe.closing } : {}),
        timeoutSeconds: recipe.timeoutSeconds ?? 0, kind: recipe.kind,
      }
    : { name: recipe.name.trim(), command: [...recipe.arguments], timeoutSeconds: recipe.timeoutSeconds ?? 0, kind: recipe.kind })
}

/**
 * What the form says beside a units recipe's timeout when it falls below the stored unit timeout,
 * which the form cannot change (B119: a unit never outlasts its run); undefined otherwise.
 */
export function unitTimeoutConflict(recipe: RecipeDraft): string | undefined {
  const unit = recipe.units?.timeoutSeconds
  if (unit === undefined || recipe.timeoutSeconds === null || recipe.timeoutSeconds >= unit) return undefined
  return `At least ${unit} s: this recipe's unit timeout, which is set through the API.`
}

/** A units declaration in one line, as the project's pages show it: "go ./... (tags a, b; -race; 600 s a unit)". */
export function unitsSummary(units: RecipeUnits): string {
  const details = [
    ...((units.tags ?? []).length > 0 ? [`tags ${(units.tags ?? []).join(', ')}`] : []),
    ...(units.flags ?? []),
    ...(units.timeoutSeconds ? [`${units.timeoutSeconds} s a unit`] : []),
    ...((units.uncached ?? []).length > 0 ? [`uncached ${(units.uncached ?? []).join(', ')}`] : []),
  ]
  return `${units.kind} ${(units.packages ?? []).join(' ')}${details.length > 0 ? ` (${details.join('; ')})` : ''}`
}

/** A parts declaration in one line, in its declared order: "lint, unit (4 shards), then closing". */
export function partsSummary(parts: RecipePart[], closing?: RecipeClosing | null): string {
  const listed = parts.map((part) => {
    const details: string[] = []
    if ((part.shards ?? 1) > 1) details.push(part.targetSeconds ? `up to ${part.shards} shards, ${part.targetSeconds} s` : `${part.shards} shards`)
    if (part.needs?.length) details.push(`after ${part.needs.join(' and ')}`)
    return details.length > 0 ? `${part.name} (${details.join(', ')})` : part.name
  }).join(', ')
  return closing ? `${listed}, then closing` : listed
}

/** The entries of a one-per-line field: each line trimmed, the empty ones dropped. */
export function linesOf(text: string): string[] {
  return text.split('\n').map((line) => line.trim()).filter((line) => line !== '')
}

/** The line, counted as typed from 1, empty lines included, of the entry at index of linesOf(text). */
export function lineOfEntry(text: string, index: number): number {
  let entries = -1
  const lines = text.split('\n')
  for (const [line, content] of lines.entries()) {
    if (content.trim() !== '' && ++entries === index) return line + 1
  }
  return index + 1
}

/** The request that creates the draft's project. */
export function createRequest(draft: ProjectDraft): CreateProjectRequest {
  const origin = draft.origin.trim()
  const request: CreateProjectRequest = { name: draft.name.trim(), image: draft.image.trim(), recipes: recipesOf(draft) }
  if (origin === '') return request
  request.originUrl = origin
  const defaultBranch = draft.defaultBranch.trim()
  if (defaultBranch !== '') request.defaultBranch = defaultBranch
  const protectedBranches = linesOf(draft.protectedBranches)
  if (protectedBranches.length > 0) request.protectedBranches = protectedBranches
  const warmRecipes = linesOf(draft.warmRecipes)
  if (warmRecipes.length > 0) request.warmRecipes = warmRecipes
  return request
}

/** An edit of a project as it was when the dialog opened: its draft, and the request for what
 * that draft changed. A change another admin makes meanwhile is in neither, so it is never undone. */
export function editOf(project: ProjectItem): { draft: ProjectDraft, request: (draft: ProjectDraft) => UpdateProjectRequest } {
  const opened = JSON.parse(JSON.stringify(project)) as ProjectItem
  return { draft: draftOf(opened), request: (draft) => updateRequest(opened, draft) }
}

/** The request that changes project into the draft: only what differs; empty when nothing does.
 * An emptied origin clears it with its settings; a list emptied sends the empty list. */
export function updateRequest(project: ProjectItem, draft: ProjectDraft): UpdateProjectRequest {
  const request: UpdateProjectRequest = {}
  const image = draft.image.trim()
  if (image !== project.image) request.image = image
  const origin = draft.origin.trim()
  if (origin !== (project.originUrl ?? '')) {
    if (origin === '') request.clearOriginUrl = true
    else request.originUrl = origin
  }
  if (origin !== '') {
    const defaultBranch = draft.defaultBranch.trim()
    // A changed origin sends its default branch whether it changed or not: the server asks for it.
    // An emptied one is sent empty, which clears it, and which the server refuses for an https origin.
    if (defaultBranch !== '' && (defaultBranch !== (project.defaultBranch ?? '') || request.originUrl !== undefined)) request.defaultBranch = defaultBranch
    else if (defaultBranch === '' && (project.defaultBranch ?? '') !== '') request.defaultBranch = ''
    const protectedBranches = linesOf(draft.protectedBranches)
    if (JSON.stringify(protectedBranches) !== JSON.stringify(project.protectedBranches ?? [])) request.protectedBranches = protectedBranches
    const warmRecipes = linesOf(draft.warmRecipes)
    if (JSON.stringify(warmRecipes) !== JSON.stringify(project.warmRecipes ?? [])) request.warmRecipes = warmRecipes
  }
  // An emptied number field holds no number: it clears the limit.
  const maximumRunning = typeof draft.maximumRunning === 'number' ? draft.maximumRunning : null
  if (maximumRunning !== project.maximumRunning) {
    if (maximumRunning === null) request.clearMaximumRunning = true
    else request.maximumRunning = maximumRunning
  }
  const recipes = recipesOf(draft)
  const stored = (project.recipes ?? []).map((recipe) => (recipe.units || recipe.parts ? recipe : { ...recipe, command: recipe.command ?? [] }))
  if (JSON.stringify(recipes) !== JSON.stringify(stored)) request.recipes = recipes
  return request
}
