// The edit state of a project's form and the request it sends (design B13, B70): a recipe's
// command is an argument list kept exactly as stored, an argument per field, never split, joined
// or trimmed; an update sends only the fields that changed, so editing the image leaves the
// recipes untouched.
import type { CreateProjectRequest, ProjectItem, Recipe, RecipeKind, UpdateProjectRequest } from '@/api/types'

export interface RecipeDraft {
  name: string
  arguments: string[]
  timeoutSeconds: number | null
  kind: RecipeKind
}

export interface ProjectDraft {
  name: string
  image: string
  origin: string
  recipes: RecipeDraft[]
}

/** The recipe a new project starts with. */
export const firstRecipe = (): RecipeDraft => ({ name: 'check', arguments: ['just', 'check'], timeoutSeconds: 600, kind: 'check' })

/** The form's state of a project, or of a new one. */
export function draftOf(project: ProjectItem | undefined): ProjectDraft {
  if (project === undefined) return { name: '', image: '', origin: '', recipes: [firstRecipe()] }
  return {
    name: project.name, image: project.image, origin: project.originUrl ?? '',
    recipes: (project.recipes ?? []).map((recipe) => ({ name: recipe.name, arguments: [...(recipe.command ?? [])], timeoutSeconds: recipe.timeoutSeconds, kind: recipe.kind })),
  }
}

/** The recipes of a draft as the API takes them: the arguments exactly as typed. */
export function recipesOf(draft: ProjectDraft): Recipe[] {
  return draft.recipes.map((recipe) => ({ name: recipe.name.trim(), command: [...recipe.arguments], timeoutSeconds: recipe.timeoutSeconds ?? 0, kind: recipe.kind }))
}

/** The request that creates the draft's project. */
export function createRequest(draft: ProjectDraft): CreateProjectRequest {
  const origin = draft.origin.trim()
  return { name: draft.name.trim(), image: draft.image.trim(), recipes: recipesOf(draft), ...(origin === '' ? {} : { originUrl: origin }) }
}

/** The request that changes project into the draft: only what differs; empty when nothing does. */
export function updateRequest(project: ProjectItem, draft: ProjectDraft): UpdateProjectRequest {
  const request: UpdateProjectRequest = {}
  const image = draft.image.trim()
  if (image !== project.image) request.image = image
  const origin = draft.origin.trim()
  if (origin !== (project.originUrl ?? '')) {
    if (origin === '') request.clearOriginUrl = true
    else request.originUrl = origin
  }
  const recipes = recipesOf(draft)
  const stored = (project.recipes ?? []).map((recipe) => ({ ...recipe, command: recipe.command ?? [] }))
  if (JSON.stringify(recipes) !== JSON.stringify(stored)) request.recipes = recipes
  return request
}
