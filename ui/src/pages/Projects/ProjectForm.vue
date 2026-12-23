<script setup lang="ts">
// Create or edit a project in a dialog (an admin's, design "API of M1"): name (a slug, only at
// creation: it never changes, B60), image, origin URL with its settings (B110: the default branch,
// the protected patterns, the warm recipes) and the recipes. A recipe's command is its argument
// list, one field per argument, kept exactly (draft.ts, B70); an edit sends only what changed. The
// server validates; a refused field shows its sentence under the field, an entry of a list with
// its line.
import { computed, ref, watch } from 'vue'
import { calls } from '@/api/api'
import { isPaused, pausedSentence } from '@/errors'
import { ApiError } from '@/api/runtime'
import type { ProjectItem } from '@/api/types'
import { useLivePair } from '@/api/vue'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Dialog from '@/ui/Dialog/Dialog.vue'
import Field from '@/ui/Field/Field.vue'
import Icon from '@/ui/Icon/Icon.vue'
import Input from '@/ui/Input/Input.vue'
import Select from '@/ui/Select/Select.vue'
import Textarea from '@/ui/Textarea/Textarea.vue'
import { createRequest, draftOf, editOf, lineOfEntry, partsSummary, type ProjectDraft, unitTimeoutConflict, unitsSummary } from './draft'

const props = defineProps<{ project?: ProjectItem | undefined }>()
const open = defineModel<boolean>({ default: false })
const emit = defineEmits<{ saved: [project: ProjectItem] }>()
const pair = useLivePair()

const draft = ref<ProjectDraft>(draftOf(undefined))
const fields = ref<Readonly<Record<string, string>>>({})
const failure = ref<string>()
const saving = ref(false)
let edit: ReturnType<typeof editOf> | undefined
const editing = computed(() => props.project !== undefined)
const kinds = [{ value: 'check', label: 'check' }, { value: 'full', label: 'full' }]

watch(open, (now) => {
  if (!now) return
  edit = props.project === undefined ? undefined : editOf(props.project)
  draft.value = edit?.draft ?? draftOf(undefined)
  fields.value = {}
  failure.value = undefined
}, { immediate: true })

const fieldError = (key: string): string | undefined => fields.value[key]

/** The error of a one-per-line list: its own, or the first of its entries with the line it is on
 * as typed (empty lines count, though they send nothing). */
function listError(key: 'protectedBranches' | 'warmRecipes'): string | undefined {
  if (fields.value[key] !== undefined) return fields.value[key]
  const entry = Object.keys(fields.value).map((field) => new RegExp(`^${key}\\[(\\d+)\\]$`).exec(field)).find((match) => match !== null)
  if (!entry) return undefined
  return `Line ${lineOfEntry(draft.value[key], Number(entry[1]))}: ${fields.value[entry[0]]}`
}

const hasOrigin = computed(() => draft.value.origin.trim() !== '')

async function save(): Promise<void> {
  saving.value = true
  fields.value = {}
  failure.value = undefined
  try {
    let saved: ProjectItem
    if (props.project === undefined || edit === undefined) {
      saved = await pair.value.connection.call(calls.createProject, {}, createRequest(draft.value))
    } else {
      const change = edit.request(draft.value)
      saved = Object.keys(change).length === 0 ? props.project : await pair.value.connection.call(calls.updateProject, { name: props.project.name }, change)
    }
    open.value = false
    emit('saved', saved)
  } catch (error) {
    if (error instanceof ApiError && Object.keys(error.fields).length > 0) fields.value = error.fields
    else if (error instanceof ApiError && error.code === 'conflict') fields.value = { name: 'A project of this name exists.' }
    if (isPaused(error)) failure.value = `The project was not saved: ${pausedSentence}.`
    else failure.value = error instanceof ApiError && error.code === 'forbidden' ? 'Only an admin key may change projects.' : 'The project was not saved. Check the fields.'
  } finally {
    saving.value = false
  }
}
</script>

<template>
  <Dialog v-model="open" :title="editing ? `Edit ${project?.name}` : 'New project'" size="lg">
    <form id="project-form" class="form" novalidate @submit.prevent="save">
      <Banner v-if="failure" variant="danger">{{ failure }}</Banner>
      <Field v-if="!editing" label="Name" hint="Lower-case letters, digits and dashes; the git URL is /git/<name>.git. It never changes." :error="fieldError('name')" required>
        <Input v-model="draft.name" name="name" autocomplete="off" />
      </Field>
      <Field label="Image" hint="The sandbox image the recipes run in, e.g. example.com/builder/go:1." :error="fieldError('image')" required>
        <Input v-model="draft.image" name="image" autocomplete="off" />
      </Field>
      <Field v-if="editing" label="Runs at once" hint="Optional: the most runs of this project executing at once, 1 to 1000. Empty: no limit." :error="fieldError('maximumRunning')">
        <Input v-model="draft.maximumRunning" name="maximumRunning" type="number" min="1" max="1000" />
      </Field>
      <Field label="Origin URL" hint="Optional: the repository a run with a ref fetches from. Without credentials." :error="fieldError('originUrl')">
        <Input v-model="draft.origin" name="originUrl" type="url" autocomplete="off" />
      </Field>
      <template v-if="hasOrigin">
        <Field label="Default branch" hint="The origin's branch the pool's base and the warm recipes follow, e.g. main. Required with an https origin; emptied, it is cleared." :error="fieldError('defaultBranch')">
          <Input v-model="draft.defaultBranch" name="defaultBranch" autocomplete="off" />
        </Field>
        <Field label="Protected branches" hint="Optional, one pattern per line, without refs/heads/; a * matches within one path component (release/*). Empty: the default branch alone." :error="listError('protectedBranches')">
          <Textarea v-model="draft.protectedBranches" :rows="2" name="protectedBranches" />
        </Field>
        <Field label="Warm recipes" hint="Optional, one recipe's name per line, at most 5: run ahead on every new head of the default branch, while it is protected." :error="listError('warmRecipes')">
          <Textarea v-model="draft.warmRecipes" :rows="2" name="warmRecipes" />
        </Field>
      </template>
      <fieldset class="recipes">
        <legend>Recipes</legend>
        <div v-for="(recipe, index) in draft.recipes" :key="index" class="recipe">
          <Field label="Name" :error="fieldError(`recipes[${index}].name`)"><Input v-model="recipe.name" :name="`recipes.${index}.name`" /></Field>
          <Field label="Kind"><Select v-model="recipe.kind" :options="kinds" :name="`recipes.${index}.kind`" /></Field>
          <Field label="Timeout (s)" :error="fieldError(`recipes[${index}].timeoutSeconds`) ?? unitTimeoutConflict(recipe)"><Input v-model="recipe.timeoutSeconds" type="number" min="1" :name="`recipes.${index}.timeoutSeconds`" /></Field>
          <Button variant="ghost" size="sm" :label="`Remove recipe ${recipe.name}`" @click="draft.recipes.splice(index, 1)"><template #icon><Icon name="trash" /></template></Button>
          <p v-if="recipe.units" class="recipe__units" :data-units="recipe.name">
            Units: <span class="mono">{{ unitsSummary(recipe.units) }}</span>. Declared through the API; this form keeps them as they are.
          </p>
          <p v-else-if="recipe.parts" class="recipe__units" :data-parts="recipe.name">
            Parts: <span class="mono">{{ partsSummary(recipe.parts, recipe.closing) }}</span>. Declared through the API, each with its own command and timeout; this form keeps them as they are.
          </p>
          <fieldset v-else class="recipe__command">
            <legend>Command: one argument per field, exactly as passed</legend>
            <div v-for="(_, position) in recipe.arguments" :key="position" class="argument">
              <Field :label="`Argument ${position + 1}`" hide-label>
                <Textarea v-model="recipe.arguments[position]" :rows="1" :name="`recipes.${index}.command.${position}`" />
              </Field>
              <Button variant="ghost" size="sm" :label="`Remove argument ${position + 1}`" @click="recipe.arguments.splice(position, 1)"><template #icon><Icon name="x" /></template></Button>
            </div>
            <p v-if="fieldError(`recipes[${index}].command`)" class="recipes__error">{{ fieldError(`recipes[${index}].command`) }}</p>
            <Button size="sm" variant="ghost" @click="recipe.arguments.push('')"><template #icon><Icon name="plus" /></template>Add argument</Button>
          </fieldset>
        </div>
        <p v-if="fieldError('recipes')" class="recipes__error">{{ fieldError('recipes') }}</p>
        <Button size="sm" @click="draft.recipes.push({ name: '', arguments: [''], timeoutSeconds: 600, kind: 'check' })"><template #icon><Icon name="plus" /></template>Add recipe</Button>
      </fieldset>
    </form>
    <template #actions>
      <Button @click="open = false">Cancel</Button>
      <Button type="submit" form="project-form" variant="primary" :loading="saving" :data-action="editing ? 'updateProject' : 'createProject'">{{ editing ? 'Save' : 'Create project' }}</Button>
    </template>
  </Dialog>
</template>

<style scoped>
.form { display: grid; gap: var(--ui-space-4); }
.recipes { display: grid; gap: var(--ui-space-3); margin: 0; padding: 0; border: 0; }
.recipes legend { margin-bottom: var(--ui-space-2); font-weight: var(--ui-weight-semibold); }
.recipe { display: grid; grid-template-columns: minmax(0, 1fr) 7rem 7rem auto; gap: var(--ui-space-3); align-items: end; padding: var(--ui-space-3); border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-control); }
.recipe__units { grid-column: 1 / -1; color: var(--ui-muted); font-size: var(--ui-text-sm); }
.recipe__command { display: grid; gap: var(--ui-space-2); grid-column: 1 / -1; margin: 0; padding: 0; border: 0; }
.recipe__command legend { margin-bottom: var(--ui-space-1); color: var(--ui-muted); font-size: var(--ui-text-sm); }
.argument { display: grid; grid-template-columns: minmax(0, 1fr) auto; gap: var(--ui-space-2); align-items: start; }
.argument :deep(textarea) { font-family: var(--ui-font-mono); }
.recipes__error { color: var(--ui-danger); font-size: var(--ui-text-sm); }
@media (max-width: 40rem) {
  .recipe { grid-template-columns: minmax(0, 1fr); }
  .recipe__command { grid-column: auto; }
}
</style>
