<script setup lang="ts">
// Create or edit a project in a dialog (an admin's, design "API of M1"): name (a slug, only at
// creation: it never changes, B60), image, origin URL and the recipes. A recipe's command is an
// argument list, one argument per line, as the sandbox runs it (B70). The server validates; a
// refused field shows its sentence under the field.
import { computed, ref, watch } from 'vue'
import { calls } from '@/api/api'
import { ApiError } from '@/api/runtime'
import type { ProjectItem, Recipe, RecipeKind } from '@/api/types'
import { useLivePair } from '@/api/vue'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Dialog from '@/ui/Dialog/Dialog.vue'
import Field from '@/ui/Field/Field.vue'
import Icon from '@/ui/Icon/Icon.vue'
import Input from '@/ui/Input/Input.vue'
import Select from '@/ui/Select/Select.vue'
import Textarea from '@/ui/Textarea/Textarea.vue'

const props = defineProps<{ project?: ProjectItem | undefined }>()
const open = defineModel<boolean>({ default: false })
const emit = defineEmits<{ saved: [project: ProjectItem] }>()
const pair = useLivePair()

interface RecipeDraft { name: string; command: string; timeoutSeconds: number | null; kind: RecipeKind }
const name = ref('')
const image = ref('')
const origin = ref('')
const recipes = ref<RecipeDraft[]>([])
const fields = ref<Readonly<Record<string, string>>>({})
const failure = ref<string>()
const saving = ref(false)
const editing = computed(() => props.project !== undefined)
const kinds = [{ value: 'check', label: 'check' }, { value: 'full', label: 'full' }]

function reset(): void {
  const project = props.project
  name.value = project?.name ?? ''
  image.value = project?.image ?? ''
  origin.value = project?.originUrl ?? ''
  recipes.value = (project?.recipes ?? []).map((recipe) => ({ name: recipe.name, command: (recipe.command ?? []).join('\n'), timeoutSeconds: recipe.timeoutSeconds, kind: recipe.kind }))
  if (recipes.value.length === 0) recipes.value.push({ name: 'check', command: 'just\ncheck', timeoutSeconds: 600, kind: 'check' })
  fields.value = {}
  failure.value = undefined
}
watch(open, (now) => { if (now) reset() }, { immediate: true })

const toRecipes = (): Recipe[] => recipes.value.map((recipe) => ({
  name: recipe.name.trim(), command: recipe.command.split('\n').map((argument) => argument.trim()).filter((argument) => argument !== ''),
  timeoutSeconds: recipe.timeoutSeconds ?? 0, kind: recipe.kind,
}))
const fieldError = (key: string): string | undefined => fields.value[key]

async function save(): Promise<void> {
  saving.value = true
  fields.value = {}
  failure.value = undefined
  const originUrl = origin.value.trim()
  try {
    const saved = props.project === undefined
      ? await pair.value.connection.call(calls.createProject, {}, { name: name.value.trim(), image: image.value.trim(), recipes: toRecipes(), ...(originUrl === '' ? {} : { originUrl }) })
      : await pair.value.connection.call(calls.updateProject, { name: props.project.name }, {
        image: image.value.trim(), recipes: toRecipes(), ...(originUrl === '' ? { clearOriginUrl: true } : { originUrl }),
      })
    open.value = false
    emit('saved', saved)
  } catch (error) {
    if (error instanceof ApiError && Object.keys(error.fields).length > 0) fields.value = error.fields
    else if (error instanceof ApiError && error.code === 'conflict') fields.value = { name: 'A project of this name exists.' }
    failure.value = error instanceof ApiError && error.code === 'forbidden' ? 'Only an admin key may change projects.' : 'The project was not saved. Check the fields.'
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
        <Input v-model="name" name="name" autocomplete="off" />
      </Field>
      <Field label="Image" hint="The sandbox image the recipes run in, e.g. example.com/builder/go:1." :error="fieldError('image')" required>
        <Input v-model="image" name="image" autocomplete="off" />
      </Field>
      <Field label="Origin URL" hint="Optional: the repository a run with a ref fetches from. Without credentials." :error="fieldError('originUrl')">
        <Input v-model="origin" name="originUrl" type="url" autocomplete="off" />
      </Field>
      <fieldset class="recipes">
        <legend>Recipes</legend>
        <div v-for="(recipe, index) in recipes" :key="index" class="recipe">
          <Field label="Name" :error="fieldError(`recipes[${index}].name`)"><Input v-model="recipe.name" :name="`recipes.${index}.name`" /></Field>
          <Field label="Kind"><Select v-model="recipe.kind" :options="kinds" :name="`recipes.${index}.kind`" /></Field>
          <Field label="Timeout (s)" :error="fieldError(`recipes[${index}].timeoutSeconds`)"><Input v-model="recipe.timeoutSeconds" type="number" min="1" :name="`recipes.${index}.timeoutSeconds`" /></Field>
          <Field class="recipe__command" label="Command, one argument per line" :error="fieldError(`recipes[${index}].command`)">
            <Textarea v-model="recipe.command" :rows="2" :name="`recipes.${index}.command`" />
          </Field>
          <Button variant="ghost" size="sm" :label="`Remove recipe ${recipe.name}`" @click="recipes.splice(index, 1)"><template #icon><Icon name="trash" /></template></Button>
        </div>
        <p v-if="fieldError('recipes')" class="recipes__error">{{ fieldError('recipes') }}</p>
        <Button size="sm" @click="recipes.push({ name: '', command: '', timeoutSeconds: 600, kind: 'check' })"><template #icon><Icon name="plus" /></template>Add recipe</Button>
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
.recipe__command { grid-column: 1 / 4; }
.recipes__error { color: var(--ui-danger); font-size: var(--ui-text-sm); }
@media (max-width: 40rem) {
  .recipe { grid-template-columns: minmax(0, 1fr); }
  .recipe__command { grid-column: auto; }
}
</style>
