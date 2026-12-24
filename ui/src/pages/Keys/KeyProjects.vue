<script setup lang="ts">
// Binds an agent key to projects, or widens it to every project again (an admin's, B175). The two
// are two buttons: an emptied field never widens a key.
import { ref, watch } from 'vue'
import { calls } from '@/api/api'
import type { KeyItem, SetKeyProjectsRequest } from '@/api/types'
import { useLivePair } from '@/api/vue'
import Button from '@/ui/Button/Button.vue'
import Dialog from '@/ui/Dialog/Dialog.vue'
import Field from '@/ui/Field/Field.vue'
import Input from '@/ui/Input/Input.vue'
import { toast } from '@/ui/Toast/toast'
import { bindFailure, parseProjects, projectsHint } from './keys'

/** The key the dialog is about; undefined closes it. */
const key = defineModel<KeyItem | undefined>()
const pair = useLivePair()
// the key the dialog names, kept while the closing dialog fades
const shown = ref<KeyItem>()
const projects = ref('')
const failure = ref<string>()
const saving = ref(false)

watch(key, (now) => {
  if (now === undefined) return
  shown.value = now
  projects.value = (now.projects ?? []).join(', ')
  failure.value = undefined
})

async function save(body: SetKeyProjectsRequest): Promise<void> {
  const target = key.value
  if (target === undefined) return
  saving.value = true
  failure.value = undefined
  try {
    await pair.value.connection.call(calls.setKeyProjects, { id: target.id }, body)
    toast({ message: body.projects ? `The key ${target.name} is bound to ${body.projects.join(', ')}.` : `The key ${target.name} takes every project.`, variant: 'success' })
    key.value = undefined
  } catch (error) {
    failure.value = bindFailure(error)
  } finally {
    saving.value = false
  }
}

function bind(): void {
  const names = parseProjects(projects.value)
  if (names.length > 0) void save({ projects: names })
}
</script>

<template>
  <Dialog :model-value="key !== undefined" :title="`Projects of the key ${shown?.name}`" :persistent="saving" size="md"
    description="Its agent dials again at once; runs of projects it may no longer judge end errored."
    @update:model-value="(open) => { if (!open) key = undefined }">
    <form id="key-projects-form" novalidate @submit.prevent="bind">
      <Field label="Projects" :hint="projectsHint" :error="failure">
        <Input v-model="projects" name="projects" autocomplete="off" :disabled="saving" />
      </Field>
    </form>
    <template #actions>
      <Button :disabled="saving" @click="key = undefined">Cancel</Button>
      <Button v-if="shown?.projects?.length" :disabled="saving" data-action="everyProject" @click="save({ everyProject: true })">Every project</Button>
      <Button type="submit" form="key-projects-form" variant="primary" :loading="saving" :disabled="parseProjects(projects).length === 0" data-action="bindProjects">Bind</Button>
    </template>
  </Dialog>
</template>
