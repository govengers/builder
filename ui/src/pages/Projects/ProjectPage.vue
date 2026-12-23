<script setup lang="ts">
// One project, live: image, origin and recipes; an admin edits it here.
import { describeError } from '@/errors'
import { computed, ref } from 'vue'
import { live } from '@/api/api'
import { ApiError } from '@/api/runtime'
import { useLive } from '@/api/vue'
import { isAdmin } from '@/session'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import EmptyState from '@/ui/EmptyState/EmptyState.vue'
import Icon from '@/ui/Icon/Icon.vue'
import Page from '@/ui/Page/Page.vue'
import PageHeader from '@/ui/PageHeader/PageHeader.vue'
import Skeleton from '@/ui/Skeleton/Skeleton.vue'
import { formatDateTime } from '@/datetime'
import ProjectForm from './ProjectForm.vue'
import { partsSummary, unitsSummary } from './draft'

const props = defineProps<{ name: string }>()
const read = useLive(live['projects.item'], () => ({ name: props.name }))
const project = computed(() => read.data.value)
const notFound = computed(() => read.error.value instanceof ApiError && read.error.value.code === 'not_found')
const editing = ref(false)
</script>

<template>
  <Page data-page="project">
    <EmptyState v-if="notFound" icon="search" title="No such project">
      <template #action><Button :to="{ name: 'projects' }">All projects</Button></template>
    </EmptyState>
    <Banner v-else-if="read.error.value" variant="danger">
      The project could not be read ({{ describeError(read.error.value) }}).
      <template #action><Button size="sm" @click="read.retry()">Retry</Button></template>
    </Banner>
    <Skeleton v-else-if="!project" :lines="4" />
    <template v-else>
      <PageHeader :title="project.name" :back="{ name: 'projects' }" back-label="Projects" :subtitle="`git remote /git/${project.name}.git`">
        <template v-if="isAdmin()" #actions>
          <Button data-action="updateProject" @click="editing = true"><template #icon><Icon name="pencil" /></template>Edit</Button>
        </template>
      </PageHeader>
      <section class="card">
        <dl class="facts">
          <dt>Image</dt><dd class="mono">{{ project.image }}</dd>
          <dt>Runs at once</dt><dd>{{ project.maximumRunning ?? 'no limit' }}</dd>
          <dt>Origin</dt><dd class="mono">{{ project.originUrl ?? 'none' }}</dd>
          <template v-if="project.originUrl">
            <dt>Default branch</dt><dd class="mono">{{ project.defaultBranch ?? 'none' }}</dd>
            <dt>Protected branches</dt><dd class="mono">{{ (project.protectedBranches ?? []).join(', ') || (project.defaultBranch ?? 'none') }}</dd>
            <dt>Warm recipes</dt><dd class="mono">{{ (project.warmRecipes ?? []).join(', ') || 'none' }}</dd>
          </template>
          <dt>Created</dt><dd>{{ formatDateTime(project.createdAt) }}</dd>
          <dt>Changed</dt><dd>{{ formatDateTime(project.updatedAt) }}</dd>
        </dl>
      </section>
      <section class="card">
        <h2>Recipes</h2>
        <p v-if="(project.recipes ?? []).length === 0" class="muted">No recipe yet.</p>
        <table v-else class="table">
          <thead><tr><th>Name</th><th>Kind</th><th>Command</th><th>Timeout</th></tr></thead>
          <tbody>
            <tr v-for="recipe in project.recipes ?? []" :key="recipe.name">
              <td>{{ recipe.name }}</td><td>{{ recipe.kind }}</td><td class="mono">{{ recipe.units ? `units: ${unitsSummary(recipe.units)}` : recipe.parts ? `parts: ${partsSummary(recipe.parts, recipe.closing)}` : (recipe.command ?? []).join(' ') }}</td><td class="num">{{ recipe.timeoutSeconds }} s</td>
            </tr>
          </tbody>
        </table>
      </section>
      <ProjectForm v-model="editing" :project="project" />
    </template>
  </Page>
</template>

<style scoped>
.card { display: grid; gap: var(--ui-space-3); padding: var(--ui-space-4) var(--ui-space-5); border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-card); background: var(--ui-surface); }
h2 { font-size: var(--ui-text-sm); font-weight: var(--ui-weight-semibold); }
.facts { display: grid; grid-template-columns: max-content minmax(0, 1fr); gap: var(--ui-space-2) var(--ui-space-4); margin: 0; font-size: var(--ui-text-sm); }
.facts dt { color: var(--ui-muted); }
.facts dd { margin: 0; overflow-wrap: anywhere; }
.muted { color: var(--ui-muted); }
.table { width: 100%; border-collapse: collapse; font-size: var(--ui-text-sm); }
.table th { padding: var(--ui-space-2) var(--ui-space-3); color: var(--ui-muted); font-weight: var(--ui-weight-medium); text-align: left; }
.table td { padding: var(--ui-space-2) var(--ui-space-3); border-top: var(--ui-border-width) solid var(--ui-border); overflow-wrap: anywhere; }
.mono { font-size: var(--ui-text-xs); }
</style>
