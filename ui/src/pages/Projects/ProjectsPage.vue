<script setup lang="ts">
// The projects (design "API of M1"), live: every project with its image, origin and recipes; an
// admin creates one here.
import { describeError } from '@/errors'
import { ref } from 'vue'
import { useRouter } from 'vue-router'
import { live } from '@/api/api'
import { useLiveList } from '@/api/vue'
import { isAdmin } from '@/session'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import EmptyState from '@/ui/EmptyState/EmptyState.vue'
import Icon from '@/ui/Icon/Icon.vue'
import Page from '@/ui/Page/Page.vue'
import Pagination from '@/ui/Pagination/Pagination.vue'
import PageHeader from '@/ui/PageHeader/PageHeader.vue'
import Skeleton from '@/ui/Skeleton/Skeleton.vue'
import ProjectForm from './ProjectForm.vue'

const router = useRouter()
const projects = useLiveList(live.projects, { sort: ['name'], limit: 50 })
const creating = ref(false)
</script>

<template>
  <Page data-page="projects">
    <PageHeader title="Projects" subtitle="The repositories builder runs recipes for.">
      <template v-if="isAdmin()" #actions>
        <Button variant="primary" data-action="createProject" @click="creating = true"><template #icon><Icon name="plus" /></template>New project</Button>
      </template>
    </PageHeader>
    <Banner v-if="projects.error.value" variant="danger">
      The projects could not be read ({{ describeError(projects.error.value) }}).
      <template #action><Button size="sm" @click="projects.retry()">Retry</Button></template>
    </Banner>
    <Skeleton v-else-if="projects.loading.value" :lines="4" />
    <EmptyState v-else-if="projects.items.value.length === 0" icon="folder" title="No project yet"
      :description="isAdmin() ? 'Create the first one: its name, the image its recipes run in, and the recipes.' : 'An admin creates projects.'" />
    <div v-else class="table-wrap">
      <table class="table">
        <thead><tr><th>Name</th><th>Image</th><th>Origin</th><th>Recipes</th></tr></thead>
        <tbody>
          <tr v-for="project in projects.items.value" :key="project.id" :data-project="project.name">
            <td><RouterLink :to="{ name: 'project', params: { name: project.name } }">{{ project.name }}</RouterLink></td>
            <td class="mono">{{ project.image }}</td>
            <td class="mono">{{ project.originUrl ?? '-' }}</td>
            <td>{{ (project.recipes ?? []).map((recipe) => recipe.name).join(', ') || '-' }}</td>
          </tr>
        </tbody>
      </table>
      <Pagination class="pager" :page="projects.page.value" :page-size="projects.limit.value ?? 50" :total="projects.total.value ?? 0" :page-sizes="[25, 50, 100]"
        @update:page="(page) => (projects.page.value = page)" @update:page-size="(size) => (projects.limit.value = size)" />
    </div>
    <ProjectForm v-model="creating" @saved="(project) => router.push({ name: 'project', params: { name: project.name } })" />
  </Page>
</template>

<style scoped>
.table-wrap { overflow-x: auto; border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-card); background: var(--ui-surface); }
.table { width: 100%; border-collapse: collapse; font-size: var(--ui-text-sm); }
.table th { padding: var(--ui-space-3) var(--ui-space-4); color: var(--ui-muted); font-weight: var(--ui-weight-medium); text-align: left; }
.table td { padding: var(--ui-space-3) var(--ui-space-4); border-top: var(--ui-border-width) solid var(--ui-border); overflow-wrap: anywhere; }
.table .mono { font-size: var(--ui-text-xs); }
.pager { padding: var(--ui-space-2) var(--ui-space-4); border-top: var(--ui-border-width) solid var(--ui-border); }
.more { padding: var(--ui-space-3) var(--ui-space-4); color: var(--ui-muted); font-size: var(--ui-text-xs); }
</style>
