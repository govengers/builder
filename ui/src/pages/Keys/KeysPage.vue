<script setup lang="ts">
// The API keys (an admin's page): the live list, newest first, revoked ones included (the server
// answers at most 1000); create one with its role and see its secret once (KeyForm), revoke one
// behind a confirmation; bind an agent key to projects (KeyProjects, B175). One revocation at a time: a batch with revokeKey may only revoke, and a
// key rotation is two requests, create, then revoke (docs/ui.md). Revoking the key this browser
// signed in with ends this session too (4401), and the page goes to sign-in. A person who signs
// in at the identity provider has a row too (B159): revoking it keeps them out for good.
import { computed, ref, watch } from 'vue'
import { calls, live } from '@/api/api'
import { ApiError } from '@/api/runtime'
import type { KeyItem } from '@/api/types'
import { useLiveList, useLivePair } from '@/api/vue'
import { formatDateTime } from '@/datetime'
import { describeError } from '@/errors'
import { identity, isAdmin } from '@/session'
import Badge from '@/ui/Badge/Badge.vue'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Dialog from '@/ui/Dialog/Dialog.vue'
import EmptyState from '@/ui/EmptyState/EmptyState.vue'
import Icon from '@/ui/Icon/Icon.vue'
import Page from '@/ui/Page/Page.vue'
import PageHeader from '@/ui/PageHeader/PageHeader.vue'
import Skeleton from '@/ui/Skeleton/Skeleton.vue'
import { toast } from '@/ui/Toast/toast'
import KeyForm from './KeyForm.vue'
import KeyProjects from './KeyProjects.vue'
import { revokeDescription, revokeFailure } from './keys'

const pair = useLivePair()
const keys = useLiveList(live.keys, {})
const creating = ref(false)
const revoking = ref<KeyItem>()
// the key the confirmation names, kept while the closing dialog fades
const confirming = ref<KeyItem>()
watch(revoking, (key) => { if (key !== undefined) confirming.value = key })
const busy = ref(false)
const binding = ref<KeyItem>()
const forbidden = computed(() => keys.error.value instanceof ApiError && keys.error.value.code === 'forbidden')
const own = (key: KeyItem): boolean => key.id === identity.value?.userId

async function revoke(): Promise<void> {
  const target = revoking.value
  if (target === undefined) return
  busy.value = true
  try {
    await pair.value.connection.call(calls.revokeKey, { id: target.id }, undefined)
    toast({ message: `The ${target.role} key ${target.name} is revoked.`, variant: 'success' })
    revoking.value = undefined
  } catch (error) {
    toast({ message: revokeFailure(error), variant: 'danger' })
  } finally {
    busy.value = false
  }
}
</script>

<template>
  <Page data-page="keys">
    <PageHeader title="API keys" subtitle="Who may call builder: scripts and the CLI by key, people by single sign-on or a session signed in with a key, agents by theirs.">
      <template v-if="isAdmin()" #actions>
        <Button variant="primary" data-action="createKey" :disabled="keys.loading.value || keys.error.value !== undefined" @click="creating = true"><template #icon><Icon name="plus" /></template>New key</Button>
      </template>
    </PageHeader>
    <Banner v-if="forbidden" variant="info">Only an admin key may see the keys.</Banner>
    <Banner v-else-if="keys.error.value" variant="danger">
      The keys could not be read ({{ describeError(keys.error.value) }}).
      <template #action><Button size="sm" @click="keys.retry()">Retry</Button></template>
    </Banner>
    <Skeleton v-else-if="keys.loading.value" :lines="4" />
    <EmptyState v-else-if="keys.items.value.length === 0" icon="key" title="No key" />
    <div v-else class="table-wrap">
      <table class="table">
        <thead><tr><th>Name</th><th>Role</th><th>Created</th><th>Revoked</th><th><span class="ui-visually-hidden">Actions</span></th></tr></thead>
        <tbody>
          <tr v-for="key in keys.items.value" :key="key.id" :data-key="key.name" :data-revoked="key.revokedAt !== null || undefined">
            <td>{{ key.name }} <Badge v-if="own(key)" size="sm">this session</Badge></td>
            <td>
              <Badge size="sm" :data-role="key.role">{{ key.role }}</Badge>
              <Badge v-if="key.singleSignOn" size="sm" data-single-sign-on title="A person who signs in at the identity provider, without an API key">single sign-on</Badge>
              <Badge v-if="key.cacheWriter" size="sm" data-cache-writer title="Its green runs write the overlay caches (B94)">cache writer</Badge>
              <Badge v-if="key.projects?.length" size="sm" data-projects title="Its agent takes these projects only (B175)">only {{ key.projects.join(', ') }}</Badge>
            </td>
            <td class="num">{{ formatDateTime(key.createdAt) }}</td>
            <td class="num">{{ key.revokedAt === null ? '-' : formatDateTime(key.revokedAt) }}</td>
            <td class="actions">
              <Button v-if="key.role === 'agent' && key.revokedAt === null && isAdmin()" variant="ghost" size="sm" data-action="bindKey" :label="`Projects of ${key.name}`" @click="binding = key">Projects</Button>
              <Button v-if="key.revokedAt === null && isAdmin()" variant="ghost" size="sm" data-action="revokeKey" :label="`Revoke ${key.name}`" @click="revoking = key">
                <template #icon><Icon name="trash" /></template>Revoke
              </Button>
            </td>
          </tr>
        </tbody>
      </table>
    </div>
    <KeyForm v-model="creating" />
    <KeyProjects v-model="binding" />
    <Dialog :model-value="revoking !== undefined" :title="`Revoke the ${confirming?.role} key ${confirming?.name}?`" variant="danger"
      :description="confirming && revokeDescription(confirming.singleSignOn, own(confirming))"
      @update:model-value="(open) => { if (!open) revoking = undefined }">
      <template #actions>
        <Button @click="revoking = undefined">Keep it</Button>
        <Button variant="danger" :loading="busy" data-action="confirmRevokeKey" @click="revoke">Revoke</Button>
      </template>
    </Dialog>
  </Page>
</template>

<style scoped>
/* positioned: the hidden header of the actions column is absolute and would else widen the page, not this box */
.table-wrap { position: relative; overflow-x: auto; border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-card); background: var(--ui-surface); }
.table { width: 100%; border-collapse: collapse; font-size: var(--ui-text-sm); }
.table th { padding: var(--ui-space-3) var(--ui-space-4); color: var(--ui-muted); font-weight: var(--ui-weight-medium); text-align: left; }
.table td { padding: var(--ui-space-3) var(--ui-space-4); border-top: var(--ui-border-width) solid var(--ui-border); overflow-wrap: anywhere; }
.table tr[data-revoked] td { color: var(--ui-muted); }
.actions { text-align: right; }
</style>
