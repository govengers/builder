<script setup lang="ts">
// Create an API key in a dialog (an admin's): a name, a role and, for an agent, the projects it is
// bound to (B175), none for every project. The request carries the key's id,
// chosen here (a UUIDv7, D18), and its Idempotency-Key, both prepared once: sent again it makes
// one key (D16). The server answers the secret once (D91): the dialog shows it with a copy button
// until the admin closes it, and the page drops it as the dialog closes. While a create is on its
// way the dialog cannot be closed; an answer that still comes after the page was left (or the
// dialog was opened anew) is not shown, a toast names the key to revoke. A create whose answer is
// gone (409 not_replayable) offers to revoke exactly the key of that id, behind a confirmation.
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import { calls } from '@/api/api'
import { prepareCall, type PreparedCall } from '@/api/runtime'
import type { CreateKeyRequest, IssuedKeyItem } from '@/api/types'
import { useLivePair } from '@/api/vue'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Dialog from '@/ui/Dialog/Dialog.vue'
import Field from '@/ui/Field/Field.vue'
import Icon from '@/ui/Icon/Icon.vue'
import Input from '@/ui/Input/Input.vue'
import Select from '@/ui/Select/Select.vue'
import { toast } from '@/ui/Toast/toast'
import { createFailure, parseProjects, projectsHint, revokeFailure, roles, type CreateFailure } from './keys'

const open = defineModel<boolean>({ default: false })
const pair = useLivePair()

const name = ref('')
const role = ref<CreateKeyRequest['role']>('member')
const projects = ref('')
const saving = ref(false)
const failure = ref<CreateFailure>()
const issued = ref<IssuedKeyItem>()
const copied = ref(false)
const confirmingRevoke = ref(false)
// the request of this create, prepared once: its id names the key, its key makes it once
const prepared = ref<PreparedCall<CreateKeyRequest>>()
// counts the dialog's openings and the page's end: an answer for an earlier one is not shown
let opening = 0

// On close the secret is blanked at once while the issued view stays for the dialog's fade (were
// it cleared, the fading dialog would show the form); the rest goes when the dialog opens again.
watch(open, (now) => {
  if (!now) {
    if (issued.value !== undefined) issued.value = { ...issued.value, key: '' }
    // closed after a create without an answer: the key of the prepared id may exist, unseen
    const unanswered = failure.value?.kind === 'unanswered' ? prepared.value?.body : undefined
    if (unanswered?.id !== undefined) {
      toast({ message: `The ${unanswered.role} key ${unanswered.name} may have been created without its answer: if the list shows it (id ${unanswered.id}), revoke it.`, variant: 'danger' })
    }
    return
  }
  opening++
  name.value = ''
  role.value = 'member'
  projects.value = ''
  reset()
}, { immediate: true })
onBeforeUnmount(() => {
  opening++
  issued.value = undefined
})

function reset(): void {
  failure.value = undefined
  issued.value = undefined
  copied.value = false
  confirmingRevoke.value = false
  prepared.value = undefined
}

const fieldError = (key: string): string | undefined => (failure.value?.kind === 'refused' ? failure.value.fields[key] : undefined)
const roleHint = computed(() => roles.find((each) => each.value === role.value)?.hint)
const lost = computed(() => (failure.value?.kind === 'secretLost' ? prepared.value?.body : undefined))
// a create without an answer may have made its key: the fields stay as they were sent, so Try again
// sends the same request (its id and Idempotency-Key), until an answer comes
const locked = computed(() => saving.value || failure.value?.kind === 'unanswered')

async function create(): Promise<void> {
  const body: CreateKeyRequest = { name: name.value.trim(), role: role.value }
  const bound = role.value === 'agent' ? parseProjects(projects.value) : []
  if (bound.length > 0) body.projects = bound
  let request = prepared.value
  if (request === undefined || request.body.name !== body.name || request.body.role !== body.role || String(request.body.projects) !== String(body.projects)) {
    request = prepared.value = prepareCall(calls.createKey, body)
  }
  const mine = opening
  saving.value = true
  failure.value = undefined
  try {
    const answer = await pair.value.connection.call(calls.createKey, {}, request.body, { idempotencyKey: request.idempotencyKey })
    if (mine !== opening) {
      // the page was left or the dialog opened anew: the secret is shown nowhere, the key is made
      toast({ message: `The ${answer.role} key ${answer.name} was created after its dialog was left; its secret is gone: revoke it on the Keys page.`, variant: 'danger' })
      return
    }
    issued.value = answer
    prepared.value = undefined
  } catch (error) {
    if (mine !== opening) return
    failure.value = createFailure(error)
    if (failure.value.kind === 'refused') prepared.value = undefined // a changed field is a new request
  } finally {
    if (mine === opening) saving.value = false
  }
}

async function revokeLost(): Promise<void> {
  const target = lost.value
  if (target?.id === undefined) return
  saving.value = true
  try {
    await pair.value.connection.call(calls.revokeKey, { id: target.id }, undefined)
    toast({ message: `The ${target.role} key ${target.name} whose secret was lost is revoked.`, variant: 'success' })
    reset() // the name and role stay: Create makes a new key with a new id
  } catch (error) {
    confirmingRevoke.value = false
    failure.value = { kind: 'refused', message: revokeFailure(error), fields: {} }
  } finally {
    saving.value = false
  }
}

async function copy(): Promise<void> {
  if (issued.value === undefined) return
  try {
    await navigator.clipboard.writeText(issued.value.key)
    copied.value = true
  } catch {
    // a browser that refuses the clipboard (no permission, not a secure context): copy by hand
    toast({ message: 'The browser refused the clipboard: select the key and copy it.', variant: 'danger' })
  }
}
</script>

<template>
  <Dialog v-model="open" :title="issued ? `Key ${issued.name}` : 'New API key'" :persistent="issued !== undefined || saving" size="md">
    <div v-if="issued" class="issued" data-state="issued">
      <Banner variant="warning">Copy the key now: it is shown this once and not kept anywhere, not even here.</Banner>
      <Field :label="`The ${issued.role} key ${issued.name}`">
        <Input :model-value="issued.key" name="issuedKey" readonly autocomplete="off" />
      </Field>
      <Button size="sm" data-action="copyKey" @click="copy"><template #icon><Icon name="copy" /></template>{{ copied ? 'Copied' : 'Copy' }}</Button>
    </div>
    <form v-else id="key-form" class="form" novalidate @submit.prevent="create">
      <Banner v-if="failure" :variant="failure.kind === 'unanswered' ? 'warning' : 'danger'" data-failure>
        {{ failure.message }}
        <template v-if="lost" #action>
          <Button v-if="!confirmingRevoke" size="sm" data-action="revokeLost" @click="confirmingRevoke = true">Revoke it</Button>
        </template>
      </Banner>
      <div v-if="lost && confirmingRevoke" class="confirm" role="group" aria-label="Revoke the key whose secret was lost">
        <p>Revoke the {{ lost.role }} key <b>{{ lost.name }}</b> with the id <code>{{ lost.id }}</code>, the one this create made? It never works again.</p>
        <div class="confirm__actions">
          <Button size="sm" @click="confirmingRevoke = false">Keep it</Button>
          <Button size="sm" variant="danger" :loading="saving" data-action="confirmRevokeLost" @click="revokeLost">Revoke</Button>
        </div>
      </div>
      <Field label="Name" hint="Who or what uses it: a person, a CI, an agent's host." :error="fieldError('name')" required>
        <Input v-model="name" name="name" autocomplete="off" :disabled="locked" />
      </Field>
      <Field label="Role" :hint="roleHint" :error="fieldError('role')" required>
        <Select v-model="role" :options="roles" name="role" :disabled="locked" />
      </Field>
      <Field v-if="role === 'agent'" label="Projects" :hint="`${projectsHint} Empty: every project.`" :error="fieldError('projects')">
        <Input v-model="projects" name="projects" autocomplete="off" :disabled="locked" />
      </Field>
    </form>
    <template #actions>
      <Button v-if="issued" variant="primary" data-action="closeIssued" @click="open = false">I copied it</Button>
      <template v-else>
        <Button :disabled="saving" @click="open = false">Cancel</Button>
        <Button type="submit" form="key-form" variant="primary" :loading="saving" :disabled="lost !== undefined" data-action="createKey">
          {{ failure?.kind === 'unanswered' ? 'Try again' : 'Create key' }}
        </Button>
      </template>
    </template>
  </Dialog>
</template>

<style scoped>
.form, .issued { display: grid; gap: var(--ui-space-4); }
.issued :deep(input) { font-family: var(--ui-font-mono); }
.issued > button { justify-self: start; }
.confirm { display: grid; gap: var(--ui-space-3); padding: var(--ui-space-3); border: var(--ui-border-width) solid var(--ui-danger); border-radius: var(--ui-radius-control); font-size: var(--ui-text-sm); }
.confirm code { font-size: var(--ui-text-xs); overflow-wrap: anywhere; }
.confirm__actions { display: flex; gap: var(--ui-space-2); justify-content: flex-end; }
</style>
