<script setup lang="ts">
// Create an API key in a dialog (an admin's): a name and a role. The server answers the secret
// once (D91): the dialog shows it with a copy button until the admin closes it, and the page drops
// it as the dialog closes. A create without an answer is sent again with
// the same request, which runs once (D16); one whose answer is gone offers to revoke the key it
// made and create another (keys.ts).
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import { calls } from '@/api/api'
import { prepareCall } from '@/api/runtime'
import type { CreateKeyRequest, IssuedKeyItem, KeyItem, Role } from '@/api/types'
import { useLivePair } from '@/api/vue'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Dialog from '@/ui/Dialog/Dialog.vue'
import Field from '@/ui/Field/Field.vue'
import Icon from '@/ui/Icon/Icon.vue'
import Input from '@/ui/Input/Input.vue'
import Select from '@/ui/Select/Select.vue'
import { toast } from '@/ui/Toast/toast'
import { createdKey, createFailure, revokeFailure, roles, type CreateFailure } from './keys'

const props = defineProps<{ keys: readonly KeyItem[] }>()
const open = defineModel<boolean>({ default: false })
const pair = useLivePair()

const name = ref('')
const role = ref<Role>('member')
const saving = ref(false)
const failure = ref<CreateFailure>()
const issued = ref<IssuedKeyItem>()
const copied = ref(false)
// the request of this create, prepared once: sent again it runs once (D16)
let prepared: { body: CreateKeyRequest; idempotencyKey: string } | undefined
// the keys the list held when the create was sent, to tell the key it made (keys.ts createdKey)
let known = new Set<string>()

// On close the secret is blanked at once while the issued view stays for the dialog's fade (were
// it cleared, the fading dialog would show the form); the rest goes when the dialog opens again.
watch(open, (now) => {
  if (!now) {
    if (issued.value !== undefined) issued.value = { ...issued.value, key: '' }
    return
  }
  name.value = ''
  role.value = 'member'
  reset()
}, { immediate: true })
onBeforeUnmount(() => (issued.value = undefined))

function reset(): void {
  failure.value = undefined
  issued.value = undefined
  copied.value = false
  prepared = undefined
}

const lost = computed(() => (failure.value?.kind === 'secretLost' && prepared !== undefined ? createdKey(props.keys, prepared.body.name, prepared.body.role, known) : undefined))
const fieldError = (key: string): string | undefined => (failure.value?.kind === 'refused' ? failure.value.fields[key] : undefined)
const roleHint = computed(() => roles.find((each) => each.value === role.value)?.hint)

async function create(): Promise<void> {
  const body: CreateKeyRequest = { name: name.value.trim(), role: role.value }
  if (prepared === undefined || prepared.body.name !== body.name || prepared.body.role !== body.role) {
    prepared = prepareCall(calls.createKey, body)
    known = new Set(props.keys.map((key) => key.id))
  }
  saving.value = true
  failure.value = undefined
  try {
    issued.value = await pair.value.connection.call(calls.createKey, {}, prepared.body, { idempotencyKey: prepared.idempotencyKey })
    prepared = undefined
  } catch (error) {
    failure.value = createFailure(error)
    if (failure.value.kind === 'refused') prepared = undefined // a changed field is a new request
  } finally {
    saving.value = false
  }
}

async function revokeLostAndCreateAnother(): Promise<void> {
  const target = lost.value
  if (target === undefined) return
  saving.value = true
  try {
    await pair.value.connection.call(calls.revokeKey, { id: target.id }, undefined)
    reset() // the name and role stay: Create makes the new key
  } catch (error) {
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
  <Dialog v-model="open" :title="issued ? `Key ${issued.name}` : 'New API key'" :persistent="issued !== undefined" size="md">
    <div v-if="issued" class="issued" data-state="issued">
      <Banner variant="warning">Copy the key now: it is shown this once and not kept anywhere, not even here.</Banner>
      <Field :label="`The ${issued.role} key ${issued.name}`">
        <Input :model-value="issued.key" name="issuedKey" readonly autocomplete="off" />
      </Field>
      <Button size="sm" data-action="copyKey" @click="copy"><template #icon><Icon name="copy" /></template>{{ copied ? 'Copied' : 'Copy' }}</Button>
    </div>
    <form v-else id="key-form" class="form" novalidate @submit.prevent="create">
      <Banner v-if="failure" :variant="failure.kind === 'unanswered' ? 'warning' : 'danger'">
        {{ failure.message }}
        <template v-if="failure.kind === 'secretLost'" #action>
          <Button v-if="lost" size="sm" data-action="revokeLost" :loading="saving" @click="revokeLostAndCreateAnother">Revoke it and create another</Button>
          <span v-else class="hint">Find the new {{ prepared?.body.role }} key {{ prepared?.body.name }} in the list and revoke it.</span>
        </template>
      </Banner>
      <Field label="Name" hint="Who or what uses it: a person, a CI, an agent's host." :error="fieldError('name')" required>
        <Input v-model="name" name="name" autocomplete="off" />
      </Field>
      <Field label="Role" :hint="roleHint" :error="fieldError('role')" required>
        <Select v-model="role" :options="roles" name="role" />
      </Field>
    </form>
    <template #actions>
      <Button v-if="issued" variant="primary" data-action="closeIssued" @click="open = false">I copied it</Button>
      <template v-else>
        <Button @click="open = false">Cancel</Button>
        <Button type="submit" form="key-form" variant="primary" :loading="saving" :disabled="failure?.kind === 'secretLost'" data-action="createKey">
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
.hint { color: var(--ui-muted); font-size: var(--ui-text-sm); }
</style>
