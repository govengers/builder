<script setup lang="ts">
// Sign in with an API key (docs/ui.md): the key goes once in the body of POST /auth/login, the
// field is cleared whatever the answer, and the session lives on in an HttpOnly cookie. The form
// posts, so even without script the key never lands in a URL.
import { nextTick, onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { safeRedirect, SignInError, signIn } from '@/session'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Card from '@/ui/Card/Card.vue'
import Field from '@/ui/Field/Field.vue'
import Input from '@/ui/Input/Input.vue'

const route = useRoute()
const router = useRouter()
const key = ref<string | number | null>('')
const busy = ref(false)
const error = ref<string>()
const form = ref<HTMLFormElement | null>(null)

/** The key field has the focus on arrival and again after a refusal. */
function focusKey(): void {
  form.value?.querySelector<HTMLInputElement>('input[name="key"]')?.focus()
}
onMounted(focusKey)

const sentences: Record<string, string> = {
  unauthenticated: 'This key is unknown or revoked.',
  invalid_request: 'Enter an API key.',
  network: 'The server cannot be reached. Try again.',
  paused: 'The server waits for its database. Try again in a few seconds.',
}

async function submit(): Promise<void> {
  const presented = String(key.value ?? '').trim()
  key.value = ''
  if (presented === '') {
    error.value = sentences['invalid_request']
    await nextTick(focusKey)
    return
  }
  busy.value = true
  error.value = undefined
  try {
    await signIn(presented)
    await router.replace(safeRedirect(route.query['redirect']))
  } catch (failure) {
    error.value = failure instanceof SignInError ? (sentences[failure.code] ?? 'The sign-in failed. Try again.') : 'The sign-in failed. Try again.'
  } finally {
    busy.value = false
  }
  if (error.value !== undefined) await nextTick(focusKey)
}
</script>

<template>
  <div class="login" data-page="login">
    <div class="login__brand"><i aria-hidden="true"><b /><b /><b /><b /></i>builder</div>
    <Card as="section" title="Sign in">
      <form ref="form" method="post" action="/auth/login" class="login__form" novalidate @submit.prevent="submit">
        <p class="login__intro">Sign in with an API key. The browser keeps only a session; the key is not stored.</p>
        <Banner v-if="error" variant="danger">{{ error }}</Banner>
        <Field label="API key">
          <Input v-model="key" type="password" name="key" autocomplete="off" />
        </Field>
        <Button type="submit" variant="primary" block :loading="busy" data-action="login">Sign in</Button>
      </form>
    </Card>
  </div>
</template>

<style scoped>
.login { display: flex; flex-direction: column; align-items: center; justify-content: center; gap: var(--ui-space-6); min-height: 100dvh; padding: var(--ui-space-4); }
.login :deep(.ui-card) { width: min(26rem, 100%); }
.login__brand { display: flex; align-items: center; gap: 9px; font-size: var(--ui-text-xl); font-weight: var(--ui-weight-semibold); }
.login__brand i { display: grid; grid-template-columns: 1fr 1fr; gap: 2px; width: 22px; height: 22px; padding: 5px; border-radius: 6px; background: var(--ui-accent); }
.login__brand b { border-radius: 1px; background: var(--ui-gray-0); }
.login__brand b:nth-child(4) { opacity: 0.45; }
.login__form { display: grid; gap: var(--ui-space-4); }
.login__intro { color: var(--ui-muted); font-size: var(--ui-text-sm); }
</style>
