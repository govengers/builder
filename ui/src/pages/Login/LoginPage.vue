<script setup lang="ts">
// Sign in (docs/ui.md). With single sign-on the page goes there at once, unless the person just
// signed out or a sign-in failed (login.ts); the key form stays behind "Use an API key". A key
// goes once in the body of POST /auth/login, the field is cleared whatever the answer, and the
// session lives on in an HttpOnly cookie. The form posts, so even without script the key never
// lands in a URL.
import { computed, nextTick, onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { identity, resume, safeRedirect, SignInError, signIn, singleSignOnAddress } from '@/session'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Card from '@/ui/Card/Card.vue'
import Field from '@/ui/Field/Field.vue'
import Input from '@/ui/Input/Input.vue'
import { arrive, type Arrival, bestEffort, failureSentence, keepReturnTarget, mayBeSignedIn, returnTarget, signInAddress, startSignIn } from './login'

const tab = bestEffort(() => sessionStorage)
const browser = bestEffort(() => localStorage)
const route = useRoute()
const router = useRouter()
const key = ref<string | number | null>('')
const busy = ref(false)
const error = ref<string>()
const form = ref<HTMLFormElement | null>(null)

// undefined while the server has not said
const singleSignOn = ref<string | null>()
const arrival = ref<Arrival>()
const withKey = ref(false)
const failed = computed(() => (typeof route.query['code'] === 'string' ? failureSentence(route.query['code']) : undefined))
const keyFormShown = computed(() => singleSignOn.value === null || withKey.value)

function toSingleSignOn(): void {
  if (!singleSignOn.value) return
  startSignIn(tab, browser)
  const target = safeRedirect(returnTarget(route.query, tab))
  keepReturnTarget(tab, target)
  location.assign(signInAddress(singleSignOn.value, target))
}

async function useKey(): Promise<void> {
  withKey.value = true
  await nextTick(focusKey)
}

/** The key field has the focus on arrival and again after a refusal. */
function focusKey(): void {
  form.value?.querySelector<HTMLInputElement>('input[name="key"]')?.focus()
}
onMounted(async () => {
  if (mayBeSignedIn(route.query)) {
    // another tab may have signed the browser in meanwhile: go on then, never forward again
    await resume().catch(() => undefined)
    if (identity.value !== null) {
      await router.replace(safeRedirect(returnTarget(route.query, tab)))
      return
    }
  }
  singleSignOn.value = await singleSignOnAddress()
  if (singleSignOn.value === null) {
    await nextTick(focusKey)
    return
  }
  arrival.value = arrive(route.query, Date.now(), tab, browser)
  if (arrival.value === 'forward') toSingleSignOn()
})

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
    await router.replace(safeRedirect(returnTarget(route.query, tab)))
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
      <div v-if="singleSignOn" class="login__form">
        <Banner v-if="failed" variant="danger">{{ failed }}</Banner>
        <Banner v-else-if="arrival === 'looping'" variant="danger">The sign-in did not stay. Check that this browser keeps cookies, then try again.</Banner>
        <p v-else-if="route.query['signedOut'] !== undefined" class="login__intro">You are signed out of builder. Your single sign-on session stays open.</p>
        <Button variant="primary" block data-action="singleSignOn" @click="toSingleSignOn">Sign in</Button>
        <Button v-if="!withKey" variant="ghost" size="sm" data-action="useKey" @click="useKey">Use an API key</Button>
      </div>
      <form v-if="keyFormShown" ref="form" method="post" action="/auth/login" class="login__form" novalidate @submit.prevent="submit">
        <p class="login__intro">Sign in with an API key. The browser keeps only a session; the key is not stored.</p>
        <Banner v-if="error" variant="danger">{{ error }}</Banner>
        <Field label="API key">
          <Input v-model="key" type="password" name="key" autocomplete="off" />
        </Field>
        <Button type="submit" :variant="singleSignOn ? 'secondary' : 'primary'" block :loading="busy" data-action="login">{{ singleSignOn ? 'Sign in with this key' : 'Sign in' }}</Button>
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
.login__form + .login__form { margin-top: var(--ui-space-4); }
.login__intro { color: var(--ui-muted); font-size: var(--ui-text-sm); }
</style>
