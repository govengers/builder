<script setup lang="ts">
// The top bar of docs/mockups/live.html on the library's tokens: the brand, the navigation as
// tabs, and on the right the connection's state, who is signed in, the theme switch and sign-out.
// A local shell, not govengers/ui's AppShell, whose navigation is a sidebar (docs/ui.md).
import { computed, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { RouterLink, useRoute, useRouter } from 'vue-router'
import { useLiveStatus } from '@/api/vue'
import { pausedSentence } from '@/errors'
import { identity, isAdmin, SignInError, signOut } from '@/session'
import Button from '@/ui/Button/Button.vue'
import Icon from '@/ui/Icon/Icon.vue'
import { useTheme } from '@/ui/theme'
import { toast } from '@/ui/Toast/toast'

const { t } = useI18n()
const route = useRoute()
const router = useRouter()
const status = useLiveStatus()
const { theme, set } = useTheme()

const nav = computed(() => [
  { label: 'Live', to: { name: 'live' }, match: ['live', 'run'] },
  { label: 'Insights', to: { name: 'insights' }, match: ['insights'] },
  { label: 'Projects', to: { name: 'projects' }, match: ['projects', 'project'] },
  ...(isAdmin() ? [{ label: 'Keys', to: { name: 'keys' }, match: ['keys'] }, { label: 'Fleet', to: { name: 'fleet' }, match: ['fleet'] }] : []),
])
const dark = computed(() => theme.value === 'dark' || (theme.value === 'auto' && matchMedia('(prefers-color-scheme: dark)').matches))
const statusLabel = computed(() => ({ idle: 'idle', connecting: 'connecting', open: 'live', reconnecting: 'reconnecting', ended: 'offline' })[status.value])

// Sign-in only once the server confirmed the sign-out: a failed one keeps the page and the session
// as the server still holds them, says why and offers to try again.
const leaving = ref(false)
async function leave(): Promise<void> {
  leaving.value = true
  try {
    await signOut()
  } catch (failure) {
    if (identity.value !== null) {
      toast({ message: signOutFailure(failure), variant: 'danger', action: { label: 'Try again', run: () => void leave() } })
      return
    }
  } finally {
    leaving.value = false
  }
  await router.replace({ name: 'login', query: { signedOut: '1' } })
}

function signOutFailure(failure: unknown): string {
  if (failure instanceof SignInError && failure.code === 'paused') return `The sign-out failed: ${pausedSentence}.`
  if (failure instanceof SignInError && failure.code === 'network') return 'The sign-out failed: the server cannot be reached. You are still signed in.'
  return 'The sign-out failed. You are still signed in.'
}
</script>

<template>
  <header class="app-header">
    <RouterLink :to="{ name: 'live' }" class="app-header__brand" aria-label="builder, Live">
      <i aria-hidden="true"><b /><b /><b /><b /></i>builder
    </RouterLink>
    <nav class="app-header__nav" :aria-label="t('ui.mainNav')">
      <RouterLink v-for="item in nav" :key="item.label" :to="item.to" :aria-current="item.match.includes(String(route.name)) ? 'page' : undefined">{{ item.label }}</RouterLink>
    </nav>
    <div class="app-header__right">
      <span class="pill" role="status" :data-status="status"><span class="pill__dot" aria-hidden="true" />{{ statusLabel }}</span>
      <span v-if="identity" class="pill app-header__who" :title="`Signed in with the key ${identity.username ?? ''}`">
        <Icon name="key" /> {{ identity.username }} · {{ identity.roles.join(', ') }}
      </span>
      <button type="button" class="pill" data-action="theme" @click="set(dark ? 'light' : 'dark')">
        <Icon :name="dark ? 'sun' : 'moon'" />{{ dark ? 'Light' : 'Dark' }}
      </button>
      <Button variant="ghost" size="sm" data-action="logout" :loading="leaving" @click="leave">
        <template #icon><Icon name="log-out" /></template>Sign out
      </Button>
    </div>
  </header>
</template>

<style scoped>
.app-header {
  position: sticky;
  top: 0;
  z-index: var(--ui-z-sticky);
  display: flex;
  align-items: center;
  gap: var(--ui-space-6);
  height: var(--ui-topbar-h);
  padding: 0 var(--ui-space-6);
  border-bottom: var(--ui-border-width) solid var(--ui-border);
  background: var(--ui-surface);
}
.app-header__brand { display: flex; align-items: center; gap: 9px; color: var(--ui-ink); font-size: var(--ui-text-lg); font-weight: var(--ui-weight-semibold); letter-spacing: -0.01em; text-decoration: none; }
.app-header__brand i { display: grid; grid-template-columns: 1fr 1fr; gap: 2px; width: 18px; height: 18px; padding: 4px; border-radius: 5px; background: var(--ui-accent); }
.app-header__brand b { border-radius: 1px; background: var(--ui-gray-0); opacity: 0.95; }
.app-header__brand b:nth-child(4) { opacity: 0.45; }
.app-header__nav { display: flex; gap: 2px; height: 100%; }
.app-header__nav a { display: flex; align-items: center; padding: 0 var(--ui-space-3); border-bottom: 2px solid transparent; color: var(--ui-muted); font-weight: var(--ui-weight-medium); text-decoration: none; }
.app-header__nav a[aria-current="page"] { border-bottom-color: var(--ui-accent); color: var(--ui-ink); }
@media (hover: hover) {
  .app-header__nav a:hover { color: var(--ui-ink); }
}
.app-header__right { display: flex; align-items: center; gap: var(--ui-space-3); margin-inline-start: auto; color: var(--ui-muted); font-size: var(--ui-text-sm); }
.pill {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  padding: 4px 11px;
  border: var(--ui-border-width) solid var(--ui-border);
  border-radius: var(--ui-radius-pill);
  background: var(--ui-surface);
  color: var(--ui-ink-2);
  font-size: var(--ui-text-sm);
  white-space: nowrap;
}
.pill :deep(svg) { width: 14px; height: 14px; }
button.pill { cursor: pointer; }
.pill__dot { width: 8px; height: 8px; border-radius: 50%; background: var(--chart-neutral); }
.pill[data-status="open"] .pill__dot { background: var(--chart-good); }
.pill[data-status="reconnecting"] .pill__dot, .pill[data-status="connecting"] .pill__dot { background: var(--chart-warning); }
.pill[data-status="ended"] .pill__dot { background: var(--chart-critical); }
/* on a phone the tabs take a row of their own, under the brand and the controls */
@media (max-width: 48rem) {
  .app-header { flex-wrap: wrap; align-content: center; height: auto; gap: 0 var(--ui-space-3); padding: 0 var(--ui-space-3); }
  .app-header__brand, .app-header__right { min-height: var(--ui-topbar-h); }
  .app-header__right { flex-wrap: wrap; justify-content: flex-end; }
  .app-header__nav { order: 1; flex-basis: 100%; height: 2.5rem; overflow-x: auto; }
  .app-header__who { display: none; }
}
</style>
