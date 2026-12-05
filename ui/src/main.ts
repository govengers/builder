import { createApp } from 'vue'
import { createI18n } from 'vue-i18n'
import './ui/tokens.css'
import './ui/base.css'
import './ui/presets/neutral.css'
import './charts/palette.css'
import './log/log.css'
import './app.css'
import { livePlugin } from './api/vue'
import App from './App.vue'
import { createAppRouter } from './router'
import { pair, resume } from './session'
import { messages } from './ui/messages'

const i18n = createI18n({ legacy: false, locale: 'en', fallbackLocale: 'en', messages })

/** Before the app mounts: a server that waits for its database says so instead of a blank page. */
function showPaused(): void {
  const root = document.getElementById('app')
  if (root !== null) root.textContent = 'The server waits for its database. This page continues once it answers.'
}

// Who the cookie names decides the first route: resume before the router runs its first guard.
resume(showPaused)
  .catch((error: unknown) => console.error('session: GET /auth/me failed', error))
  .then(async () => {
    const router = createAppRouter()
    const app = createApp(App).use(router).use(i18n).use(livePlugin(pair))
    await router.isReady().catch((error: unknown) => console.error('router: first navigation failed', error))
    app.mount('#app')
  })
