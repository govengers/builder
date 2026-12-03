// Vite for builder's UI (govengers/ui templates/project/vite.config.ts). `@` is src. The dev server
// proxies the Go server, so the browser sees one origin: the session cookie and the livewire
// socket's Origin check work as in production. changeOrigin stays off: the server then sees
// Host = the Vite origin, which the socket's same-origin check compares Origin with. `vite build`
// writes into the Go embed directory (internal/web, DEP-001).
import { fileURLToPath, URL } from 'node:url'
import vue from '@vitejs/plugin-vue'
import { defineConfig } from 'vite'

const backend = process.env['BACKEND_URL'] ?? 'http://localhost:8080'

export default defineConfig({
  plugins: [vue()],
  resolve: { alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) } },
  build: { outDir: '../internal/web/html/dist', emptyOutDir: true },
  server: {
    proxy: {
      // Regex keys: a plain '/api' is a prefix match and would also catch a UI route.
      '^/api/': { target: backend, ws: true },
      '^/auth/': { target: backend },
    },
  },
})
