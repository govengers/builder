// The browser journeys (docs/ui.md, TST-020). e2e/global-setup.ts starts the server binary with
// the embedded production build on a scratch database; `just ui-e2e` sets workers, full
// parallelism and the global timeout and selects the journeys a change needs (@smoke always).
// Chromium only.
import { defineConfig, devices } from '@playwright/test'

export default defineConfig({
  testDir: 'e2e',
  globalSetup: './e2e/global-setup.ts',
  forbidOnly: !!process.env['CI'],
  retries: 0, // a flaky journey is a bug to fix, not to retry
  timeout: 20_000,
  expect: { timeout: 5_000 },
  reporter: process.env['CI'] ? [['list'], ['html', { open: 'never' }]] : 'list',
  use: {
    // set by the global setup, which the workers inherit
    baseURL: process.env['E2E_BASE_URL'],
    trace: 'retain-on-failure',
    ...devices['Desktop Chrome'],
  },
})
