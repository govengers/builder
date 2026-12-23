<script setup lang="ts">
// The shell: the sign-in page bare, every other page under the top bar (AppHeader) with the
// connection banner, the charts' tooltip and the toasts once.
import { RouterView, useRoute } from 'vue-router'
import ChartTip from './charts/ChartTip.vue'
import AppHeader from './shell/AppHeader.vue'
import Toast from './ui/Toast/Toast.vue'
import ConnectionBanner from './ui/blocks/ConnectionBanner/ConnectionBanner.vue'

const route = useRoute()
</script>

<template>
  <RouterView v-if="route.meta.public" />
  <!-- the main part fills what the top bar leaves, however high the bar is -->
  <div v-else class="app-shell">
    <AppHeader />
    <ConnectionBanner />
    <main id="main" class="app-main"><RouterView /></main>
  </div>
  <ChartTip />
  <Toast />
</template>

<style scoped>
.app-shell { display: flex; flex-direction: column; min-height: 100dvh; }
.app-main { flex: 1; }
</style>
