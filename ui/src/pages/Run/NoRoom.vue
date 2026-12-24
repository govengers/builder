<script setup lang="ts">
// Says of a waiting run that no agent has room for its project at the moment (design B172), and an
// admin which agents those are. Both are read live, so it is gone as soon as one has room again.
import { computed } from 'vue'
import { live } from '@/api/api'
import { useLive, useLiveList } from '@/api/vue'
import { withoutRoom } from '@/pages/Fleet/fleet'
import { isAdmin } from '@/session'

const props = defineProps<{ project: string }>()
const room = useLive(live.projectRoom, () => ({ name: props.project }))
// only an admin reads the agents
const agents = isAdmin() ? useLiveList(live.agents, {}) : undefined
const names = computed(() => withoutRoom(agents?.items.value ?? [], props.project))
</script>

<template>
  <p v-if="room.data.value?.noRoom" class="no-room">
    no agent has room at the moment<template v-if="names.length">: {{ names.join(', ') }}</template>
  </p>
</template>

<style scoped>
.no-room { flex-basis: 100%; color: var(--ui-ink-2); }
</style>
