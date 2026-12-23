<script setup lang="ts">
// Says of a queued run that some agent still brings its image (design B145), read live from the
// agents, so it is gone as soon as none does.
import { computed } from 'vue'
import { live } from '@/api/api'
import { useLiveList } from '@/api/vue'

const props = defineProps<{ image: string }>()
const agents = useLiveList(live.agents, {})
const coming = computed(() => agents.items.value.some((agent) => agent.pulling?.includes(props.image)))
</script>

<template>
  <p v-if="coming" class="image-pull">waiting for the image to be pulled</p>
</template>

<style scoped>
.image-pull { flex-basis: 100%; color: var(--ui-ink-2); }
</style>
