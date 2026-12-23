<script setup lang="ts">
// The units of a units run (design B122 to B128), live: the attempts and their counts, read for
// this run and pushed again when one of its units changes.
import { computed, nextTick, ref, useTemplateRef } from 'vue'
import { live } from '@/api/api'
import type { FirstFailure } from '@/api/types'
import { useLive } from '@/api/vue'
import { describeError } from '@/errors'
import UnitsList from '@/pages/Run/UnitsList.vue'
import LogView from '@/log/LogView.vue'
import { unitLogState } from '@/runs/units'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Skeleton from '@/ui/Skeleton/Skeleton.vue'

const props = defineProps<{ id: string; now: number; open: boolean; firstFailure?: FirstFailure | undefined }>()
const units = useLive(live.runUnits, () => ({ id: props.id }))
const counts = useLive(live.runUnitCounts, () => ({ id: props.id }))
const error = computed(() => units.error.value ?? counts.error.value)

/** The attempt whose log is open. */
const opened = ref<{ name: string; attempt: number }>()
const openedState = computed(() => {
  const unit = units.data.value?.items.find((item) => item.unit === opened.value?.name && item.attempt === opened.value.attempt)
  // an attempt past what the read lists (the first failure's, after many more) is over
  return unit === undefined ? 'finished' : unitLogState(unit)
})

const openedBlock = useTemplateRef<HTMLElement>('openedBlock')

/** Opens an attempt's log and takes the reader to it: it stands below the whole list. */
async function openLog(name: string, attempt: number): Promise<void> {
  opened.value = { name, attempt }
  await nextTick()
  openedBlock.value?.focus({ preventScroll: true })
  openedBlock.value?.scrollIntoView({ block: 'start' })
}

function retry(): void {
  units.retry()
  counts.retry()
}
</script>

<template>
  <section class="card" aria-labelledby="units-title">
    <h2 id="units-title">Units</h2>
    <Banner v-if="error" variant="danger">
      The units could not be read ({{ describeError(error) }}).
      <template #action><Button size="sm" @click="retry()">Retry</Button></template>
    </Banner>
    <Skeleton v-else-if="!units.data.value || !counts.data.value" :lines="3" />
    <UnitsList v-else :units="units.data.value.items" :counts="counts.data.value" :now="now" :open="open" :first-failure="firstFailure" @log="openLog" />
    <div v-if="opened" ref="openedBlock" class="opened" tabindex="-1" role="group" :aria-label="`Log of ${opened.name}, attempt ${opened.attempt}`">
      <p class="opened__name">Log of {{ opened.name }}, attempt {{ opened.attempt }} <Button size="sm" variant="ghost" @click="opened = undefined">Close</Button></p>
      <LogView :key="`${opened.name}#${opened.attempt}`" :run="id" :unit="opened" :state="openedState" />
    </div>
  </section>
</template>

<style scoped>
.card { display: grid; grid-template-columns: minmax(0, 1fr); gap: var(--ui-space-3); min-width: 0; padding: var(--ui-space-4) var(--ui-space-5); border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-card); background: var(--ui-surface); }
h2 { font-size: var(--ui-text-sm); font-weight: var(--ui-weight-semibold); }
.opened { display: grid; grid-template-columns: minmax(0, 1fr); gap: var(--ui-space-2); }
.opened__name { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: var(--ui-space-2); margin: 0; font-size: var(--ui-text-sm); overflow-wrap: anywhere; }
</style>
