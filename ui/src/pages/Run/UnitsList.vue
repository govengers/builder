<script setup lang="ts">
// The units of a run (design B122 to B128): the first failure, the counts and each attempt with
// its status, time, agent and failed tests. A compile red's compiler output stands here.
import type { FirstFailure, RunUnitCountsItem, RunUnitItem } from '@/api/types'
import { firstFailureLine, unitCountsLine, unitFacts, unitHasLog, unitStatus, unitTotal } from '@/runs/units'
import Badge from '@/ui/Badge/Badge.vue'
import Button from '@/ui/Button/Button.vue'

defineProps<{ units: RunUnitItem[]; counts: RunUnitCountsItem; open: boolean; now: number; firstFailure?: FirstFailure | undefined }>()
defineEmits<{ log: [unit: string, attempt: number] }>()
</script>

<template>
  <div class="list">
    <div v-if="firstFailure" class="failure">
      <p class="failure__unit">First failure: {{ firstFailureLine(firstFailure) }}</p>
      <Button size="sm" data-action="firstFailureLog" @click="$emit('log', firstFailure.unit, firstFailure.attempt)">Its log</Button>
      <ul v-if="firstFailure.tests?.length" class="failure__tests">
        <li v-for="name in firstFailure.tests" :key="name">{{ name }}</li>
      </ul>
    </div>
    <p v-if="units.length === 0" class="units__none">{{ open ? 'The units are listed once the build ends.' : 'This run has no unit.' }}</p>
    <template v-else>
      <p class="units__counts num">{{ unitCountsLine(counts) }}</p>
      <ol class="units">
        <li v-for="unit in units" :key="unit.id" class="unit" :data-unit="unit.directory">
          <Badge size="sm" :variant="unitStatus(unit).variant">{{ unitStatus(unit).word }}</Badge>
          <span class="unit__name">{{ unit.unit }}</span>
          <span class="unit__facts num"><span v-for="fact in unitFacts(unit, now)" :key="fact">{{ fact }}</span></span>
          <Button v-if="unitHasLog(unit)" size="sm" variant="ghost" data-action="unitLog" @click="$emit('log', unit.unit, unit.attempt)">Log</Button>
          <p v-if="unit.summary" class="unit__line">{{ unit.summary }}</p>
          <ul v-if="unit.failedTests?.length" class="unit__line unit__failed">
            <li v-for="name in unit.failedTests" :key="name">{{ name }}</li>
          </ul>
          <details v-if="unit.log" class="unit__line">
            <summary>Compiler output</summary>
            <pre>{{ unit.log }}</pre>
          </details>
        </li>
      </ol>
      <p v-if="unitTotal(counts) > units.length" class="units__none num">{{ unitTotal(counts) - units.length }} more are not listed: what failed, runs or waits comes first.</p>
    </template>
  </div>
</template>

<style scoped>
.list { display: grid; grid-template-columns: minmax(0, 1fr); gap: var(--ui-space-3); }
.failure { min-width: 0; padding: var(--ui-space-3); border: var(--ui-border-width) solid var(--ui-danger); border-radius: var(--ui-radius-card); font-size: var(--ui-text-sm); overflow-wrap: anywhere; }
.failure__unit { margin: 0; font-weight: var(--ui-weight-semibold); }
.failure__tests { margin: var(--ui-space-2) 0 0; padding-inline-start: var(--ui-space-5); }
.units__none, .units__counts { font-size: var(--ui-text-sm); color: var(--ui-muted); }
.units { display: grid; grid-template-columns: minmax(0, 1fr); gap: var(--ui-space-3); margin: 0; padding: 0; list-style: none; font-size: var(--ui-text-sm); }
.unit { display: flex; flex-wrap: wrap; align-items: center; gap: var(--ui-space-2) var(--ui-space-3); }
.unit__name { min-width: 0; overflow-wrap: anywhere; font-weight: var(--ui-weight-semibold); }
.unit__facts { display: flex; flex-wrap: wrap; gap: var(--ui-space-3); color: var(--ui-muted); }
.unit__line { flex-basis: 100%; min-width: 0; margin: 0; color: var(--ui-ink-2); }
.unit__failed { padding-inline-start: var(--ui-space-5); overflow-wrap: anywhere; }
pre { overflow: auto; max-height: 20rem; }
</style>
