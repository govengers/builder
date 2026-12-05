<script setup lang="ts">
// A figure of the Live page as in docs/mockups/live.html: label and period, the value with its
// unit, a foot line and a sparkline. Reads nothing: the page passes the values (StatusTile of
// govengers/ui has no sparkline slot of this shape, docs/ui.md).
import Skeleton from '@/ui/Skeleton/Skeleton.vue'

defineProps<{
  label: string
  /** The period the value covers: "now", "today". */
  period: string
  value: string | undefined
  unit?: string | undefined
  foot?: string | undefined
  /** The foot is good news (text in --chart-good-ink, never the series colour). */
  good?: boolean | undefined
}>()
</script>

<template>
  <div class="stat-tile" role="group" :aria-label="`${label}, ${period}`">
    <div class="stat-tile__label">{{ label }} · {{ period }}</div>
    <div class="stat-tile__value num">
      <template v-if="value !== undefined">{{ value }}<small v-if="unit">{{ unit }}</small></template>
      <Skeleton v-else width="4rem" />
    </div>
    <div class="stat-tile__foot">
      <span :class="{ 'stat-tile__good': good }">{{ foot }}</span>
      <slot />
    </div>
  </div>
</template>

<style scoped>
.stat-tile {
  min-width: 0;
  padding: var(--ui-space-4) var(--ui-space-5);
  border: var(--ui-border-width) solid var(--ui-border);
  border-radius: var(--ui-radius-card);
  background: var(--ui-surface);
}
.stat-tile__label { color: var(--ui-muted); font-size: var(--ui-text-xs); font-weight: var(--ui-weight-medium); }
.stat-tile__value {
  margin: var(--ui-space-1) 0 2px;
  font-size: var(--ui-text-2xl);
  font-weight: var(--ui-weight-semibold);
  letter-spacing: -0.02em;
  line-height: var(--ui-leading-tight);
}
.stat-tile__value small { margin-inline-start: 3px; color: var(--ui-muted); font-size: var(--ui-text-sm); font-weight: var(--ui-weight-medium); letter-spacing: 0; }
.stat-tile__foot { display: flex; justify-content: space-between; align-items: end; gap: var(--ui-space-2); min-height: 1.875rem; color: var(--ui-muted); font-size: var(--ui-text-xs); }
.stat-tile__good { color: var(--chart-good-ink); }
</style>
