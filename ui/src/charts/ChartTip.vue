<script setup lang="ts">
// The charts' tooltip (tip.ts): fixed next to the pointer, kept inside the viewport.
import { computed, ref } from 'vue'
import { tip } from './tip'

const panel = ref<HTMLElement | null>(null)
const position = computed(() => {
  const current = tip.value
  if (current === undefined) return {}
  const width = panel.value?.offsetWidth ?? 240
  const x = Math.max(8, Math.min(current.x + 14, window.innerWidth - width - 10))
  return { left: `${x}px`, top: `${current.y + 16}px` }
})
</script>

<template>
  <div ref="panel" class="chart-tip" :class="{ 'chart-tip--on': tip }" :style="position" aria-hidden="true">
    <template v-if="tip">
      <b>{{ tip.title }}</b>
      <div v-for="[label, value] in tip.rows ?? []" :key="label" class="chart-tip__row">
        <span>{{ label }}</span><span class="num">{{ value }}</span>
      </div>
    </template>
  </div>
</template>

<style scoped>
.chart-tip {
  position: fixed;
  z-index: var(--ui-z-toast);
  pointer-events: none;
  max-width: var(--ui-tooltip-w);
  padding: var(--ui-space-2) var(--ui-space-3);
  border: var(--ui-border-width) solid var(--ui-border);
  border-radius: var(--ui-radius-control);
  background: var(--ui-surface-2);
  color: var(--ui-ink);
  font-size: var(--ui-text-xs);
  box-shadow: var(--ui-shadow-md);
  opacity: 0;
  transition: opacity var(--ui-duration-fast);
}
.chart-tip--on { opacity: 1; }
.chart-tip b { font-weight: var(--ui-weight-semibold); }
.chart-tip__row { display: flex; justify-content: space-between; gap: var(--ui-space-4); color: var(--ui-ink-2); }
</style>
