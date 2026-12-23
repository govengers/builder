<script setup lang="ts">
// The status cell of a run (docs/mockups/live.html .state): a glyph whose shape differs per
// status, the label in ink and a soft ground of the status's tone, so no status is told by colour
// alone. The spinner turns only without prefers-reduced-motion.
import { computed } from 'vue'
import { statusLooks, type Status } from '@/runs/status'

const props = defineProps<{ status: Status; label?: string | undefined }>()
const look = computed(() => statusLooks[props.status])
</script>

<template>
  <span class="status" :data-tone="look.tone" :data-status="status">
    <svg viewBox="0 0 12 12" aria-hidden="true" class="status__glyph">
      <circle v-if="look.glyph === 'spinner'" class="status__spin" cx="6" cy="6" r="4" fill="none" stroke="currentColor" stroke-width="2" stroke-dasharray="14 8" />
      <path v-else-if="look.glyph === 'check'" d="M2.5 6.5l2.5 2.5 4.5-5.5" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" />
      <path v-else-if="look.glyph === 'cross'" d="M3 3l6 6M9 3l-6 6" stroke="currentColor" stroke-width="2" stroke-linecap="round" />
      <path v-else-if="look.glyph === 'warning'" d="M6 1.5l4.8 8.5H1.2zM6 5v2.2M6 8.6v.1" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round" stroke-linecap="round" />
      <g v-else-if="look.glyph === 'clock'" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"><circle cx="6" cy="6" r="4.5" /><path d="M6 3.5V6l1.8 1.2" /></g>
      <g v-else-if="look.glyph === 'slash'" fill="none" stroke="currentColor" stroke-width="1.6"><circle cx="6" cy="6" r="4.2" /><path d="M3.1 8.9l5.8-5.8" /></g>
      <path v-else-if="look.glyph === 'hourglass'" d="M3 1.5h6M3 10.5h6M3.5 1.5c0 3 5 3 5 4.5s-5 1.5-5 4.5M8.5 1.5c0 3-5 3-5 4.5s5 1.5 5 4.5" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round" />
      <g v-else fill="currentColor"><circle cx="2.5" cy="6" r="1.4" /><circle cx="6" cy="6" r="1.4" /><circle cx="9.5" cy="6" r="1.4" /></g>
    </svg>
    {{ label ?? look.label }}
  </span>
</template>

<style scoped>
.status {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 3px 9px;
  border-radius: var(--ui-radius-control);
  color: var(--ui-ink);
  font-size: var(--ui-text-xs);
  font-weight: var(--ui-weight-semibold);
  white-space: nowrap;
  background: color-mix(in srgb, var(--status-tone) 18%, transparent);
}
.status[data-tone="accent"] { --status-tone: var(--ui-accent); }
.status[data-tone="neutral"] { --status-tone: var(--chart-neutral); }
.status[data-tone="good"] { --status-tone: var(--chart-good); }
.status[data-tone="critical"] { --status-tone: var(--chart-critical); }
.status[data-tone="serious"] { --status-tone: var(--chart-serious); }
.status__glyph { width: 12px; height: 12px; flex: none; }
.status__spin { transform-origin: 6px 6px; }
@media (prefers-reduced-motion: no-preference) {
  .status__spin { animation: status-spin 1.2s linear infinite; }
}
@keyframes status-spin { to { transform: rotate(360deg); } }
</style>
