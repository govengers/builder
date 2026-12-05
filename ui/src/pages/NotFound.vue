<script setup lang="ts">
import Button from '@/ui/Button/Button.vue'
import EmptyState from '@/ui/EmptyState/EmptyState.vue'
import Page from '@/ui/Page/Page.vue'
</script>

<template>
  <Page data-page="notFound">
    <EmptyState title="Nothing here" description="This page does not exist." icon="search">
      <template #action><Button :to="{ name: 'live' }">Go to Live</Button></template>
    </EmptyState>
  </Page>
</template>
