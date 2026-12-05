// The routes and the sign-in guard. Only pages that exist are routed and in the navigation
// (Tests, Flakiness and Cache come with their packages, docs/plan.md); the Keys and Fleet
// pages are an admin's, in the navigation for admins only.
import { createRouter, createWebHistory, type RouteRecordRaw, type Router } from 'vue-router'
import { identity } from './session'

declare module 'vue-router' {
  interface RouteMeta {
    page?: string
    title?: string
    public?: boolean
  }
}

export const routes: RouteRecordRaw[] = [
  { path: '/login', name: 'login', component: () => import('./pages/Login/LoginPage.vue'), meta: { page: 'login', title: 'Sign in', public: true } },
  { path: '/', name: 'live', component: () => import('./pages/Live/LivePage.vue'), meta: { page: 'live', title: 'Live' } },
  { path: '/runs/:id', name: 'run', component: () => import('./pages/Run/RunPage.vue'), props: true, meta: { page: 'run', title: 'Run' } },
  { path: '/insights', name: 'insights', component: () => import('./pages/Insights/InsightsPage.vue'), meta: { page: 'insights', title: 'Insights' } },
  { path: '/projects', name: 'projects', component: () => import('./pages/Projects/ProjectsPage.vue'), meta: { page: 'projects', title: 'Projects' } },
  { path: '/keys', name: 'keys', component: () => import('./pages/Keys/KeysPage.vue'), meta: { page: 'keys', title: 'API keys' } },
  { path: '/fleet', name: 'fleet', component: () => import('./pages/Fleet/FleetPage.vue'), meta: { page: 'fleet', title: 'Fleet' } },
  { path: '/projects/:name', name: 'project', component: () => import('./pages/Projects/ProjectPage.vue'), props: true, meta: { page: 'project', title: 'Project' } },
  { path: '/:unknown(.*)*', name: 'notFound', component: () => import('./pages/NotFound.vue'), meta: { page: 'notFound', title: 'Not found' } },
]

export function createAppRouter(): Router {
  const router = createRouter({ history: createWebHistory(), routes, scrollBehavior: (_to, _from, saved) => saved ?? { top: 0 } })
  router.beforeEach((to) => {
    if (to.meta.public === true || identity.value !== null) return true
    return { name: 'login', query: { redirect: to.fullPath } }
  })
  router.afterEach((to) => {
    document.title = to.meta.title === undefined ? 'builder' : `${to.meta.title} · builder`
  })
  return router
}
