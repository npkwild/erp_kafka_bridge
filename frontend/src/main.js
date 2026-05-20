import { createApp } from 'vue'
import { createRouter, createWebHistory } from 'vue-router'
import App from './App.vue'
import Dashboard from './pages/Dashboard.vue'
import SyncLog from './pages/SyncLog.vue'
import TopicStats from './pages/TopicStats.vue'

const router = createRouter({
  history: createWebHistory('/kafka-dashboard/'),
  routes: [
    { path: '/', component: Dashboard },
    { path: '/logs', component: SyncLog },
    { path: '/topics', component: TopicStats },
  ],
})

const app = createApp(App)
app.use(router)
app.mount('#app')
