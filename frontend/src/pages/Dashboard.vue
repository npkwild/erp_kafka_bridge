<template>
  <div>
    <h1 style="font-size:20px;font-weight:600;margin-bottom:20px">Pipeline dashboard</h1>

    <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:16px;margin-bottom:28px">
      <StatCard label="Processed today" :value="stats.processed_today" color="#22c55e" />
      <StatCard label="Total all time" :value="stats.total_all_time" color="#3b82f6" />
      <StatCard label="Failed" :value="stats.failed_total" color="#ef4444" />
      <StatCard label="DLQ pending" :value="stats.dlq_pending" color="#f59e0b" />
    </div>

    <div style="background:#fff;border:1px solid #e8e8e4;border-radius:10px;padding:20px">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:14px">
        <h2 style="font-size:15px;font-weight:600;margin:0">Recent activity</h2>
        <button @click="load" style="font-size:12px;color:#666;background:none;border:none;cursor:pointer">Refresh</button>
      </div>
      <LogTable :rows="logs" @retry="retryLog" />
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import { call } from '../utils/frappe'
import StatCard from '../components/StatCard.vue'
import LogTable from '../components/LogTable.vue'

const stats = ref({ processed_today: 0, total_all_time: 0, failed_total: 0, dlq_pending: 0 })
const logs = ref([])

async function load() {
  const [s, l] = await Promise.all([
    call('erp_kafka_bridge.api.get_dashboard_stats'),
    call('erp_kafka_bridge.api.get_recent_logs', { limit: 20 }),
  ])
  stats.value = s
  logs.value = l
}

async function retryLog(name) {
  await call('erp_kafka_bridge.api.retry_failed_log', { log_name: name })
  await load()
}

onMounted(load)
</script>
