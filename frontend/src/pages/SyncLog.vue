<template>
  <div>
    <h1 style="font-size:20px;font-weight:600;margin-bottom:20px">Sync log</h1>
    <div style="display:flex;gap:10px;margin-bottom:16px">
      <select v-model="statusFilter" @change="load"
        style="font-size:13px;padding:6px 10px;border:1px solid #ddd;border-radius:6px">
        <option value="">All statuses</option>
        <option value="Success">Success</option>
        <option value="Failed">Failed</option>
        <option value="Retrying">Retrying</option>
      </select>
    </div>
    <div style="background:#fff;border:1px solid #e8e8e4;border-radius:10px;padding:20px">
      <LogTable :rows="logs" @retry="retryLog" />
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import { call } from '../utils/frappe'
import LogTable from '../components/LogTable.vue'

const logs = ref([])
const statusFilter = ref('')

async function load() {
  logs.value = await call('erp_kafka_bridge.api.get_recent_logs', {
    limit: 100,
    status: statusFilter.value || undefined,
  })
}

async function retryLog(name) {
  await call('erp_kafka_bridge.api.retry_failed_log', { log_name: name })
  await load()
}

onMounted(load)
</script>
