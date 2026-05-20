<template>
  <div>
    <h1 style="font-size:20px;font-weight:600;margin-bottom:20px">Topic stats</h1>
    <div style="background:#fff;border:1px solid #e8e8e4;border-radius:10px;overflow:hidden">
      <table style="width:100%;border-collapse:collapse;font-size:13px">
        <thead>
          <tr style="background:#f5f5f2;text-align:left">
            <th style="padding:10px 16px;font-weight:500;color:#555">Topic</th>
            <th style="padding:10px 16px;font-weight:500;color:#555">Total</th>
            <th style="padding:10px 16px;font-weight:500;color:#555">Success</th>
            <th style="padding:10px 16px;font-weight:500;color:#555">Failed</th>
            <th style="padding:10px 16px;font-weight:500;color:#555">Last processed</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="row in topics" :key="row.topic"
            style="border-top:1px solid #f0f0ed">
            <td style="padding:10px 16px;font-weight:500">{{ row.topic }}</td>
            <td style="padding:10px 16px">{{ row.total }}</td>
            <td style="padding:10px 16px;color:#22c55e">{{ row.success }}</td>
            <td style="padding:10px 16px;color:#ef4444">{{ row.failed }}</td>
            <td style="padding:10px 16px;color:#888">{{ row.last_processed }}</td>
          </tr>
          <tr v-if="!topics.length">
            <td colspan="5" style="padding:24px;text-align:center;color:#aaa">No data yet</td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import { call } from '../utils/frappe'

const topics = ref([])
onMounted(async () => {
  topics.value = await call('erp_kafka_bridge.api.get_topic_stats')
})
</script>
