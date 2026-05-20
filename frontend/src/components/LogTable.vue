<template>
  <div style="overflow-x:auto">
    <table style="width:100%;border-collapse:collapse;font-size:13px">
      <thead>
        <tr style="text-align:left;background:#f9f9f7">
          <th style="padding:8px 12px;font-weight:500;color:#555;white-space:nowrap">Status</th>
          <th style="padding:8px 12px;font-weight:500;color:#555">Topic</th>
          <th style="padding:8px 12px;font-weight:500;color:#555">Entity</th>
          <th style="padding:8px 12px;font-weight:500;color:#555">ID</th>
          <th style="padding:8px 12px;font-weight:500;color:#555;white-space:nowrap">Processed at</th>
          <th style="padding:8px 12px;font-weight:500;color:#555"></th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="row in rows" :key="row.name" style="border-top:1px solid #f0f0ed">
          <td style="padding:8px 12px">
            <span :style="`display:inline-block;padding:2px 8px;border-radius:20px;font-size:11px;font-weight:500;
              background:${statusBg(row.status)};color:${statusColor(row.status)}`">
              {{ row.status }}
            </span>
          </td>
          <td style="padding:8px 12px;color:#555;font-size:12px">{{ row.topic }}</td>
          <td style="padding:8px 12px">{{ row.entity_type }}</td>
          <td style="padding:8px 12px;color:#888;font-size:12px">{{ row.entity_id }}</td>
          <td style="padding:8px 12px;color:#aaa;font-size:12px;white-space:nowrap">{{ row.processed_at }}</td>
          <td style="padding:8px 12px">
            <button v-if="row.status === 'Failed'"
              @click="$emit('retry', row.name)"
              style="font-size:11px;padding:3px 10px;border:1px solid #ddd;border-radius:5px;background:#fff;cursor:pointer;color:#555">
              Retry
            </button>
          </td>
        </tr>
        <tr v-if="!rows.length">
          <td colspan="6" style="padding:24px;text-align:center;color:#bbb">No records</td>
        </tr>
      </tbody>
    </table>
  </div>
</template>

<script setup>
defineProps({ rows: { type: Array, default: () => [] } })
defineEmits(['retry'])

const statusBg = (s) => ({ Success: '#dcfce7', Failed: '#fee2e2', Retrying: '#fef3c7' }[s] || '#f3f4f6')
const statusColor = (s) => ({ Success: '#15803d', Failed: '#dc2626', Retrying: '#d97706' }[s] || '#555')
</script>
