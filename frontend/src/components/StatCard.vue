<template>
  <div style="background:#fff;border:1px solid #e8e8e4;border-radius:10px;padding:18px 20px">
    <div style="font-size:12px;color:#888;margin-bottom:6px">{{ label }}</div>
    <div :style="`font-size:28px;font-weight:600;color:${color}`">{{ value ?? '—' }}</div>
  </div>
</template>

<script setup>
defineProps({ label: String, value: [Number, String], color: { type: String, default: '#1a1a18' } })
</script>
