<template>
  <div style="min-height:100vh;background:var(--gray-50,#f9f9f7)">
    <nav style="background:#fff;border-bottom:1px solid #e8e8e4;padding:0 24px;display:flex;align-items:center;gap:24px;height:52px">
      <span style="font-weight:600;font-size:15px;color:#1a1a18">Kafka Bridge</span>
      <router-link to="/" style="font-size:13px;color:#555;text-decoration:none">Dashboard</router-link>
      <router-link to="/logs" style="font-size:13px;color:#555;text-decoration:none">Sync logs</router-link>
      <router-link to="/topics" style="font-size:13px;color:#555;text-decoration:none">Topic stats</router-link>
    </nav>
    <main style="padding:24px;max-width:1100px;margin:0 auto">
      <router-view />
    </main>
  </div>
</template>
