export async function call(method, args = {}) {
  const params = new URLSearchParams({ cmd: method, ...args })
  const res = await fetch('/api/method/' + method, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/x-www-form-urlencoded',
      'X-Frappe-CSRF-Token': window.csrf_token || 'fetch',
    },
    body: params,
  })
  const data = await res.json()
  if (data.exc) throw new Error(data.exc)
  return data.message
}
