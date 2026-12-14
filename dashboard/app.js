const API_BASE = "";

async function pollDevices() {
  const res = await fetch(`${API_BASE}/v1/devices`);
  if (!res.ok) return;
  const data = await res.json();
  const ul = document.getElementById("device-list");
  ul.innerHTML = "";
  for (const item of data.items || []) {
    const li = document.createElement("li");
    li.textContent = `${item.device_id} (${item.status})`;
    ul.appendChild(li);
  }
}

async function pollReadings() {
  const res = await fetch(`${API_BASE}/v1/readings?limit=50`);
  if (!res.ok) return;
  const data = await res.json();
  const tbody = document.getElementById("readings-body");
  tbody.innerHTML = "";
  for (const item of data.items || []) {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${item.received_at || ""}</td>
      <td>${item.device_id || ""}</td>
      <td>${item.channel || ""}</td>
      <td>${item.normalized_value ?? item.original_value ?? ""}</td>
      <td>${item.status || ""}</td>
    `;
    tbody.appendChild(tr);
  }
}

async function refreshAll() {
  await Promise.all([pollDevices(), pollReadings()]);
}

refreshAll();
setInterval(refreshAll, 3000);
