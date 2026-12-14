(() => {
  const params = new URLSearchParams(window.location.search);
  const apiBase = (
    params.get("api") ||
    window.TELEMETRY_API_BASE ||
    (window.location.port === "8001" || window.location.port === "8080" || window.location.port === "" ? "" : "http://localhost:8001")
  ).replace(/\/$/, "");

  const state = {
    profiles: [],
    channelMeta: new Map(),
    devices: new Map(),
    readings: [],
    alerts: [],
  };

  const els = {
    streamStatus: document.getElementById("stream-status"),
    refreshBtn: document.getElementById("refresh-btn"),
    kpiDevices: document.getElementById("kpi-devices"),
    kpiDevicesMeta: document.getElementById("kpi-devices-meta"),
    kpiAccepted: document.getElementById("kpi-accepted"),
    kpiAcceptedMeta: document.getElementById("kpi-accepted-meta"),
    kpiAnomalies: document.getElementById("kpi-anomalies"),
    kpiAnomaliesMeta: document.getElementById("kpi-anomalies-meta"),
    kpiAlerts: document.getElementById("kpi-alerts"),
    kpiAlertsMeta: document.getElementById("kpi-alerts-meta"),
    profileCount: document.getElementById("profile-count"),
    profilesGrid: document.getElementById("profiles-grid"),
    deviceCount: document.getElementById("device-count"),
    livenessBody: document.getElementById("liveness-body"),
    readingsBody: document.getElementById("readings-body"),
    alertCount: document.getElementById("alert-count"),
    alertsBody: document.getElementById("alerts-body"),
    filterDevice: document.getElementById("filter-device"),
    filterChannel: document.getElementById("filter-channel"),
    filterStatus: document.getElementById("filter-status"),
  };

  function escapeHtml(value) {
    return String(value ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;");
  }

  function formatValueUnit(val, unit) {
    if (val === null || val === undefined) {
      return "-";
    }
    return unit ? `${val} ${unit}` : String(val);
  }

  function formatTime(iso) {
    if (!iso) {
      return "-";
    }
    return iso.replace("T", " ").replace("+00:00", "Z");
  }

  function statusBadge(status) {
    if (status === "accepted" || status === "recovered") {
      return `<span class="badge badge-ok">${escapeHtml(status)}</span>`;
    }
    if (status === "duplicate" || status === "warning") {
      return `<span class="badge badge-warn">${escapeHtml(status)}</span>`;
    }
    if (status === "rejected" || status === "conflict" || status === "active" || status === "critical") {
      return `<span class="badge badge-err">${escapeHtml(status)}</span>`;
    }
    return `<span class="badge badge-muted">${escapeHtml(status)}</span>`;
  }

  function renderSummary() {
    let liveChannels = 0;
    let staleChannels = 0;
    for (const channels of state.devices.values()) {
      for (const ch of channels) {
        if (ch.is_stale) {
          staleChannels += 1;
        } else {
          liveChannels += 1;
        }
      }
    }
    let accepted = 0;
    let converted = 0;
    let duplicates = 0;
    let rejected = 0;
    for (const r of state.readings) {
      if (r.status === "accepted") {
        accepted += 1;
        if ((r.quality_flags || []).includes("unit_converted")) {
          converted += 1;
        }
      } else if (r.status === "duplicate") {
        duplicates += 1;
      } else if (r.status === "rejected" || r.status === "conflict") {
        rejected += 1;
      }
    }
    const activeAlerts = state.alerts.filter((a) => a.state === "active").length;
    if (els.kpiDevices) {
      els.kpiDevices.textContent = String(state.devices.size);
      els.kpiDevicesMeta.textContent = `${liveChannels} live · ${staleChannels} stale channels`;
    }
    if (els.kpiAccepted) {
      els.kpiAccepted.textContent = String(accepted);
      els.kpiAcceptedMeta.textContent = `${converted} unit-converted`;
    }
    if (els.kpiAnomalies) {
      els.kpiAnomalies.textContent = String(duplicates + rejected);
      els.kpiAnomaliesMeta.textContent = `${duplicates} duplicate · ${rejected} rejected`;
    }
    if (els.kpiAlerts) {
      els.kpiAlerts.textContent = String(activeAlerts);
      els.kpiAlertsMeta.textContent = `${state.alerts.length} total in history`;
    }
  }

  function renderProfiles() {
    els.profileCount.textContent = `${state.profiles.length} profiles`;
    els.profilesGrid.innerHTML = state.profiles
      .map((profile) => {
        const items = profile.channels
          .map((ch) => {
            const unitPill = ch.unit ? `<span class="unit-pill">${escapeHtml(ch.unit)}</span>` : "";
            return `<li><span class="ch-name">${escapeHtml(ch.name)}${unitPill}</span><span class="type-pill">${escapeHtml(ch.value_type)}</span></li>`;
          })
          .join("");
        return `<article class="profile-card"><div class="profile-card-head"><h3>${escapeHtml(profile.profile_id)}</h3><span class="meta">${profile.channels.length} ch</span></div><ul class="channel-list">${items}</ul></article>`;
      })
      .join("");
  }

  function renderLiveness() {
    const rows = [];
    for (const [deviceId, channels] of Array.from(state.devices.entries()).sort()) {
      for (const ch of channels) {
        const meta = state.channelMeta.get(ch.channel);
        const label = meta && meta.unit ? `${ch.channel} (${meta.unit})` : ch.channel;
        const badge = ch.is_stale
          ? '<span class="badge badge-err">stale</span>'
          : '<span class="badge badge-ok">live</span>';
        rows.push(
          `<tr>` +
            `<td class="mono">${escapeHtml(deviceId)}</td>` +
            `<td>${escapeHtml(label)}</td>` +
            `<td>${badge}</td>` +
            `<td class="mono muted">${escapeHtml(formatTime(ch.last_event_time))}</td>` +
            `<td class="mono muted">${escapeHtml(formatTime(ch.last_receipt_time))}</td>` +
            `<td class="mono muted">${escapeHtml(formatTime(ch.last_valid_reading_time))}</td>` +
          `</tr>`
        );
      }
    }
    els.deviceCount.textContent = `${state.devices.size} ${state.devices.size === 1 ? "device" : "devices"}`;
    els.livenessBody.innerHTML = rows.length
      ? rows.join("")
      : '<tr><td colspan="6" class="empty-cell">No devices reporting yet</td></tr>';
  }

  function renderReadings() {
    const devFilter = els.filterDevice.value.trim().toLowerCase();
    const chFilter = els.filterChannel.value.trim().toLowerCase();
    const stFilter = els.filterStatus.value;

    const filtered = state.readings.filter((item) => {
      if (devFilter && !(item.device_id || "").toLowerCase().includes(devFilter)) {
        return false;
      }
      if (chFilter && !(item.channel || "").toLowerCase().includes(chFilter)) {
        return false;
      }
      if (stFilter && item.status !== stFilter) {
        return false;
      }
      return true;
    });

    const rows = filtered
      .slice(0, 200)
      .map((item) => {
        const meta = state.channelMeta.get(item.channel);
        const normUnit = item.normalized_unit || (meta ? meta.unit : null);
        const flags = (item.quality_flags || [])
          .map((flag) => `<span class="badge badge-muted">${escapeHtml(flag)}</span>`)
          .join(" ");
        return (
          `<tr>` +
            `<td class="mono muted">${escapeHtml(formatTime(item.received_at))}</td>` +
            `<td class="mono">${escapeHtml(item.device_id || "-")}</td>` +
            `<td>${escapeHtml(item.channel || "-")}</td>` +
            `<td>${statusBadge(item.status)}</td>` +
            `<td class="mono">${escapeHtml(formatValueUnit(item.original_value, item.original_unit))}</td>` +
            `<td class="mono">${escapeHtml(formatValueUnit(item.normalized_value, normUnit))}</td>` +
            `<td class="flags-cell">${flags || '<span class="muted">-</span>'}</td>` +
            `<td class="reason-cell">${escapeHtml(item.rejection_reason || "-")}</td>` +
          `</tr>`
        );
      });
    els.readingsBody.innerHTML = rows.length
      ? rows.join("")
      : '<tr><td colspan="8" class="empty-cell">No telemetry readings match filters</td></tr>';
  }

  function renderAlerts() {
    els.alertCount.textContent = `${state.alerts.length} ${state.alerts.length === 1 ? "alert" : "alerts"}`;
    const rows = state.alerts
      .slice(0, 100)
      .map(
        (alert) =>
          `<tr>` +
            `<td class="mono muted">${escapeHtml(formatTime(alert.triggered_at))}</td>` +
            `<td class="mono">${escapeHtml(alert.rule_id)}</td>` +
            `<td>${escapeHtml(alert.rule_kind)}</td>` +
            `<td class="mono">${escapeHtml(alert.device_id)} / ${escapeHtml(alert.channel)}</td>` +
            `<td>${statusBadge(alert.severity)}</td>` +
            `<td>${statusBadge(alert.state)}</td>` +
            `<td class="reason-cell">${escapeHtml(alert.message)}</td>` +
          `</tr>`
      );
    els.alertsBody.innerHTML = rows.length
      ? rows.join("")
      : '<tr><td colspan="7" class="empty-cell">No alerts recorded</td></tr>';
  }

  async function loadInitial() {
    const [profilesRes, devicesRes, readingsRes, alertsRes] = await Promise.all([
      fetch(`${apiBase}/v1/profiles`),
      fetch(`${apiBase}/v1/devices`),
      fetch(`${apiBase}/v1/readings?newest_first=true&limit=200`),
      fetch(`${apiBase}/v1/alerts?newest_first=true&limit=100`),
    ]);

    state.profiles = await profilesRes.json();
    state.channelMeta.clear();
    for (const profile of state.profiles) {
      for (const ch of profile.channels) {
        state.channelMeta.set(ch.name, ch);
      }
    }

    const devices = await devicesRes.json();
    state.devices.clear();
    for (const dev of devices) {
      state.devices.set(dev.device_id, dev.channels);
    }

    state.readings = await readingsRes.json();
    state.alerts = await alertsRes.json();

    renderSummary();
    renderProfiles();
    renderLiveness();
    renderReadings();
    renderAlerts();
  }

  function connectStream() {
    const source = new EventSource(`${apiBase}/v1/stream`);
    source.onopen = () => {
      els.streamStatus.className = "status-pill status-ok";
      els.streamStatus.innerHTML = '<span class="status-dot"></span>SSE Connected';
    };
    source.onerror = () => {
      els.streamStatus.className = "status-pill status-warn";
      els.streamStatus.innerHTML = '<span class="status-dot"></span>Reconnecting...';
    };
    source.addEventListener("telemetry", (event) => {
      const outcome = JSON.parse(event.data);
      state.readings.unshift(outcome);
      if (state.readings.length > 500) {
        state.readings.pop();
      }
      renderSummary();
      renderReadings();
      if (outcome.device_id && outcome.status === "accepted" && !outcome.retained) {
        fetch(`${apiBase}/v1/devices?device_id=${encodeURIComponent(outcome.device_id)}`)
          .then((res) => res.json())
          .then((items) => {
            for (const dev of items) {
              state.devices.set(dev.device_id, dev.channels);
            }
            renderSummary();
            renderLiveness();
          })
          .catch(() => {});
      }
    });
    source.addEventListener("alert", (event) => {
      const alert = JSON.parse(event.data);
      state.alerts.unshift(alert);
      if (state.alerts.length > 200) {
        state.alerts.pop();
      }
      renderSummary();
      renderAlerts();
      if (alert.rule_kind === "staleness" && alert.device_id) {
        fetch(`${apiBase}/v1/devices?device_id=${encodeURIComponent(alert.device_id)}`)
          .then((res) => res.json())
          .then((items) => {
            for (const dev of items) {
              state.devices.set(dev.device_id, dev.channels);
            }
            renderSummary();
            renderLiveness();
          })
          .catch(() => {});
      }
    });
  }

  els.filterDevice.addEventListener("input", renderReadings);
  els.filterChannel.addEventListener("input", renderReadings);
  els.filterStatus.addEventListener("change", renderReadings);
  els.refreshBtn.addEventListener("click", () => {
    loadInitial().catch(() => {});
  });

  loadInitial()
    .then(() => connectStream())
    .catch(() => {
      els.streamStatus.className = "status-pill status-err";
      els.streamStatus.innerHTML = '<span class="status-dot"></span>API Unavailable';
    });
})();
