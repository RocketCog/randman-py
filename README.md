# Storage & Library viewer integration

This is a read-only filesystem capacity viewer. It checks `/`, `/srv/movies`,
and `/home/familyman09/Movies`. Paths on the same device are grouped into one
capacity record, so Jellyfin symlinks do not create fictitious duplicate storage.

## 1. Install helper

Copy `storage_viewer.py` to:
`/home/familyman09/media-pipeline-dashboard/storage_viewer.py`

## 2. Add import to app.py

Near the other imports:

```python
from storage_viewer import storage_snapshot
```

## 3. Add GET route

Inside the existing GET handler, alongside the other `/api/...` routes:

```python
elif path == "/api/storage":
    self.send_json(storage_snapshot())
    return
```

Use the same route variable and JSON helper naming convention as the neighboring
routes if your current handler differs.

## 4. Add this panel inside the existing Storage & Library section

```html
<div class="card" id="storage-viewer-card">
  <div style="display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap">
    <div><h2 style="margin:0">Disk capacity</h2>
      <div class="muted">Live filesystem capacity · read-only</div></div>
    <button type="button" onclick="loadStorage()">Refresh storage</button>
  </div>
  <div id="storage-viewer-status" class="muted" style="margin-top:10px">Loading…</div>
  <div id="storage-viewer-results" style="margin-top:12px"></div>
  <div id="storage-viewer-notes" class="muted" style="margin-top:12px;font-size:.9em"></div>
</div>
```

## 5. Add this JavaScript inside the existing page script

```javascript
function storageBytes(n) {
  if (n === null || n === undefined) return "—";
  const units = ["B", "KB", "MB", "GB", "TB", "PB"];
  let v = Number(n), i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${v.toFixed(i >= 3 ? 2 : 1)} ${units[i]}`;
}

async function loadStorage() {
  const status = document.getElementById("storage-viewer-status");
  const results = document.getElementById("storage-viewer-results");
  const notes = document.getElementById("storage-viewer-notes");
  if (!status || !results) return;
  status.textContent = "Reading filesystem capacity…";
  try {
    const response = await fetch("/api/storage", {cache: "no-store"});
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const data = await response.json();
    if (!data.ok) throw new Error(data.error || "Storage query failed");
    results.innerHTML = data.filesystems.map(fs => {
      const pct = Math.max(0, Math.min(100, Number(fs.used_percent || 0)));
      const paths = (fs.paths || []).map(p =>
        `<div class="muted">${p.label}: <code>${p.path}</code></div>`).join("");
      return `<div style="border:1px solid var(--border, #8885);border-radius:10px;padding:14px;margin:10px 0">
        <div style="display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap">
          <strong>${fs.mountpoint} · ${fs.filesystem}</strong><strong>${pct.toFixed(1)}% used</strong>
        </div>
        <div style="height:12px;background:var(--panel-2, #8883);border-radius:99px;overflow:hidden;margin:10px 0">
          <div style="height:100%;width:${pct}%;background:${pct >= 90 ? "#c65a52" : pct >= 80 ? "#c49a42" : "#4d9b78"}"></div>
        </div>
        <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(135px,1fr));gap:8px">
          <div><div class="muted">Total</div><strong>${storageBytes(fs.total_bytes)}</strong></div>
          <div><div class="muted">Used</div><strong>${storageBytes(fs.used_bytes)}</strong></div>
          <div><div class="muted">Free</div><strong>${storageBytes(fs.free_bytes)}</strong></div>
          <div><div class="muted">Available to user</div><strong>${storageBytes(fs.available_bytes)}</strong></div>
        </div>
        <div class="muted" style="margin-top:8px">Device: ${fs.device}</div>${paths}</div>`;
    }).join("") || "No filesystem information returned.";
    notes.textContent = (data.notes || []).join(" ");
    const failed = (data.paths || []).filter(p => p.error);
    status.textContent = `Updated ${new Date().toLocaleTimeString()}` +
      (failed.length ? ` · ${failed.length} path(s) unavailable` : "");
  } catch (err) {
    status.textContent = `Could not load storage: ${err.message}`;
  }
}
```

## 6. Trigger initial load

Add beside the dashboard's existing initial load calls:

```javascript
loadStorage();
```

Optional periodic refresh:

```javascript
setInterval(loadStorage, 60000);
```

## 7. Validate, restart, test

```bash
cd ~/media-pipeline-dashboard
python3 -m py_compile app.py storage_viewer.py
sudo systemctl restart media-pipeline-dashboard.service
sudo systemctl status media-pipeline-dashboard.service --no-pager
```

Test from a LAN browser:
`http://192.168.1.133:8765/api/storage`

The JSON should show one record per distinct filesystem, with any relevant
paths listed under it.

## Design boundaries

- Uses `statvfs`; no recursive `du` scan or media-library walk.
- Does not follow the Jellyfin library symlinks to calculate a duplicate size.
- Does not mount, unmount, format, clean, delete, move, or modify files.
- Shows actual capacity, not speculative movie counts. A movie runway estimate
  needs an explicitly selected average file size; Blu-ray sizes vary widely.
# randman-py
