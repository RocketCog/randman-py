"""Read-only filesystem capacity reporting for Media Pipeline Control Center."""
import json
import os
from pathlib import Path

DEFAULT_PATHS = {
    "System": "/",
    "Movie storage": "/srv/movies",
    "Jellyfin library path": "/home/familyman09/Movies",
}

def _unescape(value):
    return value.replace(r"\\040", " ").replace(r"\\011", "\\t").replace(r"\\012", "\\n").replace(r"\\134", "\\\\")

def _mount_for(path):
    target = os.path.realpath(path)
    best = None
    try:
        for line in Path("/proc/self/mountinfo").read_text().splitlines():
            left, right = line.split(" - ", 1)
            fields = left.split()
            if len(fields) < 5:
                continue
            mountpoint = _unescape(fields[4])
            try:
                if os.path.commonpath([target, mountpoint]) != mountpoint:
                    continue
            except ValueError:
                continue
            if best is None or len(mountpoint) > len(best["mountpoint"]):
                rf = right.split()
                best = {"mountpoint": mountpoint,
                        "device": rf[1] if len(rf) > 1 else "unknown",
                        "filesystem": rf[0] if rf else "unknown"}
    except (OSError, ValueError):
        pass
    return best or {"mountpoint": "unknown", "device": "unknown", "filesystem": "unknown"}

def storage_snapshot(paths=None):
    """Group configured paths by device so aliases are never double-counted."""
    paths = paths or DEFAULT_PATHS
    filesystems, path_rows = {}, []
    for label, raw_path in paths.items():
        path = os.path.expanduser(raw_path)
        row = {"label": label, "path": path, "exists": os.path.exists(path)}
        if not row["exists"]:
            row["error"] = "Path does not exist"
            path_rows.append(row)
            continue
        try:
            resolved = os.path.realpath(path)
            st, sv = os.stat(resolved), os.statvfs(resolved)
            unit = sv.f_frsize or sv.f_bsize
            total = int(sv.f_blocks * unit)
            free = int(sv.f_bfree * unit)
            available = int(sv.f_bavail * unit)
            used = max(0, total - free)
            mount = _mount_for(resolved)
            key = str(st.st_dev)
            if key not in filesystems:
                filesystems[key] = {
                    "id": key, "device": mount["device"],
                    "filesystem": mount["filesystem"],
                    "mountpoint": mount["mountpoint"],
                    "total_bytes": total, "used_bytes": used,
                    "free_bytes": free, "available_bytes": available,
                    "used_percent": round(used * 100 / total, 1) if total else 0,
                    "paths": []
                }
            filesystems[key]["paths"].append({"label": label, "path": path})
            row.update({"filesystem_id": key, "resolved_path": resolved,
                        "mountpoint": mount["mountpoint"]})
        except OSError as exc:
            row["error"] = str(exc)
        path_rows.append(row)
    return {
        "ok": True, "filesystems": list(filesystems.values()), "paths": path_rows,
        "notes": [
            "Each filesystem/device is counted once, even when several paths use it.",
            "Available space is what an unprivileged process can normally use; free includes reserved blocks.",
            "The Jellyfin library path is not recursively scanned and symlinks are not counted as another copy."
        ]
    }

def storage_json():
    return json.dumps(storage_snapshot(), separators=(",", ":"))
