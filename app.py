#!/usr/bin/env python3
import os
import csv
import json
import time
import sqlite3
import hashlib
import subprocess
import urllib.request
import urllib.error
import urllib.parse
import logging
import threading
from pathlib import Path
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from contextlib import contextmanager

import tv_review



from storage_viewer import storage_snapshot

BASE = Path(__file__).resolve().parent
CONFIG = json.loads((BASE / "config.json").read_text())
DB = BASE / "data" / "dashboard.sqlite3"
LOG = BASE / "logs" / "dashboard.log"

logging.basicConfig(
    filename=str(LOG),
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

API_KEY = ""
env_file = BASE / "jellyfin.env"
if env_file.exists():
    for line in env_file.read_text().splitlines():
        if line.startswith("JELLYFIN_API_KEY="):
            API_KEY = line.split("=", 1)[1].strip()
            break

LOCK = threading.Lock()
LAST = {"time": None, "data": None, "error": None}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@contextmanager
def db():
    con = sqlite3.connect(DB, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=30000")
    con.execute("PRAGMA foreign_keys=ON")

    try:
        yield con
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()


def init_db():
    with db() as con:
        con.execute("PRAGMA journal_mode=WAL")
        con.executescript("""
        CREATE TABLE IF NOT EXISTS snapshots (
            id INTEGER PRIMARY KEY,
            sampled_at TEXT NOT NULL,
            category TEXT NOT NULL,
            item_key TEXT NOT NULL,
            fingerprint TEXT NOT NULL,
            payload TEXT NOT NULL,
            UNIQUE(sampled_at, category, item_key)
        );

        CREATE INDEX IF NOT EXISTS idx_snapshots_time
        ON snapshots(sampled_at);

        CREATE INDEX IF NOT EXISTS idx_snapshots_item
        ON snapshots(category, item_key, sampled_at);

        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY,
            event_key TEXT NOT NULL UNIQUE,
            first_seen TEXT NOT NULL,
            last_seen TEXT NOT NULL,
            category TEXT NOT NULL,
            severity TEXT NOT NULL,
            message TEXT NOT NULL,
            active INTEGER NOT NULL DEFAULT 1
        );

        CREATE TABLE IF NOT EXISTS acceptance (
            id INTEGER PRIMARY KEY,
            test_id TEXT NOT NULL,
            stage TEXT NOT NULL,
            status TEXT NOT NULL,
            evidence TEXT NOT NULL,
            recorded_at TEXT NOT NULL,
            UNIQUE(test_id, stage)
        );

        CREATE TABLE IF NOT EXISTS metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        """)
        event_columns = {
            row["name"] for row in con.execute("PRAGMA table_info(events)")
        }
        if "acknowledged_at" not in event_columns:
            con.execute("ALTER TABLE events ADD COLUMN acknowledged_at TEXT")
        if "details" not in event_columns:
            con.execute("ALTER TABLE events ADD COLUMN details TEXT")

        con.execute(
            "INSERT OR REPLACE INTO metadata VALUES (?,?)",
            ("schema_version", "2")
        )


def run(args, timeout=8):
    """Fixed argument-list subprocess. No shell interpolation."""
    try:
        p = subprocess.run(
            args,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False
        )
        return {
            "ok": p.returncode == 0,
            "returncode": p.returncode,
            "stdout": p.stdout[-12000:],
            "stderr": p.stderr[-4000:]
        }
    except Exception as e:
        return {"ok": False, "error": str(e)}


def fingerprint(obj):
    raw = json.dumps(obj, sort_keys=True, default=str).encode()
    return hashlib.sha256(raw).hexdigest()


def event(category, severity, message):
    key = fingerprint([category, severity, message])
    stamp = now()
    with db() as con:
        con.execute("""
        INSERT INTO events
        (event_key,first_seen,last_seen,category,severity,message,active)
        VALUES (?,?,?,?,?,?,1)
        ON CONFLICT(event_key) DO UPDATE SET
        last_seen=excluded.last_seen, active=1
        """, (key, stamp, stamp, category, severity, message))


def save_snapshot(category, key, payload, sampled):
    fp = fingerprint(payload)
    changed = False

    with db() as con:
        old = con.execute("""
            SELECT fingerprint FROM snapshots
            WHERE category=? AND item_key=?
            ORDER BY id DESC LIMIT 1
        """, (category, key)).fetchone()

        con.execute("""
        INSERT INTO snapshots
        (sampled_at,category,item_key,fingerprint,payload)
        VALUES (?,?,?,?,?)
        """, (
            sampled,
            category,
            key,
            fp,
            json.dumps(payload, sort_keys=True, default=str)
        ))

        changed = bool(
            old and old["fingerprint"] != fp
        )

    # Important: the snapshot transaction is committed and
    # its connection closed before event() opens another one.
    if changed:
        event(category, "INFO", f"{key}: observed state changed")

def collect_docker():
    result = run([
        "docker", "ps", "--no-trunc",
        "--format",
        "{{.ID}}|{{.Names}}|{{.Image}}|{{.Status}}|{{.Ports}}"
    ])
    containers = []
    if result["ok"]:
        for line in result["stdout"].splitlines():
            parts = line.split("|", 4)
            if len(parts) != 5:
                continue
            item = {
                "id": parts[0],
                "name": parts[1],
                "image": parts[2],
                "status": parts[3],
                "ports": parts[4]
            }
            containers.append(item)
            if "unhealthy" in item["status"].lower():
                event("docker", "WARNING",
                      f"{item['name']} reports unhealthy")
    else:
        event("docker", "ERROR",
              result.get("stderr", result.get("error", "Docker unavailable")))

    return {"ok": result["ok"], "containers": containers,
            "error": result.get("stderr", result.get("error"))}



def collect_storage():
    roots = {
        "source_storage": CONFIG.get("source_root", CONFIG["media_root"]),
        "jellyfin_library": CONFIG.get(
            "jellyfin_library_root",
            str(Path.home() / "Movies")
        )
    }
    result = {}
    for name, root in roots.items():
        result[name] = {
            "root": root,
            "exists": Path(root).exists(),
            "df": run(["df", "-P", "-T", root]),
            "mount": run([
                "findmnt", "-T", root, "-J",
                "-o", "SOURCE,FSTYPE,TARGET,OPTIONS"
            ])
        }
        if not result[name]["exists"]:
            event("storage", "ERROR", f"{name} root does not exist")
        elif not result[name]["df"]["ok"]:
            event("storage", "WARNING",
                  f"Could not read filesystem details for {name}")
    return {"roots": result}


def scan_symlink_root(root_value, limit):
    root = Path(root_value)
    result = {
        "root": str(root),
        "exists": root.exists(),
        "scanned": 0,
        "file_links": 0,
        "directory_links": 0,
        "broken_count": 0,
        "broken": [],
        "links": [],
        "duplicate_targets": [],
        "truncated": False
    }

    if not root.exists():
        return result

    target_counts = {}
    try:
        for current, dirs, files in os.walk(root, followlinks=False):
            directory_links = [
                name for name in dirs
                if (Path(current) / name).is_symlink()
            ]
            candidates = (
                [(name, True) for name in directory_links] +
                [(name, False) for name in files]
            )

            for name, is_directory_link in candidates:
                path = Path(current) / name
                if not path.is_symlink():
                    continue

                if result["scanned"] >= limit:
                    result["truncated"] = True
                    break

                result["scanned"] += 1
                if is_directory_link:
                    result["directory_links"] += 1
                else:
                    result["file_links"] += 1

                try:
                    target = os.readlink(path)
                    exists = path.exists()
                    entry = {
                        "path": str(path),
                        "target": target,
                        "target_exists": exists,
                        "is_directory_link": is_directory_link
                    }

                    if exists:
                        resolved = str(path.resolve(strict=True))
                        target_counts.setdefault(resolved, []).append(
                            str(path)
                        )
                    else:
                        result["broken_count"] += 1
                        if len(result["broken"]) < 200:
                            result["broken"].append(entry)

                    if len(result["links"]) < 200:
                        result["links"].append(entry)

                except OSError as exc:
                    result["broken_count"] += 1
                    if len(result["broken"]) < 200:
                        result["broken"].append({
                            "path": str(path),
                            "error": str(exc)
                        })

            # Do not descend through symlinked directories.
            dirs[:] = [
                name for name in dirs
                if name not in directory_links
            ]

            if result["truncated"]:
                break

    except OSError as exc:
        result["scan_error"] = str(exc)

    result["duplicate_targets"] = [
        {"target": target, "links": paths, "count": len(paths)}
        for target, paths in target_counts.items()
        if len(paths) > 1
    ]

    if result["broken_count"]:
        event(
            "symlinks",
            "WARNING",
            f"{root}: {result['broken_count']} broken symlink(s)"
        )

    if result["truncated"]:
        event(
            "symlinks",
            "WARNING",
            f"{root}: symlink scan reached configured limit {limit}"
        )

    return result


def collect_symlinks():
    limit = int(CONFIG.get("max_symlinks", 10000))
    roots = {
        "source_storage": CONFIG.get(
            "source_root", CONFIG["media_root"]
        ),
        "jellyfin_library": CONFIG.get(
            "jellyfin_library_root",
            str(Path.home() / "Movies")
        )
    }

    reports = {
        name: scan_symlink_root(path, limit)
        for name, path in roots.items()
    }

    return {
        "roots": reports,
        "total_scanned": sum(x["scanned"] for x in reports.values()),
        "total_broken": sum(x["broken_count"] for x in reports.values()),
        "total_duplicates": sum(
            len(x["duplicate_targets"]) for x in reports.values()
        )
    }


def collect_ripper_handoff():
    """Read-only inventory of finished ripper MKVs and their Jellyfin links."""
    source_root = Path(CONFIG.get("source_root", CONFIG["media_root"]))
    finished_value = CONFIG.get(
        "ripper_finished_dir",
        str(source_root / "Ripper" / "DVD" / "finished")
    )
    finished = Path(finished_value)
    library = Path(CONFIG.get(
        "jellyfin_library_root", str(Path.home() / "Movies")
    ))
    file_limit = int(CONFIG.get("max_ripper_files", 20000))
    link_limit = int(CONFIG.get("max_symlinks", 10000))

    result = {
        "finished_root": str(finished),
        "library_root": str(library),
        "finished_root_exists": finished.is_dir(),
        "library_root_exists": library.is_dir(),
        "scanned_files": 0,
        "job_count": 0,
        "linked_count": 0,
        "unlinked_count": 0,
        "directory_covered_count": 0,
        "total_bytes": 0,
        "files": [],
        "truncated": False,
        "link_scan_truncated": False
    }

    if not finished.is_dir():
        result["scan_error"] = "Finished-rips directory does not exist or is not a directory"
        return result
    if not library.is_dir():
        result["scan_error"] = "Jellyfin library directory does not exist or is not a directory"
        return result

    exact_links = {}
    directory_links = []
    links_seen = 0
    walk_errors = []

    def record_walk_error(area):
        def callback(exc):
            walk_errors.append({
                "area": area,
                "path": str(exc.filename or ""),
                "error": str(exc)
            })
        return callback
    try:
        for current, dirs, files in os.walk(library, followlinks=False, onerror=record_walk_error("library")):
            symlink_dirs = [name for name in dirs
                            if (Path(current) / name).is_symlink()]
            for name in symlink_dirs:
                link_path = Path(current) / name
                links_seen += 1
                if links_seen > link_limit:
                    result["link_scan_truncated"] = True
                    break
                try:
                    target = link_path.resolve(strict=True)
                    if target.is_dir():
                        directory_links.append((target, link_path))
                except OSError:
                    pass
            if result["link_scan_truncated"]:
                break

            for name in files:
                link_path = Path(current) / name
                if not link_path.is_symlink():
                    continue
                links_seen += 1
                if links_seen > link_limit:
                    result["link_scan_truncated"] = True
                    break
                try:
                    target = link_path.resolve(strict=True)
                    if target.is_file():
                        exact_links.setdefault(target, []).append(str(link_path))
                except OSError:
                    pass
            if result["link_scan_truncated"]:
                break
    except OSError as exc:
        result["link_scan_error"] = str(exc)

    jobs = set()
    try:
        for current, dirs, files in os.walk(finished, followlinks=False, onerror=record_walk_error("finished-rips")):
            # Finished job folders are ordinary directories; do not traverse
            # any symlinked directory if one happens to exist in the tree.
            dirs[:] = [name for name in dirs
                       if not (Path(current) / name).is_symlink()]
            for name in files:
                path = Path(current) / name
                if path.suffix.lower() != ".mkv" or path.is_symlink():
                    continue
                if result["scanned_files"] >= file_limit:
                    result["truncated"] = True
                    break
                try:
                    stat = path.stat()
                    resolved = path.resolve(strict=True)
                    try:
                        job = str(path.parent.relative_to(finished))
                    except ValueError:
                        job = str(path.parent)
                    jobs.add(job)
                    matches = exact_links.get(resolved, [])
                    covered = []
                    if not matches:
                        for target_dir, link_path in directory_links:
                            try:
                                relative = resolved.relative_to(target_dir)
                                covered.append(str(link_path / relative))
                            except ValueError:
                                continue
                    if matches:
                        status = "LINKED"
                        linked_paths = matches
                        result["linked_count"] += 1
                    elif covered:
                        status = "COVERED BY DIRECTORY LINK"
                        linked_paths = covered
                        result["directory_covered_count"] += 1
                    else:
                        status = "NOT LINKED"
                        linked_paths = []
                        result["unlinked_count"] += 1

                    result["files"].append({
                        "job": job,
                        "name": path.name,
                        "path": str(path),
                        "size_bytes": stat.st_size,
                        "modified": datetime.fromtimestamp(
                            stat.st_mtime, timezone.utc
                        ).isoformat(timespec="seconds"),
                        "status": status,
                        "jellyfin_paths": linked_paths[:10]
                    })
                    result["scanned_files"] += 1
                    result["total_bytes"] += stat.st_size
                except OSError as exc:
                    result.setdefault("file_errors", []).append(
                        {"path": str(path), "error": str(exc)}
                    )
            if result["truncated"]:
                break
    except OSError as exc:
        result["scan_error"] = str(exc)

    result["job_count"] = len(jobs)
    if walk_errors:
        result["walk_errors"] = walk_errors
    result["files"].sort(key=lambda item: item["modified"], reverse=True)
    result["display_limit"] = 300
    if result["truncated"]:
        event("ripper_handoff", "WARNING",
              f"Finished-rips inventory reached configured file limit {file_limit}")
    if result["unlinked_count"]:
        event("ripper_handoff", "WARNING",
              f"{result['unlinked_count']} finished MKV file(s) have no Jellyfin symlink match")
    return result


def collect_ripper():
    directory = Path(CONFIG["ripper_log_dir"])
    candidates = []
    if directory.exists():
        for p in directory.rglob("*"):
            if p.is_file() and p.suffix.lower() in (
                ".log", ".txt", ".out"
            ):
                try:
                    candidates.append((p.stat().st_mtime, p))
                except OSError:
                    pass

    candidates.sort(reverse=True)
    if not candidates:
        return {
            "log_found": False,
            "directory": str(directory),
            "message": "No matching log file found; path may need adjustment."
        }

    path = candidates[0][1]
    try:
        size = path.stat().st_size
        max_bytes = int(CONFIG["max_log_bytes"])
        with path.open("rb") as f:
            if size > max_bytes:
                f.seek(-max_bytes, os.SEEK_END)
            raw = f.read(max_bytes).decode("utf-8", "replace")

        # Do not retain arbitrary full logs or environment values.
        lines = raw.splitlines()[-250:]
        keywords = (
            "error", "failed", "exception", "chown",
            "finished", "move", "complete", "warning"
        )
        matches = [
            line[-500:] for line in lines
            if any(k in line.lower() for k in keywords)
        ][-60:]

        chown_errors = sum("chown" in x.lower() and
                           ("error" in x.lower() or
                            "operation not permitted" in x.lower())
                           for x in matches)
        if chown_errors:
            event("ripper", "WARNING",
                  f"Ripper log contains {chown_errors} ownership error(s)")

        return {
            "log_found": True,
            "path": str(path),
            "modified": datetime.fromtimestamp(
                path.stat().st_mtime, timezone.utc
            ).isoformat(),
            "bytes": size,
            "matched_lines": matches,
            "ownership_errors": chown_errors
        }
    except Exception as e:
        event("ripper", "ERROR", f"Log read failed: {e}")
        return {"log_found": True, "error": str(e)}


def _makemkv_integer(value):
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def _makemkv_host_folder(output_uri):
    """Translate the ripper container's /out path to the configured host root."""
    try:
        parsed = urllib.parse.urlparse(output_uri)
        container_path = urllib.parse.unquote(parsed.path)
        if container_path.startswith("/out/"):
            relative = container_path[len("/out/"):]
            return str(Path(CONFIG.get("source_root", CONFIG["media_root"])) / relative)
        return container_path or None
    except Exception:
        return None


def scan_makemkv_failures():
    """
    Read the newest MakeMKV log and persist terminal partial-rip failures.

    The scanner is read-only. It tolerates NUL bytes, quoted CSV fields,
    incomplete final writes, and repeated scans. Alert acknowledgment is
    stored separately and is never cleared by a subsequent scan.
    """
    directory = Path(CONFIG.get("ripper_log_dir", ""))
    if not directory.is_dir():
        return {"ok": False, "reason": "Ripper log directory unavailable"}

    candidates = []
    try:
        for candidate in directory.rglob("*"):
            if candidate.is_file() and candidate.suffix.lower() in (
                ".log", ".txt", ".out"
            ):
                try:
                    candidates.append((candidate.stat().st_mtime, candidate))
                except OSError:
                    continue
    except OSError as exc:
        return {"ok": False, "reason": str(exc)}

    if not candidates:
        return {"ok": True, "scanned": False, "reason": "No ripper log found"}

    candidates.sort(key=lambda item: item[0], reverse=True)
    path = candidates[0][1]
    max_bytes = max(
        1024, int(CONFIG.get("makemkv_alert_scan_bytes", 25 * 1024 * 1024))
    )

    try:
        size = path.stat().st_size
        with path.open("rb") as source:
            if size > max_bytes:
                source.seek(-max_bytes, os.SEEK_END)
            raw = source.read(max_bytes)
        truncated = size > max_bytes

        # If the read began mid-record, discard the partial first line.
        if truncated and b"\n" in raw:
            raw = raw.split(b"\n", 1)[1]

        text = raw.decode("utf-8", "replace").replace("\x00", "")
        lines = text.splitlines()
        # A final line without a newline may still be being written.
        if raw and not raw.endswith((b"\n", b"\r")) and lines:
            lines = lines[:-1]

        current_job = None
        alerts_recorded = 0

        for line in lines:
            if not line.startswith("MSG:"):
                continue
            try:
                fields = next(csv.reader([line]))
            except (csv.Error, StopIteration):
                continue
            if not fields:
                continue

            code = fields[0].split(":", 1)[-1].strip()
            if code == "5014":
                # MakeMKV "Saving N titles" record. The output URI identifies
                # the rip job and is stable across its terminal status lines.
                output_uri = fields[6].strip() if len(fields) > 6 else ""
                expected = _makemkv_integer(fields[5]) if len(fields) > 5 else None
                current_job = {
                    "output_uri": output_uri,
                    "expected_titles": expected,
                    "started_record": line[-2000:]
                }
                continue

            if code in ("5004", "5037"):
                saved = _makemkv_integer(fields[-2]) if len(fields) >= 2 else None
                failed = _makemkv_integer(fields[-1]) if fields else None

                if current_job and failed is not None and failed > 0:
                    output_uri = current_job.get("output_uri") or "unknown-output"
                    host_folder = _makemkv_host_folder(output_uri)
                    folder_name = Path(host_folder).name if host_folder else output_uri
                    expected = current_job.get("expected_titles")
                    details = {
                        "output_uri": output_uri,
                        "host_folder": host_folder,
                        "expected_titles": expected,
                        "saved_titles": saved,
                        "failed_titles": failed,
                        "log_file": str(path),
                        "log_record": line[-2000:],
                        "started_record": current_job.get("started_record")
                    }
                    message = (
                        "DISC RIP FAILED — REVIEW REQUIRED: "
                        f"{folder_name}; {saved if saved is not None else 'unknown'} "
                        f"title(s) saved, {failed} failed"
                    )
                    event_key = "makemkv:" + fingerprint([
                        output_uri, expected, saved, failed
                    ])
                    stamp = now()
                    with db() as con:
                        con.execute("""
                            INSERT INTO events
                            (event_key,first_seen,last_seen,category,severity,
                             message,active,details)
                            VALUES (?,?,?,?,?,?,1,?)
                            ON CONFLICT(event_key) DO UPDATE SET
                                last_seen=excluded.last_seen,
                                message=excluded.message,
                                details=excluded.details
                        """, (
                            event_key, stamp, stamp, "rip_failure", "CRITICAL",
                            message, json.dumps(details, sort_keys=True)
                        ))
                    alerts_recorded += 1

                if code == "5037":
                    current_job = None
                continue

            if code in ("5005", "5036"):
                current_job = None

        return {
            "ok": True,
            "scanned": True,
            "log_file": str(path),
            "log_bytes": size,
            "scan_truncated": truncated,
            "alerts_observed": alerts_recorded
        }
    except Exception as exc:
        logging.exception("MakeMKV failure scan failed")
        return {"ok": False, "reason": str(exc)}


def get_rip_alerts():
    with db() as con:
        rows = con.execute("""
            SELECT event_key,first_seen,last_seen,severity,message,
                   active,details,acknowledged_at
            FROM events
            WHERE category='rip_failure'
            ORDER BY first_seen DESC
            LIMIT 100
        """).fetchall()

    pending = []
    acknowledged = []
    for row in rows:
        item = dict(row)
        try:
            item["details"] = json.loads(item["details"]) if item["details"] else {}
        except (TypeError, ValueError):
            item["details"] = {}
        if item["acknowledged_at"]:
            acknowledged.append(item)
        elif item["active"]:
            pending.append(item)
    return {"pending": pending, "acknowledged": acknowledged}


def acknowledge_rip_alert(event_key):
    if not event_key.startswith("makemkv:") or len(event_key) > 100:
        raise ValueError("Invalid MakeMKV alert key")
    with db() as con:
        cursor = con.execute("""
            UPDATE events
            SET acknowledged_at=?
            WHERE event_key=? AND category='rip_failure'
              AND acknowledged_at IS NULL
        """, (now(), event_key))
        if cursor.rowcount == 0:
            exists = con.execute(
                "SELECT acknowledged_at FROM events WHERE event_key=? AND category='rip_failure'",
                (event_key,)
            ).fetchone()
            if not exists:
                raise ValueError("MakeMKV alert not found")
    return {"ok": True, "event_key": event_key}


def makemkv_alert_worker():
    interval = max(10, int(CONFIG.get("makemkv_alert_scan_seconds", 30)))
    while True:
        try:
            result = scan_makemkv_failures()
            if not result.get("ok"):
                logging.warning("MakeMKV alert scan: %s", result.get("reason"))
        except Exception:
            logging.exception("Unexpected MakeMKV alert scanner failure")
        time.sleep(interval)


def http_get(url, headers=None, timeout=5):
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            body = response.read(2_000_000)
            return {
                "ok": True,
                "status": response.status,
                "body": body.decode("utf-8", "replace")
            }
    except urllib.error.HTTPError as e:
        return {"ok": False, "status": e.code, "error": str(e)}
    except Exception as e:
        return {"ok": False, "error": str(e)}


def collect_jellyfin():
    base = CONFIG["jellyfin_url"].rstrip("/")
    public = http_get(base + "/System/Info/Public")
    result = {"public": public, "authenticated": None}

    if public["ok"]:
        try:
            info = json.loads(public["body"])
            result["public_info"] = {
                "server_name": info.get("ServerName"),
                "version": info.get("Version"),
                "id_present": bool(info.get("Id"))
            }
        except Exception:
            result["public_info"] = {"parse_error": True}
    else:
        event("jellyfin", "WARNING",
              "Jellyfin public information endpoint unavailable")

    if API_KEY:
        headers = {
            "Authorization": (
                'MediaBrowser Token="' + API_KEY +
                '", Client="MediaPipelineDashboard", '
                'Device="radmanmovie", '
                'DeviceId="radmanmovie-dashboard", Version="1.0"'
            )
        }
        # Read-only GET. No refresh, scan, or POST operations.
        users = http_get(base + "/Users", headers)
        result["authenticated"] = {
            "ok": users["ok"],
            "status": users.get("status"),
            "error": users.get("error")
        }
        if users["ok"]:
            try:
                result["users_count"] = len(json.loads(users["body"]))
            except Exception:
                result["users_count"] = None
    else:
        result["authenticated"] = {
            "ok": False,
            "message": "No API key configured; public endpoint only."
        }

    return result



def collect_tmm():
    data_dir = Path(CONFIG["tmm_data_dir"])
    config_dir = Path(CONFIG.get(
        "tmm_config_dir",
        data_dir / "data"
    ))
    compose = Path(CONFIG["tmm_compose"])

    result = {
        "compose_exists": compose.exists(),
        "data_directory_exists": data_dir.exists(),
        "config_directory": str(config_dir),
        "config_directory_exists": config_dir.exists(),
        "version": None,
        "http_server_enabled": None,
        "http_server_port": None,
        "api_key_configured": False,
        "movie_sources": [],
        "tv_sources": [],
        "skip_folders": {},
        "skip_folders_with_nomedia": {},
        "configuration_files": [],
        "database_files": [],
        "mounts": CONFIG.get("tmm_container_mounts", []),
        "integration": "READ-ONLY CONFIGURATION INSPECTION"
    }

    if not config_dir.exists():
        result["inspection_error"] = "TMM config directory not found"
        return result

    def read_json(name):
        path = config_dir / name
        if not path.is_file():
            return {}
        result["configuration_files"].append(name)
        try:
            return json.loads(path.read_text())
        except Exception as exc:
            result.setdefault("parse_errors", []).append(
                f"{name}: {exc}"
            )
            return {}

    tmm = read_json("tmm.json")
    movies = read_json("movies.json")
    tv = read_json("tvShows.json")

    result["version"] = tmm.get("version")
    result["http_server_enabled"] = tmm.get("enableHttpServer")
    result["http_server_port"] = tmm.get("httpServerPort")
    result["api_key_configured"] = bool(tmm.get("httpApiKey"))

    result["movie_sources"] = movies.get("movieDataSource", [])
    result["tv_sources"] = tv.get("tvShowDataSource", [])

    result["skip_folders"] = {
        "movies": movies.get("skipFolder", []),
        "tv": tv.get("skipFolder", [])
    }
    result["skip_folders_with_nomedia"] = {
        "movies": movies.get("skipFoldersWithNomedia"),
        "tv": tv.get("skipFoldersWithNomedia")
    }

    # Translate configured container paths to their host mount roots.
    mounts = result["mounts"]
    mappings = []
    for container_path in (
        result["movie_sources"] + result["tv_sources"]
    ):
        mapped = None
        for mount in mounts:
            destination = mount["destination"].rstrip("/")
            if (container_path == destination or
                    container_path.startswith(destination + "/")):
                suffix = container_path[len(destination):].lstrip("/")
                mapped = str(Path(mount["source"]) / suffix)
                break
        mappings.append({
            "container_path": container_path,
            "host_path": mapped,
            "host_path_exists": (
                Path(mapped).exists() if mapped else None
            )
        })
    result["source_path_mappings"] = mappings

    # Report DB filenames and sizes only. Do not query live TMM databases.
    for name in ("movies.db", "tmm.db", "tvshows.db"):
        path = config_dir / name
        if path.is_file():
            try:
                stat = path.stat()
                result["database_files"].append({
                    "name": name,
                    "bytes": stat.st_size,
                    "modified": datetime.fromtimestamp(
                        stat.st_mtime, timezone.utc
                    ).isoformat()
                })
            except OSError:
                result["database_files"].append({"name": name})

    result["configuration_files"].sort()
    result["note"] = (
        "TMM HTTP server is not called. API key value is never returned. "
        "Live TMM databases are not queried or modified."
    )
    return result


def collect():
    sampled = now()
    data = {
        "sampled_at": sampled,
        "host": {
            "hostname": os.uname().nodename,
            "user": os.getuid(),
            "python": os.sys.version.split()[0]
        },
        "docker": collect_docker(),
        "storage": collect_storage(),
        "ripper": collect_ripper(),
        "ripper_handoff": collect_ripper_handoff(),
        "symlinks": collect_symlinks(),
        "jellyfin": collect_jellyfin(),
        "tmm": collect_tmm()
    }

    for category in (
        "docker", "storage", "ripper", "ripper_handoff",
        "symlinks", "jellyfin", "tmm"
    ):
        save_snapshot(category, "current", data[category], sampled)

    with db() as con:
        cutoff = (
            datetime.now(timezone.utc) -
            timedelta(days=int(CONFIG["history_days"]))
        ).isoformat()
        con.execute(
            "DELETE FROM snapshots WHERE sampled_at < ?", (cutoff,)
        )
        con.execute("""
            DELETE FROM events
            WHERE last_seen < ?
              AND NOT (
                  category='rip_failure'
                  AND active=1
                  AND acknowledged_at IS NULL
              )
        """, (cutoff,))

    return data

def get_history():
    with db() as con:
        rows = con.execute("""
            SELECT category,item_key,sampled_at,fingerprint,payload
            FROM snapshots
            ORDER BY id DESC LIMIT 150
        """).fetchall()
        events = con.execute("""
            SELECT first_seen,last_seen,category,severity,message,active,
                   acknowledged_at
            FROM events ORDER BY id DESC LIMIT 100
        """).fetchall()
        counts = con.execute("""
            SELECT category,COUNT(*) AS samples
            FROM snapshots GROUP BY category
        """).fetchall()
    return {
        "snapshots": [dict(r) for r in rows],
        "events": [dict(r) for r in events],
        "counts": [dict(r) for r in counts]
    }


def save_acceptance(test_id, stage, status, evidence):
    allowed = {"NOT TESTED", "PASS", "FAIL", "HOLD"}
    if status not in allowed:
        raise ValueError("Invalid status")
    with db() as con:
        con.execute("""
        INSERT INTO acceptance
        (test_id,stage,status,evidence,recorded_at)
        VALUES (?,?,?,?,?)
        ON CONFLICT(test_id,stage) DO UPDATE SET
        status=excluded.status,
        evidence=excluded.evidence,
        recorded_at=excluded.recorded_at
        """, (test_id, stage, status, evidence[:2000], now()))


def get_acceptance():
    with db() as con:
        rows = con.execute("""
            SELECT test_id,stage,status,evidence,recorded_at
            FROM acceptance ORDER BY test_id, id
        """).fetchall()
    return [dict(r) for r in rows]



def action_center_status():
    service = run(["systemctl", "--user", "is-active", "postrip-controller.service"], timeout=5)
    active = service.get("stdout", "").strip() if service.get("ok") else "inactive"
    controller_log = Path.home() / "postrip" / "rip_controller.log"
    recovery_log = Path.home() / "postrip" / "action-center-recovery.log"
    state_path = Path.home() / "postrip" / "rip_controller_state.json"
    state_summary = {"discs": 0, "pending_review": 0, "imported": 0,
                     "last_successful_import": None, "pending_items": []}
    try:
        state = json.loads(state_path.read_text())
        discs = state.get("discs", {})
        state_summary["discs"] = len(discs)
        state_summary["pending_review"] = sum(1 for x in discs.values() if x.get("status") == "pending_review")
        state_summary["imported"] = sum(1 for x in discs.values() if x.get("status") == "imported")
        successful = []
        for folder_key, disc in discs.items():
            for item in disc.get("imports", []):
                if item.get("success"):
                    successful.append(item.get("created_at") or disc.get("updated_at"))
            for item in disc.get("pending_features", []):
                state_summary["pending_items"].append({
                    "folder": disc.get("folder", folder_key),
                    "filename": item.get("filename", "unknown"),
                    "reason": item.get("reason", "Needs review")
                })
        state_summary["last_successful_import"] = max((x for x in successful if x), default=None)
        state_summary["pending_items"] = state_summary["pending_items"][:50]
    except Exception as exc:
        state_summary["error"] = str(exc)
    def tail(path):
        try: return path.read_text(errors="replace").splitlines()[-25:]
        except Exception: return []
    handoff = (LAST.get("data") or {}).get("ripper_handoff", {})
    return {"controller_service": active, "controller_log": str(controller_log),
            "controller_log_mtime": controller_log.stat().st_mtime if controller_log.exists() else None,
            "controller_tail": tail(controller_log), "recovery_tail": tail(recovery_log),
            "handoff": {"scanned": handoff.get("scanned_files"),
                        "not_linked": handoff.get("unlinked_count"),
                        "linked": handoff.get("linked_count"),
                        "directory_covered": handoff.get("directory_covered_count")},
            "state": state_summary}


def action_center_control(action):
    allowed = {"start", "stop", "restart"}
    if action in allowed:
        result = run(["systemctl", "--user", action, "postrip-controller.service"], timeout=30)
        event("action_center", "INFO" if result.get("ok") else "ERROR",
              f"Controller {action}: {result.get('stdout', result.get('stderr', result.get('error', '')))}")
        return {"ok": result.get("ok", False), "action": action, "result": result}
    if action == "recover":
        helper = Path.home() / "postrip" / "action_center_recovery.py"
        log_path = Path.home() / "postrip" / "action-center-recovery.log"
        with log_path.open("a", encoding="utf-8") as out:
            proc = subprocess.Popen([os.sys.executable, str(helper), "--apply"],
                stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
                start_new_session=True, close_fds=True)
        event("action_center", "WARNING", f"Bulk recovery launched; PID {proc.pid}")
        return {"ok": True, "action": action, "pid": proc.pid}
    if action == "refresh":
        base = CONFIG["jellyfin_url"].rstrip("/")
        if not API_KEY: return {"ok": False, "error": "Jellyfin API key is not configured"}
        req = urllib.request.Request(base + "/Library/Refresh", data=b"", method="POST",
            headers={"Authorization": 'MediaBrowser Token="' + API_KEY + '"'})
        try:
            with urllib.request.urlopen(req, timeout=15) as response:
                event("action_center", "INFO", f"Jellyfin library refresh requested: HTTP {response.status}")
                return {"ok": True, "action": action, "status": response.status}
        except Exception as exc:
            event("action_center", "ERROR", f"Jellyfin refresh failed: {exc}")
            return {"ok": False, "error": str(exc)}
    raise ValueError("Unsupported action")


HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Media Pipeline Action Center</title>
<style>
:root{color-scheme:dark;font-family:system-ui,sans-serif;
--bg:#101722;--panel:#1a2635;--line:#34465c;
--text:#e8eef5;--muted:#9eafc2;--green:#70d6a0;
--yellow:#f2c66d;--red:#ff8585;--blue:#82b9f4}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text)}
header{padding:20px 24px;background:#172333;border-bottom:1px solid var(--line)}
h1{font-size:23px;margin:0 0 5px}
small,.muted{color:var(--muted)}
main{padding:20px;max-width:1500px;margin:auto}
nav{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:16px}
button,select,input{background:#25364a;color:var(--text);
border:1px solid var(--line);padding:9px 12px;border-radius:6px}
button{cursor:pointer}
button:hover{border-color:var(--blue)}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:12px}
.card{background:var(--panel);border:1px solid var(--line);
border-radius:9px;padding:15px;margin-bottom:12px;min-width:0}
.card h3{margin:0 0 12px;font-size:15px}
.value{font-size:20px;font-weight:650}
.good{color:var(--green)}.warn{color:var(--yellow)}
.bad{color:var(--red)}.blue{color:var(--blue)}
.rip-alert{border:1px solid var(--red);background:#3a2026;border-radius:8px;padding:13px;margin:10px 0}
.rip-alert h4{color:var(--red);margin:0 0 8px;font-size:15px}
.rip-alert p{margin:5px 0}
.rip-alert button{margin-top:8px}
pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#111c29;
padding:12px;border-radius:6px;color:#d7e2ee;max-height:420px;overflow:auto}
table{width:100%;border-collapse:collapse;font-size:13px}
td,th{text-align:left;padding:8px;border-bottom:1px solid var(--line);
vertical-align:top;overflow-wrap:anywhere}
th{color:var(--muted)}
section{display:none}section.active{display:block}
input{width:100%;margin:4px 0 10px}
label{display:block;color:var(--muted);font-size:13px}
.stage{display:grid;grid-template-columns:190px 140px 1fr;gap:10px;
padding:10px 0;border-bottom:1px solid var(--line);align-items:center}
@media(max-width:650px){.stage{grid-template-columns:1fr}}
.tv-episode{border:1px solid var(--line);border-radius:8px;padding:14px;margin:14px 0;background:#142131}
.tv-file{border:1px solid var(--line);border-radius:6px;padding:10px;margin:8px 0;min-width:0}
.tv-file video{width:100%;max-width:640px;display:block;margin-top:10px;background:#000}
.tv-file select{max-width:100%;width:auto}
.tv-meta{font-size:12px;color:var(--muted);overflow-wrap:anywhere}
.tv-streams{margin:6px 0 0 18px;padding:0;font-size:12px;color:var(--muted)}
.tv-episode{border:1px solid var(--line);border-radius:8px;padding:14px;margin:14px 0;background:#142131}
.tv-file{border:1px solid var(--line);border-radius:6px;padding:10px;margin:8px 0;min-width:0}
.tv-file video{width:100%;max-width:640px;display:block;margin-top:10px;background:#000}
.tv-file select{max-width:100%;width:auto}
.tv-meta{font-size:12px;color:var(--muted);overflow-wrap:anywhere}
.tv-streams{margin:6px 0 0 18px;padding:0;font-size:12px;color:var(--muted)}
.tv-episode{border:1px solid var(--line);border-radius:8px;padding:14px;margin:14px 0;background:#142131}
.tv-file{border:1px solid var(--line);border-radius:6px;padding:10px;margin:8px 0;min-width:0}
.tv-file video{width:100%;max-width:640px;display:block;margin-top:10px;background:#000}
.tv-file select{max-width:100%;width:auto}
.tv-meta{font-size:12px;color:var(--muted);overflow-wrap:anywhere}
.tv-streams{margin:6px 0 0 18px;padding:0;font-size:12px;color:var(--muted)}
</style>
</head>
<body>
<header>
<h1>Media Pipeline Action Center</h1>
<small>Read-only monitoring · Local network · No media modifications</small>
</header>
<main>
<nav>
<button onclick="tab('overview')">Overview</button>
<button onclick="tab('pipeline')">Pipeline Test</button>
<button onclick="tab('handoff')">Ripper → Jellyfin</button>
<button onclick="tab('services')">Services</button>
<button onclick="tab('storage')">Storage & Library</button>
<button onclick="tab('history')">History & Deltas</button>
<button onclick="tab('tmm')">TMM Inspection</button>

<button onclick="tab('action')">Action Center</button>
<button onclick="tab('tvreview')">TV Review</button>


</nav>
<div class="card">
<button onclick="refresh()">Collect now</button>
<span id="last" class="muted">Waiting for first collection</span>
<span id="error" class="bad"></span>
</div>

<section id="overview" class="active">
<div class="grid" id="summary"></div>
<div class="card"><h3>Current pipeline observations</h3>
<p class="muted">These are independent observations. A file existing does not prove
that identification, linking, or Jellyfin indexing succeeded.</p>
<div id="pipelineSummary"></div></div>
</section>

<section id="handoff">
<div class="grid" id="handoffSummary"></div>
<div class="card"><h3>Finished Rips → Jellyfin Library</h3>
<p class="muted">Read-only file inventory. A match means the finished MKV resolves to a Jellyfin file symlink, or is inside a linked directory. It does not prove Jellyfin has indexed or identified the title.</p>
<div id="handoffData"></div></div>
</section>

<section id="pipeline">
<div class="card">
<h3>One-disc acceptance test</h3>
<p class="muted">Use a test disc. This checklist records observations only.
It does not create, move, rename, link, scan, or delete media.</p>
<label>Test ID</label><input id="testid" value="DISC-TEST-001">
<div id="stages"></div>
<button onclick="loadStages()">Reload test</button>
</div>
</section>

<section id="services"><div id="serviceCards"></div></section>
<section id="storage"><div id="storageCards"></div>
<div class="card" id="storage-viewer-card">
  <div style="display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap">
    <div>
      <h3 style="margin:0">Disk capacity</h3>
      <small>Live filesystem capacity · read-only</small>
    </div>
    <button type="button" onclick="loadStorage()">Refresh storage</button>
  </div>
  <div id="storage-viewer-status" class="muted" style="margin-top:10px">Loading…</div>
  <div id="storage-viewer-results" style="margin-top:12px"></div>
  <div id="storage-viewer-notes" class="muted" style="margin-top:12px"></div>
</div></section>
<section id="history">
<div class="card"><h3>Observed changes and history</h3><div id="historyData"></div></div>
</section>
<section id="tmm"><div id="tmmData"></div></section>

<section id="tvreview">
<div class="card">
<h3>TV Candidate Review — The Wingfeather Saga, Season 1</h3>
<p class="muted">Twelve source MKVs are presented as six provisional pairs.
Choose which file is the regular episode in each row. The other file becomes
the commentary version. Nothing is imported until you approve the complete season.</p>
<p class="warn">The proposed pairings are not verified identifications. Preview both
files and make the role selection yourself.</p>
<div id="tvReviewStatus">Loading candidate files…</div>
<div id="tvReviewRows"></div>
<div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-top:16px">
<button id="tvImportButton" onclick="approveTvSeason()" disabled>Approve &amp; Import Season</button>
<button onclick="loadTvReview()">Reload candidate data</button>
</div>
<div id="tvImportResult" style="margin-top:12px"></div>
</div>
</section>





<section id="action">
<div class="card"><h3>MakeMKV disc-rip failures</h3>
<div id="ripAlerts"><p class="muted">Checking MakeMKV rip history…</p></div>
</div>
<div class="card"><h3>Post-rip controller</h3><div id="actionStatus">Loading controller status…</div>
<div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:12px">
<button onclick="controllerAction('start')">Start</button>
<button onclick="controllerAction('stop')">Stop</button>
<button onclick="controllerAction('restart')">Restart</button>
<button onclick="controllerAction('recover')">Run bulk recovery</button>
<button onclick="controllerAction('refresh')">Refresh Jellyfin</button>
<button onclick="loadActionStatus()">Update status</button></div>
<p class="muted">Recovery reuses the current controller's identification rules, reconciles links that already exist, skips recent/in-progress folders, protects existing destinations, and leaves uncertain titles pending review. Original MKVs are not moved, renamed, copied, or transcoded.</p>
</div>
<div class="card"><h3>Items awaiting review</h3><pre id="reviewQueue">No review items loaded.</pre></div>
<div class="card"><h3>Controller and recovery history</h3><pre id="actionHistory"></pre></div>
</section>
</main>
<script>
let current=null;
const stages=[
["disc_detected","Disc detected"],
["rip_started","Rip started"],
["rip_completed","Rip completed"],
["identified","Title identified in TMM"],
["source_verified","Source file verified"],
["symlink_created","Jellyfin symlink verified"],
["jellyfin_indexed","Jellyfin indexed title"]
];
function esc(s){return String(s??"").replace(/[&<>"']/g,
c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));}
function tab(id){
document.querySelectorAll("section").forEach(x=>x.classList.remove("active"));
document.getElementById(id).classList.add("active");
}
async function api(path,opts={}){
let r=await fetch(path,opts);if(!r.ok)throw Error(await r.text());return r.json();
}
function card(title,value,detail="",cls=""){
return `<div class="card"><h3>${esc(title)}</h3>
<div class="value ${cls}">${esc(value)}</div><small>${esc(detail)}</small></div>`;
}

function storageBytes(n){
    if(n===null||n===undefined)return "—";
    const units=["B","KB","MB","GB","TB","PB"];
    let v=Number(n),i=0;
    while(v>=1024&&i<units.length-1){v/=1024;i++;}
    return `${v.toFixed(i>=3?2:1)} ${units[i]}`;
}

async function loadStorage(){
    const status=document.getElementById("storage-viewer-status");
    const results=document.getElementById("storage-viewer-results");
    const notes=document.getElementById("storage-viewer-notes");
    if(!status||!results)return;

    status.textContent="Reading filesystem capacity…";

    try{
        const d=await api("/api/storage");

        if(!d.ok)throw Error(d.error||"Storage query failed");

        results.innerHTML=(d.filesystems||[]).map(fs=>{
            const pct=Math.max(0,Math.min(100,Number(fs.used_percent||0)));

            const paths=(fs.paths||[]).map(p=>
                `<div class="muted">${esc(p.label)}: <code>${esc(p.path)}</code></div>`
            ).join("");

            return `
            <div class="card" style="margin:10px 0">
                <div style="display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap">
                    <strong>${esc(fs.mountpoint)} · ${esc(fs.filesystem)}</strong>
                    <strong>${pct.toFixed(1)}% used</strong>
                </div>

                <div style="height:12px;background:var(--panel-2,#8883);border-radius:99px;overflow:hidden;margin:10px 0">
                    <div style="height:100%;width:${pct}%;background:${pct>=90?"#c65a52":pct>=80?"#c49a42":"#4d9b78"}"></div>
                </div>

                <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(135px,1fr));gap:8px">
                    <div><small>Total</small><br><strong>${storageBytes(fs.total_bytes)}</strong></div>
                    <div><small>Used</small><br><strong>${storageBytes(fs.used_bytes)}</strong></div>
                    <div><small>Free</small><br><strong>${storageBytes(fs.free_bytes)}</strong></div>
                    <div><small>Available to user</small><br><strong>${storageBytes(fs.available_bytes)}</strong></div>
                </div>

                <small>Device: ${esc(fs.device)}</small>
                ${paths}
            </div>`;
        }).join("") || "No filesystem information returned.";

        notes.textContent=(d.notes||[]).join(" ");

        const failed=(d.paths||[]).filter(x=>x.error);

        status.textContent=`Updated ${new Date().toLocaleTimeString()}`+
            (failed.length?` · ${failed.length} path(s) unavailable`:"");

    }catch(e){
        status.textContent="Could not load storage: "+e.message;
    }
}

async function refresh(){
document.getElementById("error").textContent="";
try{
current=await api("/api/collect",{method:"POST"});
render();await loadHistory();await loadStages();
}catch(e){document.getElementById("error").textContent=" "+e.message;}
}

function render(){
let d=current;
document.getElementById("last").textContent="Last collected: "+d.sampled_at;

let containers=d.docker.containers||[];
let running=containers.filter(x=>/up/i.test(x.status)).length;
let roots=d.symlinks.roots||{};
let lib=roots.jellyfin_library||{};
let src=roots.source_storage||{};
let broken=d.symlinks.total_broken||0;

document.getElementById("summary").innerHTML=
card("Docker containers",running+" / "+containers.length,
     "Observed running containers",d.docker.ok?"good":"bad")+
card("Jellyfin library links",lib.scanned??0,
     (lib.broken_count??0)+" broken",
     (lib.broken_count??0)?"bad":"good")+
card("Source-storage links",src.scanned??0,
     (src.broken_count??0)+" broken",
     (src.broken_count??0)?"bad":"good")+
card("Jellyfin",d.jellyfin.public_info?.version||"Unavailable",
     d.jellyfin.public?.status||d.jellyfin.public?.error,
     d.jellyfin.public?.ok?"good":"bad")+
card("Ripper log",d.ripper.log_found?"Found":"Not found",
     d.ripper.path||d.ripper.message,
     d.ripper.log_found?"good":"warn")+
card("Finished MKVs",d.ripper_handoff.scanned_files??"Unavailable",
     (d.ripper_handoff.unlinked_count??0)+" not linked",
     (d.ripper_handoff.unlinked_count??0)?"warn":"good");

document.getElementById("pipelineSummary").innerHTML=
"<pre>"+esc(JSON.stringify({
docker_available:d.docker.ok,
ripper_log_found:d.ripper.log_found,
source_storage:src,
jellyfin_library:lib,
jellyfin_public_endpoint:d.jellyfin.public?.ok,
tmm_version:d.tmm.version,
tmm_http_server_enabled:d.tmm.http_server_enabled,
tmm_api_key_configured:d.tmm.api_key_configured
},null,2))+"</pre>";

document.getElementById("serviceCards").innerHTML=
`<div class="card"><h3>Docker</h3><pre>${esc(JSON.stringify(d.docker,null,2))}</pre></div>`+
`<div class="card"><h3>Ripper</h3><pre>${esc(JSON.stringify(d.ripper,null,2))}</pre></div>`+
`<div class="card"><h3>Jellyfin</h3><pre>${esc(JSON.stringify(d.jellyfin,null,2))}</pre></div>`;

document.getElementById("storageCards").innerHTML=
`<div class="card"><h3>Storage roots</h3><pre>${esc(JSON.stringify(d.storage,null,2))}</pre></div>`+
`<div class="card"><h3>Symlink inspection by root</h3><pre>${esc(JSON.stringify(d.symlinks,null,2))}</pre></div>`;

let rh=d.ripper_handoff||{};
document.getElementById("handoffSummary").innerHTML=
card("Finished-rip jobs",rh.job_count??"—","Folders containing MKV files")+
card("Finished MKVs",rh.scanned_files??"—",(rh.total_bytes?((rh.total_bytes/1073741824).toFixed(2)+" GiB") : "Total file size"))+
card("Linked to Jellyfin",rh.linked_count??"—","Exact file symlink matches","good")+
card("Not linked",rh.unlinked_count??"—","No matching file or directory symlink",(rh.unlinked_count??0)?"warn":"good")+
card("Directory-covered",rh.directory_covered_count??"—","Under a linked directory");
let rows=(rh.files||[]).slice(0,rh.display_limit||300);
document.getElementById("handoffData").innerHTML=
(rh.scan_error?`<p class="bad">${esc(rh.scan_error)}</p>`:"")+ 
(rh.link_scan_error?`<p class="warn">Library link scan: ${esc(rh.link_scan_error)}</p>`:"")+
(rh.walk_errors?.length?`<div class="warn"><strong>Directory scan errors:</strong><ul>${rh.walk_errors.map(e=>`<li>${esc(e.area)}: ${esc(e.path)} — ${esc(e.error)}</li>`).join("")}</ul></div>`:"")+
(rh.file_errors?.length?`<div class="warn"><strong>File inspection errors:</strong><ul>${rh.file_errors.map(e=>`<li>${esc(e.path)} — ${esc(e.error)}</li>`).join("")}</ul></div>`:"")+ 
`<p class="muted">Finished folder: ${esc(rh.finished_root||"")}<br>Library: ${esc(rh.library_root||"")}</p>`+
`<p class="muted">Showing ${rows.length} of ${rh.scanned_files??0} scanned files. Job folders are shown as found; filenames are not interpreted as movie titles.</p>`+
`<div style="overflow-x:auto"><table><thead><tr><th>Modified (UTC)</th><th>Rip job</th><th>MKV file</th><th>Size</th><th>Handoff status</th><th>Jellyfin path</th></tr></thead><tbody>`+
rows.map(x=>`<tr><td>${esc(x.modified)}</td><td>${esc(x.job)}</td><td><code>${esc(x.name)}</code><br><small>${esc(x.path)}</small></td><td>${(x.size_bytes/1073741824).toFixed(2)} GiB</td><td class="${x.status==="LINKED"?"good":x.status==="NOT LINKED"?"warn":"blue"}">${esc(x.status)}</td><td>${(x.jellyfin_paths||[]).map(esc).join("<br>")||"—"}</td></tr>`).join("")+`</tbody></table></div>`+
(rh.truncated?`<p class="warn">Finished-rip scan stopped at its configured file limit.</p>`:"")+
(rh.link_scan_truncated?`<p class="warn">Library symlink scan stopped at its configured link limit; unmatched results may be incomplete.</p>`:"");

document.getElementById("tmmData").innerHTML=
`<div class="card"><h3>TMM configuration inspection</h3><pre>${esc(JSON.stringify(d.tmm,null,2))}</pre></div>`;
}

async function loadHistory(){
let h=await api("/api/history");
document.getElementById("historyData").innerHTML=
"<h4>Recent events</h4><table><tr><th>Last seen</th><th>Category</th><th>Severity</th><th>Message</th><th>Acknowledged</th></tr>"+
h.events.map(x=>`<tr><td>${esc(x.last_seen)}</td><td>${esc(x.category)}</td><td>${esc(x.severity)}</td><td>${esc(x.message)}</td><td>${esc(x.acknowledged_at||"No")}</td></tr>`).join("")+
"</table><h4>Snapshot counts</h4><pre>"+esc(JSON.stringify(h.counts,null,2))+"</pre>";
}
async function loadStages(){
let test=document.getElementById("testid").value||"DISC-TEST-001";
let saved=await api("/api/acceptance?test_id="+encodeURIComponent(test));
let by={};saved.forEach(x=>by[x.stage]=x);
document.getElementById("stages").innerHTML=stages.map(([key,title])=>{
let x=by[key]||{};
return `<div class="stage"><strong>${esc(title)}</strong>
<select id="status-${key}">
${["NOT TESTED","PASS","FAIL","HOLD"].map(s=>`<option ${x.status===s?"selected":""}>${s}</option>`).join("")}
</select>
<div><input id="evidence-${key}" placeholder="Evidence: observation, title, path, timestamp" value="${esc(x.evidence||"")}">
<button onclick="saveStage('${key}')">Record</button></div></div>`;
}).join("");
}
async function saveStage(stage){
let test=document.getElementById("testid").value||"DISC-TEST-001";
let status=document.getElementById("status-"+stage).value;
let evidence=document.getElementById("evidence-"+stage).value;
await api("/api/acceptance",{method:"POST",headers:{"Content-Type":"application/json"},
body:JSON.stringify({test_id:test,stage,status,evidence})});
await loadStages();
}

async function loadRipAlerts(){
 try{
  const data=await api("/api/rip-alerts");
  const target=document.getElementById("ripAlerts");
  const pending=data.pending||[];
  const acknowledged=data.acknowledged||[];
  let html="";
  if(!pending.length){
   html='<p class="good">No unacknowledged MakeMKV disc-rip failures.</p>';
  }else{
   html+=pending.map(item=>{
    const d=item.details||{};
    return `<div class="rip-alert">
      <h4>${esc(item.message)}</h4>
      <p><strong>First detected:</strong> ${esc(item.first_seen)}</p>
      <p><strong>Last observed:</strong> ${esc(item.last_seen)}</p>
      <p><strong>Expected titles:</strong> ${esc(d.expected_titles??"Unknown")} ·
         <strong>Saved:</strong> ${esc(d.saved_titles??"Unknown")} ·
         <strong>Failed:</strong> ${esc(d.failed_titles??"Unknown")}</p>
      <p><strong>Output folder:</strong> <code>${esc(d.host_folder||d.output_uri||"Unknown")}</code></p>
      <p class="muted">Log: ${esc(d.log_file||"Unknown")}</p>
      <button onclick="ackRipAlert('${esc(item.event_key)}')">Acknowledge — keep in history</button>
    </div>`;
   }).join("");
  }
  if(acknowledged.length){
   html+='<details><summary>Previously acknowledged failures ('+acknowledged.length+')</summary>'+
    acknowledged.map(item=>`<p class="muted">${esc(item.acknowledged_at)} — ${esc(item.message)}</p>`).join("")+
    '</details>';
  }
  target.innerHTML=html;
 }catch(e){
  document.getElementById("ripAlerts").innerHTML=
   '<p class="bad">Could not load MakeMKV alerts: '+esc(e.message)+'</p>';
 }
}
async function ackRipAlert(eventKey){
 if(!confirm("Acknowledge this disc-rip failure? The diagnostic record will remain in history."))return;
 try{
  await api("/api/rip-alerts/acknowledge",{
   method:"POST",
   headers:{"Content-Type":"application/json"},
   body:JSON.stringify({event_key:eventKey})
  });
  await loadRipAlerts();
  await loadHistory();
 }catch(e){
  alert("Could not acknowledge alert: "+e.message);
 }
}

async function loadActionStatus(){
 try{let d=await api('/api/action-center/status');
 document.getElementById('actionStatus').innerHTML=
 `<p>Service: <strong>${esc(d.controller_service)}</strong> · Discs tracked: ${esc(d.state.discs)} · Imported: ${esc(d.state.imported)} · Awaiting review: ${esc(d.state.pending_review)}</p>`+
 `<p>Last successful import: ${esc(d.state.last_successful_import||'Not recorded')}</p>`+
 `<p>Handoff inventory: ${esc(d.handoff.not_linked??'—')} files not linked out of ${esc(d.handoff.scanned??'—')} scanned. Short extras and held items may intentionally remain unlinked.</p>`+
 `<p>Review queue: ${esc(d.state.pending_items.length)} item(s) listed (up to 50 shown in state).</p>`+
 `<p class="muted">Controller log: ${esc(d.controller_log)}</p>`;
 document.getElementById('reviewQueue').textContent=JSON.stringify(d.state.pending_items||[],null,2);
 document.getElementById('actionHistory').textContent=(d.recovery_tail||[]).concat(d.controller_tail||[]).join('\n');
 }catch(e){document.getElementById('actionStatus').textContent=e.message;}
}
async function controllerAction(action){
 if(action==='recover' && !confirm('Run bulk recovery now? Existing files and original MKVs will be protected; uncertain titles will remain for review.'))return;
 try{let d=await api('/api/action-center/control',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action})});
 document.getElementById('actionStatus').textContent=JSON.stringify(d);
 setTimeout(loadActionStatus,1500);
 }catch(e){document.getElementById('actionStatus').textContent=e.message;}
}


let tvReviewData=null;
let tvRegularChoices={};

function fmtDuration(seconds){
 if(seconds==null)return "Unknown";
 let n=Math.round(Number(seconds));
 return Math.floor(n/60)+":"+String(n%60).padStart(2,"0");
}
function fmtSize(bytes){
 return bytes==null?"Unknown":(Number(bytes)/1073741824).toFixed(2)+" GiB";
}
function languageName(code){
 return ({eng:"English",por:"Portuguese",spa:"Spanish",dut:"Dutch",
 fre:"French",ita:"Italian",und:"Undetermined"})[code]||code||"Unknown";
}
function streamSummary(file){
 let v=file.video||{};
 let audio=(file.audio||[]).map(a=>
  `${languageName(a.language)} ${a.title||a.channel_layout||""} ${a.default?"(default)":""}`
 ).join("; ");
 let subs=(file.subtitles||[]).map(x=>
  `${languageName(x.language)} ${x.default?"(default)":""}`
 ).join(", ");
 return `<div class="tv-meta">
 <div>Video: ${esc(v.codec||"unknown")} · ${esc(v.width||"?")}×${esc(v.height||"?")} · ${esc(v.frame_rate||"")} fps</div>
 <div>Audio (${(file.audio||[]).length}): ${esc(audio||"None reported")}</div>
 <div>Subtitles (${(file.subtitles||[]).length}): ${esc(subs||"None reported")}</div>
 <div>Chapters: ${esc(file.chapter_count??"unknown")}</div>
 </div>`;
}
function tvFileHtml(ep,file){
 let chosen=tvRegularChoices[ep.episode]||"";
 return `<div class="tv-file">
 <strong>${esc(file.filename)}</strong>
 <div class="tv-meta">${esc(file.duration_hms||fmtDuration(file.duration_seconds))} · ${esc(fmtSize(file.size_bytes))}</div>
 ${streamSummary(file)}
 <label style="margin-top:8px">Regular episode selection</label>
 <select onchange="setTvRegular(${ep.episode},this.value)">
 <option value="">Choose which file is the regular episode…</option>
 ${ep.proposed_pair.map(x=>`<option value="${esc(x.filename)}" ${chosen===x.filename?"selected":""}>${esc(x.filename)}</option>`).join("")}
 </select>
 <button style="margin-left:8px" onclick="previewTvFile(${ep.episode},'${esc(file.filename)}')">Preview this file</button>
 <div id="tv-preview-${ep.episode}-${file.filename.replace(/[^A-Za-z0-9]/g,'_')}"></div>
 </div>`;
}
function setTvRegular(ep,filename){
 if(filename)tvRegularChoices[ep]=filename;
 else delete tvRegularChoices[ep];
 renderTvReview();
}
function renderTvReview(){
 if(!tvReviewData)return;
 let rows=document.getElementById("tvReviewRows");
 rows.innerHTML=tvReviewData.episodes.map(ep=>
 `<div class="tv-episode">
 <h3>Episode ${ep.episode}: ${esc(ep.title)}</h3>
 <p class="tv-meta">Proposed pair only — inspect both files before assigning roles.</p>
 ${ep.proposed_pair.map(file=>tvFileHtml(ep,file)).join("")}
 <p class="muted">Regular episode: <strong>${esc(tvRegularChoices[ep.episode]||"Not selected")}</strong><br>
 Commentary: <strong>${esc(ep.proposed_pair.find(x=>x.filename!==tvRegularChoices[ep.episode])?.filename||"Will be the other file")}</strong></p>
 </div>`
 ).join("");
 let complete=tvReviewData.episodes.length===6 &&
  tvReviewData.episodes.every(ep=>
   ep.proposed_pair.some(f=>f.filename===tvRegularChoices[ep.episode])
  );
 document.getElementById("tvImportButton").disabled=!complete;
 document.getElementById("tvReviewStatus").innerHTML=
 `<p class="good">Candidate loaded: 6 episodes · 12 files · all source files remain untouched.</p>
 <p class="muted">${esc(tvReviewData.source_folder)}</p>`;
}
async function loadTvReview(){
 document.getElementById("tvReviewStatus").textContent="Loading candidate metadata…";
 document.getElementById("tvImportResult").textContent="";
 try{
  tvReviewData=await api("/api/tv-review");
  renderTvReview();
 }catch(e){
  document.getElementById("tvReviewStatus").innerHTML=
   `<p class="bad">${esc(e.message)}</p>`;
  document.getElementById("tvImportButton").disabled=true;
 }
}
async function previewTvFile(ep,filename){
 let id="tv-preview-"+ep+"-"+filename.replace(/[^A-Za-z0-9]/g,"_");
 let target=document.getElementById(id);
 if(!target)return;
 target.innerHTML="<p class='muted'>Generating preview clip…</p>";
 try{
  let url="/api/tv-review/preview?file="+encodeURIComponent(filename);
  target.innerHTML=`<video controls preload="metadata" src="${url}"></video>
   <p class="tv-meta">18-second preview from approximately 25% into the source file. Preview only; original MKV is unchanged.</p>`;
 }catch(e){
  target.innerHTML=`<p class="bad">${esc(e.message)}</p>`;
 }
}
async function approveTvSeason(){
 if(!tvReviewData || tvReviewData.episodes.length!==6)return;
 let assignments=tvReviewData.episodes.map(ep=>({
  episode:ep.episode,regular:tvRegularChoices[ep.episode]
 }));
 if(assignments.some(x=>!x.regular)){
  alert("Choose the regular episode file for all six episodes first.");
  return;
 }
 let summary=assignments.map(x=>{
  let ep=tvReviewData.episodes.find(e=>e.episode===x.episode);
  let other=ep.proposed_pair.find(f=>f.filename!==x.regular).filename;
  return `Episode ${x.episode}: regular ${x.regular}; commentary ${other}`;
 }).join("\n");
 if(!confirm("Approve these twelve symlinks into the Jellyfin library?\n\n"+
  summary+"\n\nOriginal MKVs will not be moved, renamed, copied, or transcoded."))return;

 let button=document.getElementById("tvImportButton");
 button.disabled=true;
 document.getElementById("tvImportResult").textContent="Validating and importing season…";
 try{
  let result=await api("/api/tv-review/import",{
   method:"POST",
   headers:{"Content-Type":"application/json"},
   body:JSON.stringify({disc_id:tvReviewData.disc_id,assignments})
  });
  document.getElementById("tvImportResult").innerHTML=
   `<p class="good">Import committed: ${esc(result.links_created)} symlinks created.</p>
   <p>${esc(result.season_directory)}</p>
   <p>Jellyfin refresh: ${result.refresh?.ok?"requested":"not confirmed"} — ${esc(result.refresh?.error||result.refresh?.status||"")}</p>
   <p class="muted">Manifest: ${esc(result.manifest)}</p>`;
  await loadActionStatus();
  await loadTvReview();
 }catch(e){
  document.getElementById("tvImportResult").innerHTML=`<p class="bad">${esc(e.message)}</p>`;
  button.disabled=false;
 }
}

const originalTab=tab;
tab=function(id){
 originalTab(id);
 if(id==="tvreview" && !tvReviewData)loadTvReview();
};





refresh();
loadActionStatus();
loadRipAlerts();
setInterval(loadActionStatus,10000);
setInterval(loadRipAlerts,10000);
setInterval(refresh,30000);
</script>
</body></html>"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        logging.info("HTTP " + fmt, *args)

    def send_json(self, data, status=200):
        body = json.dumps(data, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length > 10000:
            raise ValueError("Request too large")
        return json.loads(self.rfile.read(length) or b"{}")

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/":
            body = HTML.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy",
                             "default-src 'self' 'unsafe-inline'; "
                             "connect-src 'self'; img-src 'self' data:")
            self.end_headers()
            self.wfile.write(body)
        elif path == "/api/history":
            self.send_json(get_history())
        elif path == "/api/acceptance":
            self.send_json(get_acceptance())
        elif path == "/api/health":
            self.send_json({"ok": True, "time": now()})
        elif path == "/api/storage":
            try:
                self.send_json(storage_snapshot())
            except Exception as exc:
                self.send_json({"ok": False, "error": str(exc)}, 500)
        elif path == "/api/action-center/status":
            self.send_json(action_center_status())
        elif path == "/api/rip-alerts":
            self.send_json(get_rip_alerts())
        elif path == "/api/tv-review":
            try:
                self.send_json(tv_review.review_data(CONFIG))
            except Exception as exc:
                self.send_json({"error": str(exc)}, 400)
        elif path == "/api/tv-review/preview":
            try:
                query = urllib.parse.parse_qs(
                    urllib.parse.urlparse(self.path).query
                )
                filename = query.get("file", [""])[0]
                preview = tv_review.preview_path(CONFIG, filename)
                body = preview.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "video/mp4")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.end_headers()
                self.wfile.write(body)
            except Exception as exc:
                self.send_json({"error": str(exc)}, 400)

        elif path == "/media-identification" or path.startswith("/media-identification/"):
            from pathlib import Path
            import mimetypes

            root = (Path.home() / "media-identification-pilot").resolve()
            relative = path[len("/media-identification/"):]
            if not relative or path.endswith("/"):
                relative = "index.html"

            target = (root / relative).resolve()

            try:
                target.relative_to(root)
                allowed = target.suffix.lower() in (".html", ".jpg")
                if not target.is_file() or not allowed:
                    raise ValueError("Not found")
                body = target.read_bytes()
                content_type = mimetypes.guess_type(str(target))[0] or "application/octet-stream"
                if content_type == "text/html":
                    content_type += "; charset=utf-8"

                self.send_response(200)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.end_headers()
                self.wfile.write(body)
            except (ValueError, OSError):
                self.send_json({"error": "Not found"}, 404)

        else:
            self.send_json({"error": "Not found"}, 404)

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        try:
            if path == "/api/collect":
                with LOCK:
                    data = collect()
                    LAST.update(time=now(), data=data, error=None)
                self.send_json(data)
            elif path == "/api/tv-review/import":
                origin = self.headers.get("Origin", "")
                host = self.headers.get("Host", "")
                if not origin or urllib.parse.urlparse(origin).netloc != host:
                    self.send_json({"error": "Same-origin action request required"}, 403)
                    return
                payload = self.read_json()
                result = tv_review.import_season(CONFIG, payload)
                # Refresh only after all symlinks, manifest, and controller state are committed.
                result["refresh"] = action_center_control("refresh")
                event("tv_review", "INFO",
                      f"TV season import committed: {result['links_created']} symlinks")
                self.send_json(result)

            elif path == "/api/rip-alerts/acknowledge":
                origin = self.headers.get("Origin", "")
                host = self.headers.get("Host", "")
                if not origin or urllib.parse.urlparse(origin).netloc != host:
                    self.send_json({"error": "Same-origin action request required"}, 403)
                    return
                payload = self.read_json()
                event_key = str(payload.get("event_key", ""))
                self.send_json(acknowledge_rip_alert(event_key))
            elif path == "/api/action-center/control":
                origin = self.headers.get("Origin", "")
                host = self.headers.get("Host", "")
                if not origin or urllib.parse.urlparse(origin).netloc != host:
                    self.send_json({"error": "Same-origin action request required"}, 403)
                    return
                payload = self.read_json()
                self.send_json(action_center_control(str(payload.get("action", ""))))
            elif path == "/api/acceptance":
                payload = self.read_json()
                required = ("test_id", "stage", "status", "evidence")
                if any(k not in payload for k in required):
                    raise ValueError("Missing acceptance field")
                valid_stages = {
                    "disc_detected", "rip_started", "rip_completed",
                    "identified", "source_verified",
                    "symlink_created", "jellyfin_indexed"
                }
                if payload["stage"] not in valid_stages:
                    raise ValueError("Invalid stage")
                save_acceptance(
                    str(payload["test_id"])[:80],
                    payload["stage"], payload["status"],
                    str(payload["evidence"])
                )
                self.send_json({"ok": True})
            else:
                self.send_json({"error": "Not found"}, 404)
        except Exception as e:
            logging.exception("Request failed")
            self.send_json({"error": str(e)}, 400)


def main():
    init_db()
    scanner = threading.Thread(
        target=makemkv_alert_worker,
        name="makemkv-alert-scanner",
        daemon=True
    )
    scanner.start()
    server = ThreadingHTTPServer(
        (CONFIG["bind"], int(CONFIG["port"])), Handler
    )
    server.daemon_threads = True
    logging.info("Dashboard listening on %s:%s",
                 CONFIG["bind"], CONFIG["port"])
    print(f"Dashboard: http://{CONFIG['bind']}:{CONFIG['port']}")
    server.serve_forever()


if __name__ == "__main__":
    main()