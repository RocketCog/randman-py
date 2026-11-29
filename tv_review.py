#!/usr/bin/env python3
import os
import json
import hashlib
import threading
import subprocess
from pathlib import Path

DISC_ID = "20261108_203924_THE_WINGFEATHER_SAGA_S1"
SHOW = "The Wingfeather Saga"

EPISODES = [
    ("Leeli & The Sea Dragon Song", "B1_t00.mkv", "A1_t01.mkv"),
    ("A Mysterious Map", "B3_t02.mkv", "A1_t03.mkv"),
    ("The Catacombs Below", "B5_t04.mkv", "A1_t05.mkv"),
    ("Escape to Peet's Castle", "B7_t06.mkv", "A1_t07.mkv"),
    ("Fruit for Zouzab", "B9_t08.mkv", "A1_t09.mkv"),
    ("The Jewels of Anniera", "B11_t10.mkv", "A1_t11.mkv"),
]

IMPORT_LOCK = threading.Lock()


def _paths():
    home = Path.home()
    return (
        home / "postrip" / "rip_controller_state.json",
        home / "postrip-reports",
    )


def _context():
    state_path, _ = _paths()
    state = json.loads(state_path.read_text())
    discs = state.get("discs", {})
    disc = discs.get(DISC_ID)

    if not disc:
        for value in discs.values():
            if str(value.get("folder", "")).endswith(DISC_ID):
                disc = value
                break

    if not disc:
        raise ValueError("Wingfeather candidate was not found in controller state")
    if disc.get("status") != "tv_series_pending":
        raise ValueError("Candidate is not in tv_series_pending status")
    if disc.get("classification") != "tv_series_candidate":
        raise ValueError("Candidate classification is not tv_series_candidate")
    if disc.get("tv_import"):
        raise ValueError("This season has already been imported")

    report_path = Path(disc["report"]).resolve(strict=True)
    report = json.loads(report_path.read_text())
    report_files = {x.get("filename"): x for x in report.get("files", [])}

    items = disc.get("tv_candidate_files", [])
    if len(items) != 12:
        raise ValueError(f"Expected 12 candidate files; found {len(items)}")

    names = []
    for item in items:
        name = item.get("filename")
        source = Path(item.get("source", ""))
        if not name or Path(name).name != name or source.name != name:
            raise ValueError("Invalid candidate filename/source record")
        names.append(name)

    if len(set(names)) != 12:
        raise ValueError("Candidate records contain duplicate filenames")

    # Candidate media may be stored on either the primary Ripper volume or
    # the DVD_TEMP overflow volume. Keep the recorded folder as the first
    # choice, then check both supported finished-folder roots.
    recorded_folder = Path(disc["folder"])
    folder_candidates = [
        recorded_folder,
        Path("/srv/movies/Ripper/DVD/finished") / DISC_ID,
        Path("/srv/dvd-temp/DVD/finished") / DISC_ID,
    ]

    valid_locations = []
    seen_locations = set()
    for candidate_folder in folder_candidates:
        try:
            if candidate_folder.is_symlink() or not candidate_folder.is_dir():
                continue
            folder = candidate_folder.resolve(strict=True)
            if folder in seen_locations:
                continue
            seen_locations.add(folder)

            resolved_candidates = {}
            valid = True
            for item in items:
                name = item["filename"]
                source = folder / name
                metadata = report_files.get(name)

                if not metadata or source.is_symlink() or not source.is_file():
                    valid = False
                    break

                resolved_source = source.resolve(strict=True)
                if resolved_source.parent != folder:
                    valid = False
                    break
                if resolved_source.stat().st_size != metadata.get("size_bytes"):
                    valid = False
                    break

                resolved_candidates[name] = {
                    "source": str(resolved_source),
                    "filename": name,
                    "duration_seconds": item.get("duration_seconds"),
                    "metadata": metadata,
                }

            if valid and len(resolved_candidates) == 12:
                valid_locations.append((folder, resolved_candidates))
        except (OSError, RuntimeError):
            # A missing/unmounted volume or incomplete candidate directory
            # is not a usable location; continue to the other supported path.
            continue

    if not valid_locations:
        raise FileNotFoundError(
            "The 12 TV candidate files were not found together with matching "
            "analyzer sizes in either /srv/movies/Ripper/DVD/finished or "
            "/srv/dvd-temp/DVD/finished"
        )
    if len(valid_locations) > 1:
        locations = ", ".join(str(folder) for folder, _ in valid_locations)
        raise ValueError(
            "TV candidate files validate in more than one location; refusing "
            f"to choose ambiguously: {locations}"
        )

    folder, candidates = valid_locations[0]
    return state_path, state, disc, folder, candidates


def review_data(config):
    _, _, _, _, candidates = _context()
    episodes = []

    for number, (title, first, second) in enumerate(EPISODES, 1):
        pair = []
        for name in (first, second):
            item = candidates[name]
            m = item["metadata"]
            video = (m.get("video") or [{}])[0]
            pair.append({
                "filename": name,
                "duration_seconds": m.get("duration_seconds"),
                "duration_hms": m.get("duration_hms"),
                "size_bytes": m.get("size_bytes"),
                "video": video,
                "audio": m.get("audio", []),
                "subtitles": m.get("subtitles", []),
                "chapter_count": m.get("chapter_count", 0),
            })
        episodes.append({
            "episode": number,
            "title": title,
            "proposed_pair": pair,
        })

    return {
        "ok": True,
        "disc_id": DISC_ID,
        "show": SHOW,
        "season": 1,
        "source_folder": str(_context()[3]),
        "episodes": episodes,
        "warning": "Pairings are provisional. Review the previews before assigning roles.",
    }


def _atomic_json(path, data):
    path = Path(path)
    temp = path.with_name(path.name + f".tmp-{os.getpid()}")
    temp.write_text(json.dumps(data, indent=2, default=str) + "\n")
    os.replace(temp, path)


def import_season(config, payload):
    with IMPORT_LOCK:
        state_path, state, disc, folder, candidates = _context()

        if payload.get("disc_id") != DISC_ID:
            raise ValueError("Unexpected disc ID")

        assignments = payload.get("assignments")
        if not isinstance(assignments, list) or len(assignments) != 6:
            raise ValueError("Exactly six episode assignments are required")

        by_episode = {}
        for item in assignments:
            try:
                number = int(item["episode"])
                regular = str(item["regular"])
            except Exception:
                raise ValueError("Invalid episode assignment")
            if number in by_episode:
                raise ValueError("Duplicate episode assignment")
            by_episode[number] = regular

        if set(by_episode) != set(range(1, 7)):
            raise ValueError("Episodes 1 through 6 must all be assigned")

        used = set()
        plan = []
        for number, (title, first, second) in enumerate(EPISODES, 1):
            regular = by_episode[number]
            if regular not in (first, second):
                raise ValueError(f"Episode {number}: selected file is not in its proposed pair")
            commentary = second if regular == first else first
            if regular in used or commentary in used:
                raise ValueError("A source file was assigned more than once")
            used.update((regular, commentary))

            plan.extend([
                (number, title, "regular", regular),
                (number, title, "commentary", commentary),
            ])

        if len(used) != 12:
            raise ValueError("All twelve distinct source files must be assigned")

        library_root = Path(config["jellyfin_library_root"]).resolve()
        show_dir = library_root / SHOW
        season_dir = show_dir / "Season 01"
        manifest = season_dir / ".tv-import-manifest.json"

        if not show_dir.is_relative_to(library_root):
            raise ValueError("Show directory escapes the configured Jellyfin library")
        if not season_dir.is_relative_to(library_root):
            raise ValueError("Season directory escapes the configured Jellyfin library")

        destinations = []
        for number, title, role, filename in plan:
            source = Path(candidates[filename]["source"]).resolve(strict=True)
            if source.parent != folder or source.is_symlink() or not source.is_file():
                raise ValueError(f"Source validation failed: {filename}")

            base = f"{SHOW} S01E{number:02d}"
            suffix = "" if role == "regular" else " - Commentary"
            destination = season_dir / f"{base}{suffix}.mkv"
            destinations.append((source, destination, number, title, role))

        # Complete preflight before creating any links.
        if manifest.exists() or manifest.is_symlink():
            raise ValueError(f"Import manifest already exists: {manifest}")
        for source, destination, *_ in destinations:
            if destination.exists() or destination.is_symlink():
                raise FileExistsError(f"Destination already exists; nothing imported: {destination}")

        created = []
        manifest_written = False
        try:
            season_dir.mkdir(parents=True, exist_ok=True)

            for source, destination, *_ in destinations:
                os.symlink(str(source), str(destination))
                created.append(destination)

            manifest_data = {
                "show": SHOW,
                "season": 1,
                "disc_id": DISC_ID,
                "created_at": __import__("datetime").datetime.now().astimezone().isoformat(),
                "method": "symlink",
                "source_files_modified": False,
                "episodes": [],
            }

            for number, title, role, filename in plan:
                destination = season_dir / (
                    f"{SHOW} S01E{number:02d}"
                    + ("" if role == "regular" else " - Commentary")
                    + ".mkv"
                )
                manifest_data["episodes"].append({
                    "episode": number,
                    "title": title,
                    "role": role,
                    "source": candidates[filename]["source"],
                    "destination": str(destination),
                })

            _atomic_json(manifest, manifest_data)
            manifest_written = True

            disc["tv_import"] = {
                "imported_at": manifest_data["created_at"],
                "manifest": str(manifest),
                "season_directory": str(season_dir),
                "method": "symlink",
                "episode_count": 6,
                "file_count": 12,
                "episodes": manifest_data["episodes"],
            }
            _atomic_json(state_path, state)

        except Exception:
            for destination in reversed(created):
                try:
                    if destination.is_symlink():
                        destination.unlink()
                except OSError:
                    pass
            if manifest_written:
                try:
                    manifest.unlink(missing_ok=True)
                except OSError:
                    pass
            raise

        return {
            "ok": True,
            "show": SHOW,
            "season_directory": str(season_dir),
            "manifest": str(manifest),
            "links_created": len(created),
        }


def preview_path(config, filename):
    _, _, _, _, candidates = _context()
    if filename not in candidates:
        raise ValueError("Preview filename is not an approved candidate")

    source = Path(candidates[filename]["source"])
    st = source.stat()
    token = hashlib.sha256(
        f"{source}:{st.st_size}:{st.st_mtime_ns}".encode()
    ).hexdigest()[:20]

    cache = Path(__file__).resolve().parent / "data" / "tv-preview"
    cache.mkdir(parents=True, exist_ok=True)
    output = cache / f"{token}.mp4"

    if output.exists() and output.stat().st_size > 0:
        return output

    duration = float(candidates[filename]["duration_seconds"])
    seek = max(0, duration * 0.25)

    command = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-ss", str(seek), "-i", str(source),
        "-t", "18", "-vf", "scale=-2:480",
        "-c:v", "libx264", "-preset", "ultrafast", "-crf", "28",
        "-c:a", "aac", "-b:a", "96k",
        "-movflags", "+faststart", "-y", str(output),
    ]
    result = subprocess.run(
        command, capture_output=True, text=True, timeout=150
    )
    if result.returncode or not output.exists() or output.stat().st_size == 0:
        output.unlink(missing_ok=True)
        raise RuntimeError("Preview generation failed: " + result.stderr[-1500:])
    return output
