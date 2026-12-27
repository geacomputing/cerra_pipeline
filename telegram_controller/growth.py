"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Sample logical file sizes once per minute under the dispatcher's process lock.

import json
from pathlib import Path
import time

import cerra_db as db

HISTORY = Path(__file__).resolve().parent / "state" / "growth.json"


def snapshot():
    paths = db.configuration()["paths"]
    root = db.ROOT / paths["root"]
    files = {}
    for folder, pattern in (("grib", "block_*/*.grib*"), ("temporary", "block_*/*.nc"),
                            ("output", "cerra_*.nc")):
        directory = root / paths[folder]
        if not directory.exists():
            continue
        for path in directory.glob(pattern):
            if not path.name.endswith((".grib", ".grib.part", ".nc")) or path.is_symlink():
                continue
            try:
                info = path.stat()
            except FileNotFoundError:
                continue  # Finalized between listing and stat.
            # A partial renamed in place is still the same data.
            key = f"{info.st_dev}:{info.st_ino}"
            row = {"bytes": info.st_size, "grib": path.name.endswith((".grib", ".grib.part"))}
            if path.name.endswith(".grib.part"):
                row.update(name=path.name[:-10], block=path.parent.name[6:].lstrip("0") or "0",
                           modified=info.st_mtime)
                try:
                    meta = json.loads(path.with_name(path.name + ".json").read_text())
                    if isinstance(meta, dict) and isinstance(meta.get("size"), int) and meta["size"] > 0:
                        row["total"] = meta["size"]
                except (OSError, ValueError):
                    pass
            files[key] = row
    return files


def history():
    try:
        return json.loads(HISTORY.read_text())
    except (FileNotFoundError, ValueError):
        return []


def sample():
    now = time.time()
    if HISTORY.exists() and 0 <= now - HISTORY.stat().st_mtime < 60:
        return
    rows = history()
    if rows and now <= rows[-1]["time"]:
        rows = []
    files = snapshot()
    previous = rows[-1]["sizes"] if rows else {}
    sizes = {key: item["bytes"] for key, item in files.items()}
    row = dict(time=now, total=sum(sizes.values()), sizes=sizes,
               parts={key: item for key, item in files.items() if "name" in item})
    if rows:
        delta = {key: max(0, n - previous.get(key, 0)) for key, n in sizes.items()}
        row.update(download=sum(n for key, n in delta.items() if files[key]["grib"]),
                   written=sum(delta.values()))
        # Keep only partial sizes for historical per-transfer comparisons.
        del rows[-1]["sizes"]
    rows.append(row)
    temporary = HISTORY.with_suffix(".tmp")
    temporary.write_text(json.dumps(rows[-61:]))
    temporary.replace(HISTORY)
