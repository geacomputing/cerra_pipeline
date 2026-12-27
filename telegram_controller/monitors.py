"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Read-only Telegram views for pipeline advancement.

from datetime import datetime
from html import escape
import shutil
import time

import growth
from formatting import duration, label, progress_bar, size
import cerra_db as db


def view(lines):
    return {"text": "\n".join(lines), "html": True, "dashboard": True}


def stamp(row):
    when = datetime.fromtimestamp(row["time"]).astimezone()
    age = time.time() - row["time"]
    return ("🟠 Stale · " if age > 180 else "") + when.strftime("%d %b %H:%M %Z")


def rates(rows):
    elapsed = rows[-1]["time"] - rows[0]["time"]
    return [sum(r[k] for r in rows[1:]) / elapsed for k in ("download", "written")]


def speed(n):
    return f"{n / 1e6:.2f} MB/s" if n >= 1e6 else f"{n / 1000:.1f} kB/s"


def disk_growth():
    rows = growth.history()
    lines = ["📈 <b>Data on disk</b>"]
    if not rows:
        return view(lines + ["Waiting for the first controller sample."])
    last = rows[-1]
    lines += [f"<b>{size(last['total'])}</b>  ·  {stamp(last)}"]
    if len(rows) < 2:
        return view(lines + ["Rates available after the next sample (~1 min)."])
    recent = rows[-6:]
    dl, writes = rates(recent)
    lines += ["", f"<b>Average over {round((last['time']-recent[0]['time'])/60)} min</b>",
              f"🔵 Download   {speed(dl)}", f"🟢 Writes         {speed(writes)}", "",
              "<b>Recent samples</b>  ·  rates in kB/s"]
    table = ["Time     GiB    Down   Write"]
    for a, b in list(zip(rows, rows[1:]))[-8:]:
        down, write = rates([a, b])
        table.append(f"{datetime.fromtimestamp(b['time']):%H:%M} {b['total']/2**30:6.2f} {down/1000:7.1f} {write/1000:7.1f}")
    lines.append("<pre>" + "\n".join(table) + "</pre>")
    change = last["total"] - rows[0]["total"]
    minutes = (last["time"] - rows[0]["time"]) / 60
    lines += [f"Net over {minutes:.0f} min  {'+' if change >= 0 else '−'}{size(abs(change))}",
              "<i>Writes include downloads and NetCDF growth. Cleanup reduces the total.</i>"]
    net_rate = (last["total"] - recent[0]["total"]) / (last["time"] - recent[0]["time"])
    if net_rate > 0 and time.time() - last["time"] <= 180:
        lines.append(f"At this net rate in 1 h  ≈ {size(last['total'] + 3600 * net_rate)}")
    return view(lines)


def transfer_lines(rows, key, item):
    last = rows[-1]
    n, total = item["bytes"], item.get("total")
    age = max(0, last["time"] - item["modified"])
    product = item["name"].split("_20")[0].replace("_", " ").capitalize()
    lines = [f"{'🟠' if age > 180 else '🔵'} <b>Block {escape(item['block'])} · {escape(product)}</b>",
              f"{size(n)} / {size(total)}" + (f"  ·  {n/total:.1%}" if total else "")]
    start = last
    for row in reversed(rows[-6:-1]):
        if key not in row["parts"] or row["parts"][key]["bytes"] > start["parts"][key]["bytes"]:
            break
        start = row
    if start is not last:
        rate = (n - start["parts"][key]["bytes"]) / (last["time"] - start["time"])
        eta = duration((total-n)/rate) if rate and total and total > n and age <= 180 and time.time()-last["time"] <= 180 else "—"
        lines.append(f"Avg {speed(rate)}  ·  ETA {eta}")
    lines.append(f"Last write {duration(age)} before sample")
    return lines


def block_transfers():
    rows = growth.history()
    if not rows:
        return {}, None
    last = rows[-1]
    result = {}
    for key, item in sorted(last["parts"].items(), key=lambda p: p[1]["modified"]):
        product = item["name"].split("_20", 1)[0].upper()
        result[item["block"], "DOWNLOADING_" + product] = transfer_lines(rows, key, item)[1:]
    return result, stamp(last)


def transfers():
    rows = growth.history()
    lines = ["📥 <b>Partial downloads</b>"]
    if not rows:
        return view(lines + ["Waiting for the first controller sample."])
    last = rows[-1]
    lines.append(stamp(last))
    parts = sorted(last["parts"].items(), key=lambda p: -p[1]["modified"])
    if not parts:
        return view(lines + ["No partial GRIB files."])
    for key, item in parts[:8]:
        lines.extend(["", *transfer_lines(rows, key, item)])
    if len(parts) > 8:
        lines.append(f"+ {len(parts)-8} older partials")
    return view(lines)


def stages():
    _, _, stats = db.snapshot(include_stages=True)
    stats = sorted((s for s in stats if s["seconds"] is not None),
                   key=lambda s: -s["seconds"])
    lines = ["⏱ <b>Stage timing</b>", "Longest averages first · up to 10"]
    for row in stats[:10]:
        icon = {"FAILED": "🔴", "COMPLETED": "🟢", "SUCCESS": "🟢"}.get(row["status"], "⚪")
        lines += ["", f"{icon} <b>{label(row['step'])}</b> · {label(row['status'])}",
                  f"{duration(row['seconds'])} avg  ·  {row['samples']} events"]
    return view(lines if stats else lines + ["No timed stages yet."])


def bars(page="1"):
    if not page.isascii() or not page.isdigit() or len(page) > 9 or int(page) < 1:
        raise db.UserError("Use /bars or /bars PAGE.")
    rows, page, pages = db.download_page(int(page), 8)
    parts = {(item["block"], item["name"]): item for item in growth.snapshot().values()
             if "name" in item}
    lines = [f"📥 <b>Download progress</b>  ·  {page}/{pages}"]
    for row in rows:
        block, name, status = row["block_id"], row["product_type"], row["status"]
        part = parts.get((str(block), name), {})
        icon = {"COMPLETED": "🟢", "DOWNLOADING": "🔵", "RETRY": "🟠",
                "FAILED": "🔴"}.get(status, "⚪")
        product = label(name.split("_20", 1)[0])
        lines += ["", f"{icon} <b>Block {block} · {product}</b>  ·  #{row['id']}"]
        if status == "COMPLETED":
            lines += [progress_bar(1, 1), f"Completed  ·  {size(row['file_size'])}"]
        else:
            done, total = part.get("bytes", 0), part.get("total")
            lines += [progress_bar(done, total), f"{label(status)}  ·  {size(done)} / {size(total)}"]
    if not rows:
        lines.append("No registered downloads.")
    return dict(view(lines), page=page, pages=pages)


def output_progress(blocks):
    folder = db.output_path(db.configuration())
    expected = {f"cerra_{b['start_date']:%Y%m%d}_{b['end_date']:%Y%m%d}.nc" for b in blocks}
    try:
        sizes = []
        for path in folder.iterdir():
            if path.name in expected and not path.is_symlink() and path.is_file():
                length = path.stat().st_size
                if length:
                    sizes.append(length)
        usage = shutil.disk_usage(folder)
    except OSError:
        return "🟠 Output folder unavailable"
    bar = progress_bar(len(sizes), len(expected)) if expected else "No registered blocks"
    lines = ["💾 <b>Output on disk</b>", bar,
             f"{len(sizes)}/{len(expected)} archives  ·  {size(sum(sizes))}"]
    if usage.total:
        lines.append(f"Output filesystem  ·  {usage.used / usage.total:.1%} used")
    return "\n".join(lines)


def timeline():
    rows = growth.history()
    lines = ["📊 <b>Download speed · 5 min</b>"]
    if not rows:
        return view(lines + ["Waiting for the first controller sample."])
    last = rows[-1]
    lines.append(stamp(last))
    if time.time() - last["time"] > 180:
        return view(lines + ["No recent speed samples."])
    cutoff = last["time"] - 300
    points = []
    for before, after in zip(rows, rows[1:]):
        end = after["time"]
        elapsed = end - before["time"]
        if end <= cutoff or elapsed <= 0:
            continue
        # A long polling gap cannot tell us how fast individual minutes were.
        rate = after["download"] / elapsed if elapsed <= 90 else None
        points.append((end, rate, min(elapsed, end - cutoff)))
    if not points:
        return view(lines + ["Waiting for the next sample (~1 min)."])
    peak = max((rate for _, rate, _ in points if rate is not None), default=0)
    table = []
    observed = volume = 0
    for end, rate, seconds in points:
        when = datetime.fromtimestamp(end).strftime("%H:%M")
        if rate is None:
            table.append(f"{when}  —  Sample gap")
            continue
        observed += seconds
        volume += seconds * rate
        width = max(1, round(10 * rate / peak)) if rate else 0
        table.append(f"{when}  {'█' * width + '·' * (10-width)} {rate/1000:7.1f}")
    lines += ["", "<b>All GRIB downloads</b> · kB/s", "<pre>" + "\n".join(table) + "</pre>"]
    if observed:
        lines += [f"🔵 Average  {speed(volume / observed)}", f"🟢 Peak  {speed(peak)}"]
    if observed < 299.5:
        lines.append(f"🟠 Recorded {duration(observed)} of 5 min")
    lines.append("<i>Interval averages ending at each time. Bars scale to the peak.</i>")
    return view(lines)
