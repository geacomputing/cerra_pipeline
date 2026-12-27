"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Shared Telegram display helpers.

from html import escape


def duration(seconds):
    if seconds is None:
        return "—"
    hours, remainder = divmod(round(seconds), 3600)
    minutes, seconds = divmod(remainder, 60)
    return " ".join(part for part in (f"{hours} h" if hours else "",
                                      f"{minutes} min" if minutes else "",
                                      f"{seconds} s" if seconds or not (hours or minutes) else "") if part)


def label(value):
    return escape(value.replace("_", " ").capitalize().replace("Cds", "CDS")
                  .replace("grib", "GRIB").replace("netcdf", "NetCDF"))


def size(value):
    if value is None:
        return "—"
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return f"{value:.2f} {unit}" if unit != "B" else f"{value} B"
        value /= 1024


def progress_bar(done, total):
    if not total:
        return "<code>··········</code>  Size unknown"
    filled = min(10, 10 * done // total)
    return f"<code>{'▰' * filled}{'▱' * (10 - filled)}</code>  <b>{done / total:.1%}</b>"
