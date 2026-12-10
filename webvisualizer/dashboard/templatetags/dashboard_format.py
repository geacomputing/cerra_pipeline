from datetime import timedelta

from django import template
from django.utils.dateparse import parse_datetime
from django.utils.timezone import localtime

register = template.Library()


@register.filter
def slurm_time(value):
    parsed = parse_datetime(value) if value else None
    return localtime(parsed).strftime("%Y-%m-%d %H:%M:%S %Z") if parsed else value


@register.filter
def block_span(block):
    days = block["duration_days"]
    start = block["start_date"]
    end = block["end_date"] + timedelta(days=1)
    if start.day == end.day == 1:
        months = (end.year - start.year) * 12 + end.month - start.month
        return f"{months} month" if months == 1 else f"{months} months"
    weeks, remainder = divmod(days, 7)
    if weeks and not remainder:
        return f"{weeks} week" if weeks == 1 else f"{weeks} weeks"
    return f"{days} day" if days == 1 else f"{days} days"


@register.filter
def duration(seconds):
    if seconds is None:
        return "Unavailable"
    minutes = round(seconds / 60)
    if seconds > 0 and not minutes:
        return "< 1 min"
    hours, minutes = divmod(minutes, 60)
    days, hours = divmod(hours, 24)
    parts = [f"{value} {unit}" for value, unit in ((days, "d"), (hours, "h"), (minutes, "min")) if value]
    return " ".join(parts) or "0 min"
