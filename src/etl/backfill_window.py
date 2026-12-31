"""Resolve inclusive UTC hour bounds before opening a database connection."""
from datetime import date, datetime, timedelta, timezone


def resolve_window(days=7, start_date=None, end_date=None, now=None):
    hour = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(
        minute=0, second=0, microsecond=0, tzinfo=None
    )
    if not start_date and not end_date:
        if not 1 <= days <= 90:
            raise ValueError("days must be between 1 and 90")
        return hour - timedelta(days=days), hour - timedelta(hours=1)

    if not start_date or not end_date:
        raise ValueError("Provide both start_date and end_date")
    first, last = date.fromisoformat(start_date), date.fromisoformat(end_date)
    if not 0 <= (last - first).days < 30 or last >= hour.date():
        raise ValueError("Select 1 to 30 completed UTC days in chronological order")
    return datetime.combine(first, datetime.min.time()), datetime.combine(last, datetime.min.time()).replace(hour=23)
