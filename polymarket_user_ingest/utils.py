"""Small parsing, coercion, formatting, and logging helpers."""

from __future__ import annotations

import re
import sys
from datetime import date, datetime, timezone
from typing import Any

from .models import ProgressCallback, TimeWindow


def log_progress(message: str) -> None:
    """Print a timestamped progress message to stderr."""
    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"[{timestamp}] {message}", file=sys.stderr, flush=True)


def emit(progress: ProgressCallback | None, message: str) -> None:
    """Send a progress message when a callback is configured."""
    if progress is not None:
        progress(message)


def parse_time_window(start_date: str | None, end_date: str | None) -> TimeWindow:
    """Parse optional inclusive UTC date bounds into a time window."""
    start = (
        parse_bound(start_date, is_end=False)
        if start_date
        else datetime.fromtimestamp(0, tz=timezone.utc)
    )
    end = (
        parse_bound(end_date, is_end=True)
        if end_date
        else datetime.now(timezone.utc).replace(microsecond=0)
    )
    if start > end:
        raise ValueError("Start date must be earlier than end date.")
    return TimeWindow(start=start, end=end)


def parse_bound(value: str, *, is_end: bool) -> datetime:
    """Parse one CLI date bound as UTC."""
    normalized = value.strip()
    if not normalized:
        raise ValueError("Date bounds must not be empty.")

    if len(normalized) == 10 and normalized.count("-") == 2 and "T" not in normalized:
        parsed_date = date.fromisoformat(normalized)
        if is_end:
            return datetime(
                parsed_date.year,
                parsed_date.month,
                parsed_date.day,
                23,
                59,
                59,
                tzinfo=timezone.utc,
            )
        return datetime(parsed_date.year, parsed_date.month, parsed_date.day, tzinfo=timezone.utc)

    parsed = datetime.fromisoformat(normalized.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def coerce_timestamp(value: Any) -> int | None:
    """Convert an API timestamp-like value to an integer timestamp."""
    if value in (None, ""):
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def coerce_int(value: Any, default: int = 0) -> int:
    """Convert an API value to an integer with a fallback."""
    if value in (None, ""):
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return default


def coerce_float(value: Any, default: float = 0.0) -> float:
    """Convert an API value to a float with a fallback."""
    if value in (None, ""):
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def normalize_text(value: Any) -> str:
    """Convert nullable API values into storage-safe strings."""
    if value is None:
        return ""
    return str(value)


def format_timestamp(timestamp: int) -> str:
    """Format a Unix timestamp for progress logs."""
    return datetime.fromtimestamp(timestamp, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def format_window(start_timestamp: int, end_timestamp: int) -> str:
    """Format an inclusive timestamp window for progress logs."""
    return f"{format_timestamp(start_timestamp)}..{format_timestamp(end_timestamp)}"


def format_row_range(rows: list[dict[str, Any]], timestamp_field: str = "timestamp") -> str:
    """Format the timestamp range contained in a batch of API rows."""
    timestamps = [
        timestamp
        for timestamp in (coerce_timestamp(row.get(timestamp_field)) for row in rows)
        if timestamp is not None
    ]
    if not timestamps:
        return ""
    return f" row_range={format_timestamp(min(timestamps))}..{format_timestamp(max(timestamps))}"


def choose_activity_split_timestamp(
    start_timestamp: int,
    end_timestamp: int,
    rows: list[dict[str, Any]],
) -> tuple[int, str]:
    """Choose a safe split point for an activity window that hit an offset cap."""
    midpoint = start_timestamp + (end_timestamp - start_timestamp) // 2
    timestamps = sorted(
        timestamp
        for timestamp in (coerce_timestamp(row.get("timestamp")) for row in rows)
        if timestamp is not None and start_timestamp <= timestamp <= end_timestamp
    )
    if not timestamps:
        return midpoint, "calendar midpoint"

    candidate = timestamps[len(timestamps) // 2]
    if start_timestamp <= candidate < end_timestamp:
        return candidate, "returned-row median"

    first_timestamp = timestamps[0]
    if start_timestamp < first_timestamp <= end_timestamp:
        return first_timestamp - 1, "first returned row"

    return midpoint, "calendar midpoint"


def filter_rows_by_timestamp(
    rows: list[dict[str, Any]],
    *,
    start_timestamp: int,
    end_timestamp: int,
    timestamp_field: str = "timestamp",
) -> list[dict[str, Any]]:
    """Keep rows whose timestamp falls inside an inclusive window."""
    filtered_rows: list[dict[str, Any]] = []
    for row in rows:
        row_timestamp = coerce_timestamp(row.get(timestamp_field))
        if row_timestamp is None:
            continue
        if start_timestamp <= row_timestamp <= end_timestamp:
            filtered_rows.append(row)
    return filtered_rows


def safe_name(value: str) -> str:
    """Convert user-facing names into safe path components."""
    cleaned = re.sub(r"[^a-zA-Z0-9_.-]+", "_", value.strip())
    return cleaned.strip("._") or "user"
