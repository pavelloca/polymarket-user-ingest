"""Public package exports for Polymarket user activity ingestion."""

from .cli import main
from .clickhouse import CLICKHOUSE_ACTIVITY_COLUMNS, ClickHouseActivitySink, normalize_activity_row
from .models import ClickHouseOptions, PaginatedResult, ResolvedUser, RunSummary, TimeWindow
from .pipeline import parse_user_data

__all__ = [
    "CLICKHOUSE_ACTIVITY_COLUMNS",
    "ClickHouseActivitySink",
    "ClickHouseOptions",
    "PaginatedResult",
    "ResolvedUser",
    "RunSummary",
    "TimeWindow",
    "main",
    "normalize_activity_row",
    "parse_user_data",
]
