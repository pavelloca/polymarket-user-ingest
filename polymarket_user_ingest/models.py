"""Typed data containers shared across ingestion modules."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

ProgressCallback = Callable[[str], None]


@dataclass(frozen=True)
class TimeWindow:
    """Inclusive UTC time bounds used for API pagination."""

    start: datetime
    end: datetime

    @property
    def start_timestamp(self) -> int:
        """Return the start bound as a Unix timestamp."""
        return int(self.start.timestamp())

    @property
    def end_timestamp(self) -> int:
        """Return the end bound as a Unix timestamp."""
        return int(self.end.timestamp())

    def to_dict(self) -> dict[str, str | int]:
        """Serialize the time window for manifests and diagnostics."""
        return {
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "start_timestamp": self.start_timestamp,
            "end_timestamp": self.end_timestamp,
            "timezone": "UTC",
        }


@dataclass
class PaginatedResult:
    """Rows and pagination metadata returned by a paginated fetch."""

    rows: list[dict[str, Any]]
    truncated: bool
    pages: int
    windows: int = 1


ActivityCheckpoint = Callable[[int, int, PaginatedResult], None]


@dataclass(frozen=True)
class ClickHouseOptions:
    """Connection and insert settings for the ClickHouse sink."""

    dsn: str | None
    host: str | None
    port: int
    username: str
    password: str
    database: str
    table: str
    secure: bool
    batch_size: int
    create_schema: bool
    async_insert: bool


@dataclass
class ResolvedUser:
    """Resolved Polymarket user identity and profile metadata."""

    requested: str
    proxy_wallet: str
    display_name: str
    profile: dict[str, Any]
    resolution: str
    candidates: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        """Serialize stable user identity fields for manifests."""
        return {
            "requested": self.requested,
            "proxy_wallet": self.proxy_wallet,
            "display_name": self.display_name,
            "resolution": self.resolution,
        }


@dataclass
class RunSummary:
    """High-level result returned after an ingest run."""

    run_id: str
    sink_mode: str
    user: ResolvedUser
    window: TimeWindow
    output_dir: Path | None
    counts: dict[str, int]
    clickhouse: dict[str, Any] | None = None

    @property
    def display_target(self) -> str:
        """Return the most useful human-facing run target."""
        return str(self.output_dir) if self.output_dir is not None else self.run_id
