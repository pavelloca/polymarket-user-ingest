"""Public Polymarket API client and pagination strategy."""

from __future__ import annotations

import http.client
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from .constants import (
    ACTIVITY_MAX_OFFSET,
    ACTIVITY_PAGE_SIZE,
    ACTIVITY_REWARD_TYPES,
    ADDRESS_RE,
    CLOB_API_BASE,
    CLOSED_POSITIONS_MAX_OFFSET,
    CLOSED_POSITIONS_PAGE_SIZE,
    DATA_API_BASE,
    DEFAULT_USER_AGENT,
    GAMMA_API_BASE,
    POSITIONS_MAX_OFFSET,
    POSITIONS_PAGE_SIZE,
)
from .models import ActivityCheckpoint, PaginatedResult, ProgressCallback, ResolvedUser
from .utils import (
    choose_activity_split_timestamp,
    coerce_timestamp,
    emit,
    filter_rows_by_timestamp,
    format_row_range,
    format_timestamp,
    format_window,
)


class PolymarketUserParser:
    """Client for public Polymarket user data and related metadata endpoints."""

    def __init__(
        self,
        timeout: int = 60,
        retries: int = 5,
        retry_sleep: float = 1.0,
        activity_workers: int = 8,
        gamma_base: str = GAMMA_API_BASE,
        data_base: str = DATA_API_BASE,
        clob_base: str = CLOB_API_BASE,
        user_agent: str = DEFAULT_USER_AGENT,
    ) -> None:
        self.timeout = timeout
        self.retries = retries
        self.retry_sleep = retry_sleep
        self.activity_workers = max(1, activity_workers)
        self.gamma_base = gamma_base.rstrip("/")
        self.data_base = data_base.rstrip("/")
        self.clob_base = clob_base.rstrip("/")
        self.user_agent = user_agent

    def request(
        self,
        base_url: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        binary: bool = False,
        progress: ProgressCallback | None = None,
        label: str | None = None,
    ) -> Any:
        """Perform a JSON or binary GET request with retry/backoff handling."""
        query = urllib.parse.urlencode(
            {key: value for key, value in (params or {}).items() if value is not None},
            doseq=True,
        )
        url = f"{base_url.rstrip('/')}/{path.lstrip('/')}"
        if query:
            url = f"{url}?{query}"

        request = urllib.request.Request(
            url,
            headers={
                "Accept": "application/json" if not binary else "*/*",
                "User-Agent": self.user_agent,
            },
        )

        last_error: Exception | None = None
        request_label = label or path
        for attempt in range(1, self.retries + 1):
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    payload = response.read()
                if binary:
                    return payload
                return json.loads(payload.decode("utf-8"))
            except urllib.error.HTTPError as exc:
                body = exc.read().decode("utf-8", errors="replace")
                last_error = RuntimeError(f"HTTP {exc.code} for {url}: {body}")
                if exc.code not in {429, 500, 502, 503, 504} or attempt == self.retries:
                    break
            except urllib.error.URLError as exc:
                last_error = RuntimeError(f"Network error for {url}: {exc}")
                if attempt == self.retries:
                    break
            except (TimeoutError, http.client.IncompleteRead, ConnectionError) as exc:
                last_error = RuntimeError(f"Read/network error for {url}: {exc}")
                if attempt == self.retries:
                    break
            sleep_seconds = self.retry_sleep * attempt
            emit(
                progress,
                (
                    f"request retry: {request_label} attempt={attempt}/{self.retries} "
                    f"sleep={sleep_seconds:.1f}s error={last_error}"
                ),
            )
            time.sleep(sleep_seconds)

        if last_error is None:
            raise RuntimeError(f"Request failed for {url}")
        raise last_error

    def get_public_profile(self, address: str) -> dict[str, Any]:
        """Fetch public profile metadata for one wallet address."""
        return self.request(self.gamma_base, "/public-profile", params={"address": address})

    def search_profiles(self, query: str, limit_per_type: int = 10) -> list[dict[str, Any]]:
        """Search public Polymarket profiles by name-like query."""
        payload = self.request(
            self.gamma_base,
            "/public-search",
            params={"q": query, "search_profiles": "true", "limit_per_type": limit_per_type},
        )
        return payload.get("profiles") or []

    def resolve_user(self, user_input: str) -> ResolvedUser:
        """Resolve a wallet address or profile-like name to a proxy wallet."""
        normalized = user_input.strip()
        if ADDRESS_RE.match(normalized):
            profile = self.get_public_profile(normalized)
            activity_user = normalized.lower()
            display_name = profile.get("name") or profile.get("pseudonym") or activity_user
            return ResolvedUser(
                requested=user_input,
                proxy_wallet=activity_user,
                display_name=display_name,
                profile=profile,
                resolution="wallet",
                candidates=[],
            )
        if normalized.lower().startswith("0x"):
            raise RuntimeError(
                f"{user_input!r} looks like a wallet address, but it is not "
                f"`0x` plus 40 hex characters. Got {max(len(normalized) - 2, 0)} hex characters."
            )

        query = normalized.lstrip("@")
        candidates = self.search_profiles(query)
        if not candidates:
            raise RuntimeError(f"No Polymarket profile candidates found for {user_input!r}")

        exact_name = [
            candidate
            for candidate in candidates
            if (candidate.get("name") or "").casefold() == query.casefold()
        ]
        chosen = exact_name[0] if exact_name else candidates[0]
        proxy_wallet = (chosen.get("proxyWallet") or "").lower()
        if not proxy_wallet or not ADDRESS_RE.match(proxy_wallet):
            raise RuntimeError(
                f"Search result for {user_input!r} does not contain a valid proxy wallet"
            )

        profile = self.get_public_profile(proxy_wallet)
        display_name = profile.get("name") or chosen.get("name") or chosen.get("pseudonym") or query
        return ResolvedUser(
            requested=user_input,
            proxy_wallet=proxy_wallet,
            display_name=display_name,
            profile=profile,
            resolution="search",
            candidates=candidates,
        )

    def fetch_offset_page(
        self,
        path: str,
        *,
        params: dict[str, Any],
        page_size: int,
        offset: int,
        progress: ProgressCallback | None,
        label: str,
    ) -> tuple[int, list[dict[str, Any]]]:
        """Fetch one Data API offset page and validate that it is a list."""
        page_params = dict(params)
        page_params["limit"] = page_size
        page_params["offset"] = offset
        empty_page_retries = 2 if path == "/activity" else 0
        for empty_attempt in range(empty_page_retries + 1):
            batch = self.request(
                self.data_base,
                path,
                params=page_params,
                progress=progress,
                label=f"{label} offset={offset}",
            )
            if not isinstance(batch, list):
                raise RuntimeError(f"Expected a list for {path}, got {type(batch).__name__}")
            if batch or empty_attempt == empty_page_retries:
                return offset, batch

            sleep_seconds = self.retry_sleep * (empty_attempt + 1)
            emit(
                progress,
                (
                    f"{label}: empty page retry offset={offset} "
                    f"attempt={empty_attempt + 1}/{empty_page_retries} sleep={sleep_seconds:.1f}s"
                ),
            )
            if sleep_seconds > 0:
                time.sleep(sleep_seconds)

        return offset, []

    def record_offset_page(
        self,
        *,
        rows: list[dict[str, Any]],
        batch: list[dict[str, Any]],
        page_number: int,
        offset: int,
        page_size: int,
        progress: ProgressCallback | None,
        label: str,
    ) -> bool:
        """Append an offset page to a row buffer and report whether it is final."""
        rows.extend(batch)
        row_range = format_row_range(batch)
        emit(
            progress,
            (
                f"{label}: page={page_number} offset={offset} "
                f"rows={len(batch)} total={len(rows)}{row_range}"
            ),
        )
        return len(batch) < page_size

    def fetch_offset_paginated(
        self,
        path: str,
        *,
        params: dict[str, Any],
        page_size: int,
        max_offset: int,
        progress: ProgressCallback | None,
        label: str,
        max_workers: int = 1,
    ) -> PaginatedResult:
        """Fetch an offset-paginated endpoint sequentially or in parallel waves."""
        if max_workers > 1:
            return self.fetch_offset_paginated_parallel(
                path,
                params=params,
                page_size=page_size,
                max_offset=max_offset,
                progress=progress,
                label=label,
                max_workers=max_workers,
            )

        rows: list[dict[str, Any]] = []
        offset = 0
        pages = 0
        truncated = False

        while True:
            _, batch = self.fetch_offset_page(
                path,
                params=params,
                page_size=page_size,
                offset=offset,
                progress=progress,
                label=label,
            )

            pages += 1
            if self.record_offset_page(
                rows=rows,
                batch=batch,
                page_number=pages,
                offset=offset,
                page_size=page_size,
                progress=progress,
                label=label,
            ):
                break

            offset += page_size
            if offset > max_offset:
                truncated = True
                emit(progress, f"{label}: hit offset cap at offset={offset}")
                break

        return PaginatedResult(rows=rows, truncated=truncated, pages=pages)

    def fetch_offset_paginated_parallel(
        self,
        path: str,
        *,
        params: dict[str, Any],
        page_size: int,
        max_offset: int,
        progress: ProgressCallback | None,
        label: str,
        max_workers: int,
    ) -> PaginatedResult:
        """Fetch offset pages in waves while preserving offset order."""
        rows: list[dict[str, Any]] = []
        pages = 0

        _, first_batch = self.fetch_offset_page(
            path,
            params=params,
            page_size=page_size,
            offset=0,
            progress=progress,
            label=label,
        )
        pages += 1
        if self.record_offset_page(
            rows=rows,
            batch=first_batch,
            page_number=pages,
            offset=0,
            page_size=page_size,
            progress=progress,
            label=label,
        ):
            return PaginatedResult(rows=rows, truncated=False, pages=pages)

        offset = page_size
        while offset <= max_offset:
            wave_offsets = list(
                range(
                    offset, min(max_offset + page_size, offset + page_size * max_workers), page_size
                )
            )
            wave_results: dict[int, list[dict[str, Any]]] = {}
            with ThreadPoolExecutor(max_workers=min(max_workers, len(wave_offsets))) as executor:
                future_map = {
                    executor.submit(
                        self.fetch_offset_page,
                        path,
                        params=params,
                        page_size=page_size,
                        offset=wave_offset,
                        progress=progress,
                        label=label,
                    ): wave_offset
                    for wave_offset in wave_offsets
                }
                for future in as_completed(future_map):
                    result_offset, batch = future.result()
                    wave_results[result_offset] = batch

            for wave_offset in wave_offsets:
                batch = wave_results[wave_offset]
                pages += 1
                if self.record_offset_page(
                    rows=rows,
                    batch=batch,
                    page_number=pages,
                    offset=wave_offset,
                    page_size=page_size,
                    progress=progress,
                    label=label,
                ):
                    return PaginatedResult(rows=rows, truncated=False, pages=pages)

            offset = wave_offsets[-1] + page_size

        emit(progress, f"{label}: hit offset cap at offset={offset}")
        return PaginatedResult(rows=rows, truncated=True, pages=pages)

    def fetch_activity_history(
        self,
        proxy_wallet: str,
        *,
        start_timestamp: int,
        end_timestamp: int,
        progress: ProgressCallback | None,
        checkpoint: ActivityCheckpoint | None = None,
        keep_rows: bool = True,
    ) -> PaginatedResult:
        """Fetch activity over an inclusive timestamp window."""
        if start_timestamp > end_timestamp:
            return PaginatedResult(rows=[], truncated=False, pages=0, windows=0)
        emit(progress, f"activity: window {format_window(start_timestamp, end_timestamp)}")
        if not keep_rows:
            return self.fetch_activity_history_cursor(
                proxy_wallet,
                start_timestamp=start_timestamp,
                end_timestamp=end_timestamp,
                progress=progress,
                checkpoint=checkpoint,
            )
        return self.fetch_activity_window(
            proxy_wallet,
            start_timestamp=start_timestamp,
            end_timestamp=end_timestamp,
            progress=progress,
            depth=0,
            checkpoint=checkpoint,
            keep_rows=keep_rows,
        )

    def fetch_activity_history_cursor(
        self,
        proxy_wallet: str,
        *,
        start_timestamp: int,
        end_timestamp: int,
        progress: ProgressCallback | None,
        checkpoint: ActivityCheckpoint | None = None,
    ) -> PaginatedResult:
        """Stream activity windows without retaining all rows in memory."""
        current_start = start_timestamp
        total_pages = 0
        windows = 0
        empty_window_retries = 0

        while current_start <= end_timestamp:
            result = self.fetch_offset_paginated(
                "/activity",
                params={
                    "user": proxy_wallet,
                    "start": current_start,
                    "end": end_timestamp,
                    "sortBy": "TIMESTAMP",
                    "sortDirection": "ASC",
                },
                page_size=ACTIVITY_PAGE_SIZE,
                max_offset=ACTIVITY_MAX_OFFSET,
                progress=progress,
                label=f"activity[cursor] {format_window(current_start, end_timestamp)}",
                max_workers=self.activity_workers,
            )
            total_pages += result.pages
            if not result.rows:
                if current_start < end_timestamp:
                    probe = self.fetch_offset_paginated(
                        "/activity",
                        params={
                            "user": proxy_wallet,
                            "start": current_start,
                            "end": end_timestamp,
                            "sortBy": "TIMESTAMP",
                            "sortDirection": "DESC",
                        },
                        page_size=1,
                        max_offset=0,
                        progress=progress,
                        label=(
                            f"activity[empty-probe] {format_window(current_start, end_timestamp)}"
                        ),
                        max_workers=1,
                    )
                    total_pages += probe.pages
                    if probe.rows:
                        empty_window_retries += 1
                        if empty_window_retries > 5:
                            raise RuntimeError(
                                "Activity endpoint returned an empty ascending window "
                                "despite later rows being available."
                            )
                        sleep_seconds = self.retry_sleep * empty_window_retries
                        emit(
                            progress,
                            (
                                "activity[cursor]: retrying empty ascending window; "
                                f"descending probe found rows attempt={empty_window_retries}/5 "
                                f"sleep={sleep_seconds:.1f}s"
                            ),
                        )
                        if sleep_seconds > 0:
                            time.sleep(sleep_seconds)
                        continue
                break
            empty_window_retries = 0

            timestamps = [
                timestamp
                for timestamp in (coerce_timestamp(row.get("timestamp")) for row in result.rows)
                if timestamp is not None
            ]
            if not timestamps:
                raise RuntimeError(
                    "Activity cursor cannot advance because returned rows have no timestamps."
                )

            last_timestamp = max(timestamps)
            has_more_rows = False
            if not result.truncated and last_timestamp < end_timestamp:
                probe = self.fetch_offset_paginated(
                    "/activity",
                    params={
                        "user": proxy_wallet,
                        "start": last_timestamp + 1,
                        "end": end_timestamp,
                        "sortBy": "TIMESTAMP",
                        "sortDirection": "ASC",
                    },
                    page_size=1,
                    max_offset=0,
                    progress=progress,
                    label=f"activity[probe] {format_window(last_timestamp + 1, end_timestamp)}",
                    max_workers=1,
                )
                total_pages += probe.pages
                has_more_rows = bool(probe.rows)
                if has_more_rows:
                    emit(
                        progress,
                        (
                            "activity[cursor]: continuing after short page; "
                            f"found rows after {format_timestamp(last_timestamp)}"
                        ),
                    )

            checkpoint_end = last_timestamp if result.truncated or has_more_rows else end_timestamp
            windows += 1
            if checkpoint is not None:
                checkpoint(current_start, checkpoint_end, result)

            if not result.truncated and not has_more_rows:
                break
            if last_timestamp <= current_start:
                if result.truncated:
                    raise RuntimeError(
                        "Activity cursor cannot advance safely after hitting the offset cap "
                        f"inside {format_window(current_start, end_timestamp)}."
                    )
                last_timestamp = current_start + 1

            emit(
                progress,
                (
                    f"activity[cursor]: advance start from {format_timestamp(current_start)} "
                    f"to {format_timestamp(last_timestamp)}"
                ),
            )
            current_start = last_timestamp

        return PaginatedResult(rows=[], truncated=False, pages=total_pages, windows=windows)

    def fetch_activity_window(
        self,
        proxy_wallet: str,
        *,
        start_timestamp: int,
        end_timestamp: int,
        progress: ProgressCallback | None,
        depth: int,
        checkpoint: ActivityCheckpoint | None = None,
        keep_rows: bool = True,
    ) -> PaginatedResult:
        """Fetch a bounded activity window, splitting recursively on offset caps."""
        result = self.fetch_offset_paginated(
            "/activity",
            params={
                "user": proxy_wallet,
                "start": start_timestamp,
                "end": end_timestamp,
                "sortBy": "TIMESTAMP",
                "sortDirection": "ASC",
            },
            page_size=ACTIVITY_PAGE_SIZE,
            max_offset=ACTIVITY_MAX_OFFSET,
            progress=progress,
            label=f"activity[{depth}] {format_window(start_timestamp, end_timestamp)}",
            max_workers=self.activity_workers,
        )
        if not result.truncated:
            if checkpoint is not None:
                checkpoint(start_timestamp, end_timestamp, result)
            if not keep_rows:
                return PaginatedResult(
                    rows=[],
                    truncated=False,
                    pages=result.pages,
                    windows=result.windows,
                )
            return result
        if start_timestamp >= end_timestamp:
            raise RuntimeError(
                "Activity endpoint exceeded the offset cap inside a one-second window."
            )

        split_timestamp, split_reason = choose_activity_split_timestamp(
            start_timestamp,
            end_timestamp,
            result.rows,
        )
        if split_timestamp < start_timestamp or split_timestamp >= end_timestamp:
            raise RuntimeError(
                "Activity endpoint exceeded the offset cap, but the parser could not "
                f"split {format_window(start_timestamp, end_timestamp)} safely."
            )
        emit(
            progress,
            (
                f"activity[{depth}]: split {format_window(start_timestamp, end_timestamp)} "
                f"at {format_timestamp(split_timestamp)} ({split_reason})"
            ),
        )
        left = self.fetch_activity_window(
            proxy_wallet,
            start_timestamp=start_timestamp,
            end_timestamp=split_timestamp,
            progress=progress,
            depth=depth + 1,
            checkpoint=checkpoint,
            keep_rows=keep_rows,
        )
        right = self.fetch_activity_window(
            proxy_wallet,
            start_timestamp=split_timestamp + 1,
            end_timestamp=end_timestamp,
            progress=progress,
            depth=depth + 1,
            checkpoint=checkpoint,
            keep_rows=keep_rows,
        )
        return PaginatedResult(
            rows=left.rows + right.rows if keep_rows else [],
            truncated=False,
            pages=left.pages + right.pages,
            windows=left.windows + right.windows,
        )

    def derive_trade_rows(self, activity_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Return trade rows derived from public activity rows."""
        return [
            dict(row, source="activity")
            for row in activity_rows
            if (row.get("type") or "").upper() == "TRADE"
        ]

    def derive_activity_rows_by_type(
        self,
        activity_rows: list[dict[str, Any]],
        activity_types: set[str],
    ) -> list[dict[str, Any]]:
        """Return activity rows whose type is in the requested type set."""
        normalized_types = {activity_type.upper() for activity_type in activity_types}
        return [
            dict(row, source="activity")
            for row in activity_rows
            if (row.get("type") or "").upper() in normalized_types
        ]

    def derive_activity_reward_rows(
        self, activity_rows: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Return public reward and rebate rows derived from activity."""
        return self.derive_activity_rows_by_type(activity_rows, ACTIVITY_REWARD_TYPES)

    def fetch_positions(
        self, proxy_wallet: str, progress: ProgressCallback | None
    ) -> PaginatedResult:
        """Fetch current user positions from the public Data API."""
        return self.fetch_offset_paginated(
            "/positions",
            params={"user": proxy_wallet},
            page_size=POSITIONS_PAGE_SIZE,
            max_offset=POSITIONS_MAX_OFFSET,
            progress=progress,
            label="positions",
        )

    def fetch_closed_positions(
        self,
        proxy_wallet: str,
        *,
        start_timestamp: int,
        end_timestamp: int,
        progress: ProgressCallback | None,
    ) -> PaginatedResult:
        """Fetch and locally window-filter closed positions."""
        rows: list[dict[str, Any]] = []
        offset = 0
        pages = 0
        truncated = False

        while True:
            # /closed-positions has no start/end parameters in the official schema.
            # Always page by TIMESTAMP DESC and filter locally to preserve bounded exports.
            batch = self.request(
                self.data_base,
                "/closed-positions",
                params={
                    "user": proxy_wallet,
                    "limit": CLOSED_POSITIONS_PAGE_SIZE,
                    "offset": offset,
                    "sortBy": "TIMESTAMP",
                    "sortDirection": "DESC",
                },
                progress=progress,
                label=f"closed_positions offset={offset}",
            )
            if not isinstance(batch, list):
                raise RuntimeError(
                    f"Expected a list for /closed-positions, got {type(batch).__name__}"
                )

            pages += 1
            filtered_batch = filter_rows_by_timestamp(
                batch,
                start_timestamp=start_timestamp,
                end_timestamp=end_timestamp,
            )
            rows.extend(filtered_batch)
            row_range = format_row_range(batch)
            emit(
                progress,
                (
                    f"closed_positions: page={pages} offset={offset} rows={len(batch)} "
                    f"kept={len(filtered_batch)} total={len(rows)}{row_range}"
                ),
            )

            if len(batch) < CLOSED_POSITIONS_PAGE_SIZE:
                break

            oldest_timestamp = coerce_timestamp(batch[-1].get("timestamp"))
            if oldest_timestamp is not None and oldest_timestamp < start_timestamp:
                emit(
                    progress,
                    (
                        "closed_positions: reached rows older than start "
                        f"({format_timestamp(oldest_timestamp)} < "
                        f"{format_timestamp(start_timestamp)})"
                    ),
                )
                break

            offset += CLOSED_POSITIONS_PAGE_SIZE
            if offset > CLOSED_POSITIONS_MAX_OFFSET:
                truncated = True
                emit(progress, f"closed_positions: hit offset cap at offset={offset}")
                break

        return PaginatedResult(rows=rows, truncated=truncated, pages=pages)

    def fetch_account_overview(self, proxy_wallet: str) -> dict[str, Any]:
        """Fetch simple public account overview metrics."""
        value = self.request(self.data_base, "/value", params={"user": proxy_wallet})
        if isinstance(value, list):
            value = value[0] if value else {"user": proxy_wallet, "value": 0.0}
        if not isinstance(value, dict):
            raise RuntimeError(f"Expected an object for /value, got {type(value).__name__}")

        traded = self.request(self.data_base, "/traded", params={"user": proxy_wallet})
        if not isinstance(traded, dict):
            raise RuntimeError(f"Expected an object for /traded, got {type(traded).__name__}")

        return {
            "position_value": {
                "user": value.get("user") or proxy_wallet,
                "value": value.get("value") or 0.0,
            },
            "traded_markets": {
                "user": traded.get("user") or proxy_wallet,
                "traded": traded.get("traded") or 0,
            },
        }

    def fetch_current_rebates(self, proxy_wallet: str, *, date: str) -> list[dict[str, Any]]:
        """Fetch public current maker rebates for one date."""
        rebates = self.request(
            self.clob_base,
            "/rebates/current",
            params={"date": date, "maker_address": proxy_wallet},
        )
        if rebates is None:
            return []
        if not isinstance(rebates, list):
            raise RuntimeError(
                f"Expected a list for /rebates/current, got {type(rebates).__name__}"
            )
        return rebates

    def get_event_by_slug(self, slug: str) -> dict[str, Any]:
        """Fetch one Gamma event by slug."""
        return self.request(
            self.gamma_base,
            f"/events/slug/{urllib.parse.quote(slug, safe='')}",
            params={"include_chat": "false"},
        )

    def fetch_events(
        self,
        event_slugs: list[str],
        *,
        max_workers: int,
        progress: ProgressCallback | None,
    ) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
        """Fetch multiple Gamma events concurrently by slug."""
        if not event_slugs:
            return {}, {}

        results: dict[str, dict[str, Any]] = {}
        errors: dict[str, str] = {}
        total = len(event_slugs)
        emit(progress, f"events: fetching {total} event(s)")

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_map = {
                executor.submit(self.get_event_by_slug, slug): slug for slug in event_slugs
            }
            for completed, future in enumerate(as_completed(future_map), start=1):
                slug = future_map[future]
                try:
                    results[slug] = future.result()
                except Exception as exc:
                    errors[slug] = str(exc)
                if completed <= 5 or completed % 25 == 0 or completed == total:
                    emit(
                        progress,
                        (
                            f"events: completed={completed}/{total} "
                            f"ok={len(results)} errors={len(errors)}"
                        ),
                    )

        return results, errors

    def fetch_accounting_snapshot(self, proxy_wallet: str) -> bytes:
        """Download the public accounting snapshot ZIP for one user."""
        return self.request(
            self.data_base,
            "/v1/accounting/snapshot",
            params={"user": proxy_wallet},
            binary=True,
        )
