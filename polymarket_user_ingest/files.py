"""Legacy JSON and CSV file export helpers."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

from .models import ProgressCallback, ResolvedUser
from .utils import emit, safe_name


def atomic_write_text(path: Path, text: str) -> None:
    """Write text through a temporary file before replacing the target."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(f"{path.suffix}.tmp")
    tmp_path.write_text(text, encoding="utf-8")
    tmp_path.replace(path)


def atomic_write_bytes(path: Path, payload: bytes) -> None:
    """Write bytes through a temporary file before replacing the target."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(f"{path.suffix}.tmp")
    tmp_path.write_bytes(payload)
    tmp_path.replace(path)


def write_json(path: Path, payload: Any) -> None:
    """Write a JSON document with deterministic indentation."""
    atomic_write_text(path, json.dumps(payload, indent=2, ensure_ascii=False) + "\n")


def append_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    """Append API rows to a JSON Lines checkpoint file."""
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")


def write_csv_rows(path: Path, rows: list[dict[str, Any]]) -> None:
    """Write dictionaries to CSV while preserving first-seen field order."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(f"{path.suffix}.tmp")

    if not rows:
        tmp_path.write_text("", encoding="utf-8")
        tmp_path.replace(path)
        return

    fieldnames: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                fieldnames.append(key)

    with tmp_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            normalized_row = {}
            for key, value in row.items():
                if isinstance(value, (dict, list)):
                    normalized_row[key] = json.dumps(value, ensure_ascii=False)
                else:
                    normalized_row[key] = value
            writer.writerow(normalized_row)
    tmp_path.replace(path)


def prepare_output_dirs(
    output_root: Path, resolved_user: ResolvedUser, run_slug: str
) -> dict[str, Path]:
    """Create and return the legacy export directory layout."""
    user_name = resolved_user.display_name or resolved_user.proxy_wallet
    run_dir = output_root / safe_name(user_name) / run_slug
    raw_dir = run_dir / "raw"
    table_dir = run_dir / "tables"
    raw_dir.mkdir(parents=True, exist_ok=True)
    table_dir.mkdir(parents=True, exist_ok=True)
    return {"run_dir": run_dir, "raw_dir": raw_dir, "table_dir": table_dir}


def write_rows_dataset(
    *,
    name: str,
    rows: list[dict[str, Any]],
    raw_dir: Path,
    table_dir: Path,
    raw_only: bool,
    progress: ProgressCallback | None,
) -> None:
    """Write one named legacy dataset as JSON and optionally CSV."""
    write_json(raw_dir / f"{name}.json", rows)
    if not raw_only:
        write_csv_rows(table_dir / f"{name}.csv", rows)
    emit(progress, f"write: {name} rows={len(rows)}")
