"""Compatibility script for invoking the package CLI."""

from __future__ import annotations

import sys

from polymarket_user_ingest.cli import main

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
