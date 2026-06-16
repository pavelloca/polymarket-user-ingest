# Contributing

Thanks for improving Polymarket User Ingest.

## Development setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Run the test suite:

```bash
python3 -m unittest discover
```

Run linting when `ruff` is installed:

```bash
ruff check .
ruff format --check .
```

## Pull request expectations

- Keep changes focused and reviewable.
- Add or update tests for parser, schema, and CLI behavior changes.
- Do not commit local `output/` exports, `.env` files, or credentials.
- Do not add authenticated trading, cancellation, withdrawal, bridge, or fund-moving behavior as incidental verification.
- Treat Polymarket API responses as external data: validate shape before relying on fields.

## Project principles

- Public data ingestion should work without private keys or API secrets.
- ClickHouse is the primary sink; file export is a compatibility/debugging path.
- Preserve raw API payloads where possible so upstream schema changes do not silently destroy data.
- Prefer boring, explicit code over clever abstractions.

