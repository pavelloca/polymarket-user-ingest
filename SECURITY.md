# Security Policy

## Supported versions

Security fixes are handled on the latest released version.

## Reporting a vulnerability

Please report security issues privately to the project maintainer before opening
a public issue. Include:

- affected version or commit;
- reproduction steps;
- impact assessment;
- any relevant logs with secrets removed.

## Secrets and credentials

This project is designed to ingest public Polymarket data by default. Do not
commit private keys, seed phrases, CLOB API credentials, ClickHouse passwords,
cookies, bearer tokens, or `.env` files.

Authenticated Polymarket endpoints should be added only behind explicit CLI
configuration and tests that prove secrets are not printed or logged.

