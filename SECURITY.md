# Security Policy

## Reporting a Vulnerability

Report security issues privately to the repository owner (do not open a public
issue). Include affected files, a description, and a minimal reproduction.

## Secrets

- **Never commit secrets.** Dhan access tokens are kept in process memory for
  the current session only and are **not** persisted to browser `localStorage`.
  Re-enter the token after reloading the page.
- The local server (`dhan_mm_server.py`) holds credentials in memory and masks
  tokens in any status output.

## Network Exposure

Run the dashboard on localhost. Do not expose the dashboard or server to the
public internet — it has no authentication and is intended for local analysis
only.

## Data

Static weights and leader data are market metadata for research. Validate
sources and dates before relying on them for decisions.