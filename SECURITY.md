# Security

This module is a client library and a small command. It holds no secrets: the ingest token is only ever read from the caller's environment (`PULSE_TOKEN`), never from a flag, a file or a default, and it is never logged.

**Reporting a vulnerability:** please do not open a public issue. Use GitHub's private vulnerability reporting (the repository's Security tab, then "Report a vulnerability").

Things this project promises, and will treat as bugs if broken:

- The token never appears in output, errors, reports or process arguments.
- The client never blocks, panics or crashes the program using it.
- `pulse-run` never changes the wrapped command's exit status because of a reporting problem, and never sends the command's output.
