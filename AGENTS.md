# Broker Session Service agent instructions

This service is part of **Veryathis**. Develop from `C:\Users\vshls\Veryathis\broker-session-service` and publish through `origin` to [the primary GitHub repository](https://github.com/vishalsgite/broker-session-service). Keep owner-local configuration and evidence out of Git.

Start with [README](README.md), [session ownership](docs/ADR-001.md), [configuration](docs/CONFIGURATION.md), [operations](docs/OPERATIONS.md) and [verification](docs/VERIFICATION.md).

- The verified session-owner scope is frozen for ordinary development. Use the published baseline and explicit owner authorization for new maintenance.
- BSS owns one configured platform owner, broker provider, account and API application. The dedicated schema pins that binding and the application-wide socket allocations.
- Manual owner login flows through Kite's documented redirect. Keep passwords, PINs, OTP/TOTP and CAPTCHA owner-entered. Keep consumer credentials scoped to market-data use. No order, account automation, product signup or analytics belongs here.
- Use invented fixtures for tests. Run `mvn -B clean verify` and the packaged verification for lifecycle, authentication or contract changes. Keep live acceptance separate from fixture evidence.
- Keep tokens, API secrets, encryption keys, callback queries and broker diagnostic bodies out of logs, evidence and Git.
- Preserve generations and the monotonic revision across restart. Perform provider effects only after claiming a durable intent. Preserve ambiguous outcomes and require a fresh manual attempt after recovery.
- Add Flyway migrations for schema changes. Preserve S1's retained data and follow its fenced gateway replacement procedure.
- Persist work in the task checkpoint during long runs. Update the API, operations and acceptance documents when behavior changes.
