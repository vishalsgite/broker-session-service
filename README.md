# Broker Session Service

Broker Session Service (BSS) is the central session owner for a configured Kite Connect account and API application. Market Broker Data Cluster (MBDC, Service 1) and the future NIFTY 50 Sentinel can read the same committed generation while operating their own instruments, subscriptions and WebSockets.

BSS handles manual operator login, callback correlation, token exchange, exact account and API-key verification, encrypted PostgreSQL storage, validation and deliberate logout. BSS exposes session metadata and authorized market-data credentials through [the v1 contract](docs/API.md). It holds no subscriptions and exposes no order endpoints.

- [Architecture and ownership decision](docs/ADR-001.md)
- [Configuration and secrets](docs/CONFIGURATION.md)
- [Manual login, migration and rollback](docs/OPERATIONS.md)
- [Broker-free acceptance and evidence](docs/VERIFICATION.md)

## Build

Java 21 and Maven 3.9 are required. BSS uses Spring Boot 4.1.3 and PostgreSQL 16. Its HTTP contract interoperates with S1's Spring Boot 3.3.2 build.

```powershell
mvn -B clean verify
docker build -t broker-session-service:1.0.0 .
```

Prepare the dedicated database schema, TLS material and untracked settings using [configuration](docs/CONFIGURATION.md). Build and start the disposable no-egress stack with [the verification instructions](docs/VERIFICATION.md). Use [the cutover sequence](docs/OPERATIONS.md#migration) before enabling the issuer.

With the production example hostname, the manual login starts with `POST https://bss.example.internal:8443/owner/v1/kite/login` and returns an operator-only Kite login URL. Register `https://bss.example.internal:8443/callback/v1/kite` for the configured API key. Follow the [manual browser handoff](docs/OPERATIONS.md#manual-login) at the authorized deployment hostname.

**LIVE BROKER ACCEPTANCE NOT RUN.** The checked-in fixture uses invented credentials and packets on a no-egress network.
