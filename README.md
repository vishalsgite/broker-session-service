# Broker Session Service

This service is part of **Veryathis**. Develop from `C:\Users\vshls\Veryathis\broker-session-service` and publish through `origin` to [the primary GitHub repository](https://github.com/vishalsgite/broker-session-service). Keep owner-local configuration and evidence out of Git.

Broker Session Service (BSS) runs once per provider binding. The default deployment owns Kite Connect. A separate [Dhan deployment](docs/CONFIGURATION.md#dhan-deployment) of the same jar has its own database binding, credentials and budget. Market Broker Data Cluster (MBDC, Service 1) and the future NIFTY 50 Sentinel can read the same committed generation while operating their own instruments, subscriptions and WebSockets.

BSS handles manual operator login, provider-specific exchange and identity checks, encrypted PostgreSQL storage, validation and local withdrawal. Kite also supports broker logout. BSS exposes session metadata and authorized market-data credentials through [the v1 contract](docs/API.md). It holds no subscriptions and exposes no order endpoints.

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

## VYT-E2E-09

See the [tested application pair and upgrade rehearsal](docs/VERIFICATION.md#vyt-e2e-09-isolated-verification) and [Dhan operator procedure](docs/OPERATIONS.md#dhan-operation). Operational approval and broker entitlements remain separate.

## Previous Kite verification

The verified session-owner scope is frozen for ordinary development. Owner-authorized maintenance and the documented deployment gates govern further changes.

The original Kite-only acceptance pins were BSS `262ff301cb42f79fbd3e12494f56ce6cd3cbd65c` and MBDC `c8bdbbdc230139776f937e9f690af272dd237f43`. Broker-free tests verified two independent consumers. BSS-01L verified the owner callback and one live S1 gateway on the 32-instrument NIFTY pin. S1 released its socket claim during the later graceful shutdown while BSS retained the active generation. The production gates for durability, quote latency and downstream authority remain open. [Live smoke evidence](https://github.com/vishal-gite/market-data-service/blob/cb2dff58837a7dd39e8ca853083e763ab9f3fbd5/docs/08-testing/BSS_LIVE_VERIFICATION.md) · [S1 integration and closure](https://github.com/vishal-gite/market-data-service/pull/1)

The merged MBDC main baseline for that run was `e0f561c65b5d952fd34f9f9aee60a17399172860`. Its complete source tree matches the approved PR head. The application commits above identify that historical pair. [Merged PR #1](https://github.com/vishal-gite/market-data-service/pull/1)

The future NIFTY 50 Sentinel has a separate machine identity and owns its own cash-equity subscriptions and socket lifecycle. [Sentinel consumer handoff](docs/API.md#sentinel-consumer-handoff)
