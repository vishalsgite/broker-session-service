# Configuration and secret ownership

The original instructions below apply to Kite. See the [Dhan section](#dhan-deployment) for its provider-specific requirements.

Use Java 21 and PostgreSQL 16. Provision a separate database or schema with its own role. BSS runs Flyway against the configured schema. Start replicas with identical scope and allocation settings.

```sql
-- Run in the dedicated BSS database under the database operator's role.
CREATE SCHEMA broker_session AUTHORIZATION bss_app;
```

Install the trusted site certificate and private key as a read-only PKCS12 keystore. BSS enforces HTTPS outside the disposable profile. Serve the callback hostname to the operator's browser. Restrict owner routes to the operator network and internal routes to consumers. Forward the exact callback path and query to BSS. Configure ingress and HTTP tracing to omit query parameters, authorization headers and request and response bodies, including failure logs. Use endpoint templates for proxy metrics.

| Setting | Owner and usage |
| --- | --- |
| `BSS_PLATFORM_OWNER`, `BSS_KITE_ACCOUNT`, `BSS_APPLICATION` | Platform owner identifier, expected Kite user ID and platform application identifier. BSS and consumers must agree. |
| `BSS_KITE_API_KEY` | BSS's configured Kite key. S1 checks it against its own `KITE_API_KEY` binding. |
| `BSS_KITE_API_SECRET` | Kite application secret. Set only in BSS. |
| `BSS_ENCRYPTION_KEY` | Base64 for 32 cryptographically random bytes. Set only in BSS and use the same key across restarts. Rotate with an explicit withdrawal and fresh manual session after fencing issuers. Preserve the old key securely for approved recovery. |
| `BSS_OWNER_TOKEN` | Independent operator bearer, 32–200 URL-safe characters. |
| `BSS_MBDC_TOKEN`, `BSS_SENTINEL_TOKEN`, `BSS_MBDC_HISTORY_TOKEN` | Distinct service bearers, 32–200 URL-safe characters. Set the selected consumer's value as `BSS_CONSUMER_TOKEN` in S1. |
| `BSS_JDBC_URL`, `BSS_DB_SCHEMA`, `BSS_DB_USER`, `BSS_DB_PASSWORD` | Dedicated PostgreSQL binding and permission. Use encrypted database transport where required and keep passwords out of JDBC URLs. |
| `BSS_TLS_KEYSTORE`, `BSS_TLS_PASSWORD`, `BSS_PORT` | TLS keystore URI, password and service port (8443 default). |
| `BSS_PUBLIC_BASE` | Exact HTTPS owner-facing origin. Append `/callback/v1/kite` for the Kite developer-console registration. |
| `BSS_KITE_API_BASE`, `BSS_KITE_LOGIN` | Validated production defaults `https://api.kite.trade` and `https://kite.zerodha.com/connect/login`. |
| `BSS_ISSUER_ENABLED` | Defaults to false. Enable after the old S1 issuer is fenced. |
| `BSS_CONNECTION_CEILING`, `BSS_MBDC_SLOTS`, `BSS_SENTINEL_SLOTS` | Default 3, 1 and 1. The sum is bounded by the configured ceiling. The historical identity has zero slots. Give MBDC two slots and Sentinel one when the gateway requires an allocated spare. Keep MBDC's desired active socket count at one. |
| `BSS_REQUEST_TIMEOUT`, `BSS_INTENT_LIFETIME`, `BSS_OPERATION_TIMEOUT` | Default 4 seconds, 5 minutes and 15 seconds. The operation deadline exceeds the single outbound request timeout. |
| `BSS_RECONCILE_INTERVAL`, `BSS_VALIDATION_INTERVAL`, `BSS_VALIDATION_RETRY` | Default 2 seconds, 30 seconds and 10 seconds. Failed validations use the bounded retry cadence. |
| `BSS_VALIDATION_MAX_AGE`, `BSS_EXPIRY_MARGIN` | Default 3 minutes and 15 seconds. Credentials stop being served at the earlier deadline. |

Use `.env.example` as the production template. Generate independent bearers from a cryptographic random source and provision them through a secret manager. A new account or application requires its own database namespace and migrations. To change the persisted socket allocation policy, fence all users and their transports, update the dedicated schema policy in an approved database change, then restart BSS with the matching settings.

S1 reads `BSS_URL`, `BSS_CONSUMER`, `BSS_CONSUMER_TOKEN`, `BSS_PLATFORM_OWNER`, `BSS_KITE_ACCOUNT`, `BSS_APPLICATION` and `KITE_API_KEY`. Set `KITE_WS_CONNECTIONS` within its BSS allocation. Historical-only workers use `BSS_CONSUMER=mbdc-history` and the historical credential. S1's market-data REST management bearer retains its existing separate purpose.

For local development use `verification/compose.yml`, `verification/fixture.env` and the `fixture` Spring profile. The profile permits HTTP between specifically named fixture services on a no-egress Docker network. The separate forwarding service publishes fixture ports to loopback. See [verification](VERIFICATION.md).

## Dhan deployment

Deploy the same jar behind a distinct TLS origin with a new database role and empty dedicated schema. Keep the existing Kite instance and credentials unchanged. Use the common database, TLS and validation settings above, with separate secret material. Example names for the Dhan instance follow.

```properties
SPRING_PROFILES_ACTIVE=dhan
BSS_PLATFORM_OWNER=<owner>
BSS_APPLICATION=<dhan-binding>
BSS_DHAN_CLIENT_ID=<numeric-client>
BSS_DHAN_APP_ID=MANUAL
BSS_DHAN_EXPIRY_ZONE=<confirmed-IANA-zone-if-no-offset>
BSS_PUBLIC_BASE=https://<dhan-session-host>
BSS_JDBC_URL=jdbc:postgresql://<host>/<database>
BSS_DB_SCHEMA=<dedicated_schema>
BSS_DB_USER=<dedicated-role>
BSS_DB_PASSWORD=<secret>
BSS_TLS_KEYSTORE=file:/run/secrets/<keystore>.p12
BSS_TLS_PASSWORD=<secret>
BSS_ENCRYPTION_KEY=<separate-base64-key>
BSS_OWNER_TOKEN=<owner-bearer>
BSS_MBDC_TOKEN=<gateway-bearer>
BSS_MBDC_HISTORY_TOKEN=<history-bearer>
BSS_CONNECTION_CEILING=<approved-shared-ceiling>
BSS_MBDC_SLOTS=<approved-gateway-allocation>
BSS_ISSUER_ENABLED=false
```

For individual API consent replace MANUAL with the public app ID and supply `BSS_DHAN_APP_SECRET` only here. Register the exact HTTPS callback ending in `/callback/v1/dhan`. Leave that secret unset for MANUAL. Unzoned provider expiry requires explicit zone confirmation. Set the operation timeout longer than two request timeouts. No Sentinel allocation applies to Dhan. The shared Dhan ceiling defaults to one and cannot exceed five. Reserve enough sockets for the approved roster before initializing the schema. Changing identity or allocation needs a fenced migration. Use distinct service bearers across deployments and never use the fixture profile outside a disposable test.
