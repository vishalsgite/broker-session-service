# BSS v1 API

The original instructions below apply to Kite. See the [Dhan section](#dhan-v1) for its provider-specific requirements.

The API uses JSON over HTTPS. All replies carry `Cache-Control: no-store`. Authenticate with `Authorization: Bearer <credential>`. Owner credentials and each consumer credential are provisioned separately. BSS resolves the consumer identity from the credential. Every consumer is bound to the configured scope. Credentials from a redeployed service need the same account, application and public Kite API-key binding.

| Method and path | Identity | Effect |
| --- | --- | --- |
| `GET /actuator/health/liveness` | Probe | BSS process liveness |
| `GET /actuator/health/readiness` | Probe | BSS process and database readiness |
| `GET /actuator/health/session` | Owner | Usable session readiness |
| `GET /owner/v1/kite/status` | Owner | Lifecycle metadata including the operation UUID for manual recovery |
| `POST /owner/v1/kite/login` | Owner | Opens a short-lived intent and returns `attemptId`, `expiresAt` and `loginUrl` |
| `GET /callback/v1/kite` | Correlated callback | Consumes the documented Kite correlation and one-use request token. Returns `attemptId`, `outcome` and optional `generation` |
| `POST /owner/v1/kite/revoke` | Owner | Accepts `{"generation":14,"mode":"LOCAL"}` or mode `BROKER` |
| `POST /owner/v1/kite/recover` | Owner | Acknowledges an unknown operation using `{"operationId":"<uuid>"}` after fencing and manual recovery |
| `GET /owner/v1/kite/socket-owners` | Owner | Lists nonsecret allocation and process-claim coordinates |
| `POST /owner/v1/kite/socket-owner/fence` | Owner | Compares and releases a fenced process by `consumerId` and `instanceId` |
| `GET /internal/v1/kite/status` | Consumer | Current metadata and its authorized allocation |
| `GET /internal/v1/kite/credentials?generation=14` | Consumer | Market-data credentials for the exact current, usable generation |
| `POST /internal/v1/kite/recheck` | Consumer | Requests a rate-bounded central profile check for a generation after a typed token rejection |
| `POST /internal/v1/kite/socket-owner` | Consumer | Claims its bounded allocation with `{"instanceId":"<uuid>"}` |
| `POST /internal/v1/kite/socket-owner/release` | Consumer | Releases its matching process claim after confirmed closure |

An anonymous caller receives 401 on protected paths. A valid identity with the wrong role receives 403. A fenced issuer returns 503 for owner issuance and revocation operations. A conflicting intent, generation or process claim returns 409 with a stable code. Invalid callback correlation, replay and malformed input return 400.

## Metadata

```json
{
  "session": {
    "scope": {"owner":"owner-id","provider":"KITE","account":"ACCOUNT","application":"app-id"},
    "revision": 42,
    "generation": 14,
    "sessionId": "11111111-2222-4333-8444-555555555555",
    "state":"ACTIVE",
    "expiresAt":"2026-12-19T00:30:00Z",
    "validatedAt":"2026-12-18T09:00:00Z",
    "checkedAt":"2026-12-18T09:00:00Z",
    "usableUntil":"2026-12-18T09:03:00Z",
    "usable":true,
    "operationId":null
  },
  "consumerId":"mbdc",
  "socketSlots":1
}
```

A credential response contains `status` with the same structure, `apiKey` with the expected public application key and `accessToken` with the opaque Kite token. Neither the API secret nor the encryption key is returned. Owner status and callbacks return metadata only. The login URL is sensitive until its intent expires.

`WAITING_FOR_AUTH` has generation zero and no session UUID. `EXCHANGING` and `REVOKING` withhold credentials. Unknown operations use `EXCHANGE_UNKNOWN` or `REVOKE_UNKNOWN` and carry an operation UUID. `DEGRADED` can stay usable until the published deadline. `EXPIRED`, `INVALID`, `SUPERSEDED`, `LOCAL_WITHDRAWN`, `REVOKED` and `CORRUPT` are terminal for that generation. `SUPERSEDED` remains in history after the current generation advances.

## Reconciliation

Concurrent recheck hints for the same generation share the central validation and its deadline. A hint alone does not extend a grant.

Poll at startup and on a bounded interval. Ignore lower revisions and generations. Clear the current credential immediately on an authoritative withholding or terminal state, an authorization or binding failure, or a typed rejection of the generation in use. Fetch an exact generation again when the metadata changes. A consumer may use a cached authorized credential while both its last authorized contact and last verification are within configured bounds and the hard expiry and server deadline are in the future. A disconnected consumer learns an external revocation on its next successful reconciliation.

A broker logout can return `BROKER_REVOKED`, `ALREADY_INVALID`, `BROKER_REJECTED` or `REVOKE_UNKNOWN`. A local withdrawal returns `LOCAL_WITHDRAWN` and makes no broker logout request. Broker logout invalidates the shared API session. Kite's official web and mobile sessions have their own logout controls. [Kite logout](https://kite.trade/docs/connect/v3/user/#logout)

## Sentinel consumer handoff

The broker-free Sentinel fixture demonstrates a second process consuming the same generation as S1 on a separate socket. A future NIFTY 50 Sentinel deployment needs the following:

- Use the dedicated `sentinel` service bearer provisioned through `BSS_SENTINEL_TOKEN`. Configure the expected platform owner, Kite provider, account, application and public API-key identity. Use authenticated HTTPS with hostname and certificate validation. Store the bearer and returned access token in the consumer's secret and runtime boundaries, and redact credential headers, payloads and WebSocket queries.
- Start with `GET /internal/v1/kite/status`. Fetch credentials only for the exact usable generation. Reconcile on a bounded schedule, reject stale revisions and preserve the local validation-age and hard-expiry limits. When BSS withholds a generation or the token is confirmed invalid, retire that generation and its socket. An owner completes any required manual login through BSS.
- Provision a positive `BSS_SENTINEL_SLOTS` allocation alongside S1 under the shared application ceiling before opening a socket. Claim it with a unique process UUID. Count unconfirmed transports against that claim. Release through `/internal/v1/kite/socket-owner/release` after confirmed closure. Use the fenced recovery procedure if closure or the release remains uncertain.
- Use the service's own authorized NIFTY 50 constituent cash-equity scope, reference mapping, subscriptions and reconnect policy. Limit broker egress to market-data operations because Kite's shared token carries its broker-side capability. Keep the TOTP, API secret, token exchange and operator routes within the owner-controlled BSS workflow.

The BSS-01L live sample allocated one slot to S1 and zero to Sentinel. Sentinel's live scope, connection budget and end-to-end deployment require a separate owner-approved acceptance. [Configuration](CONFIGURATION.md) · [Socket recovery](OPERATIONS.md#socket-recovery)

## Dhan v1

On the Dhan deployment use the corresponding `/owner/v1/dhan` and `/internal/v1/dhan` routes. Kite routes are denied. The consumer status and credentials envelopes keep the existing schema with provider DHAN and an application identifier or MANUAL in `apiKey`. Only mbdc and mbdc-history are provisioned. The latter has zero sockets. Owner and consumer authentication use separate bearers.

1. The owner sends `POST /owner/v1/dhan/login` and retains `attemptId` and the deadline. For API consent the response also contains the private login URL. The browser returns to `GET /callback/v1/dhan`, an informational endpoint with no credential effect.
2. The authenticated owner sends `POST /owner/v1/dhan/exchange` over TLS, with exactly one of these JSON shapes.

```json
{"attemptId":"<pending-uuid>","tokenId":"<returned-once>"}
```

```json
{"attemptId":"<pending-uuid>","accessToken":"<owner-provisioned>","expiresAt":"<original-expiry-in-UTC>"}
```

3. Only COMMITTED followed by usable, matching status permits consumption. Identical exchange retries return the recorded attempt. Ambiguity blocks issuance until external reconciliation and authenticated recovery with the operation ID. `POST /owner/v1/dhan/revoke` accepts LOCAL, and rejects BROKER with HTTP 400. Treat local withdrawal as loss of permission in BSS. The broker token may still exist.
