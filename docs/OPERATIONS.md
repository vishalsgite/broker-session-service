# Operations

The original instructions below apply to Kite. See the [Dhan section](#dhan-operation) for its provider-specific requirements.

## Start

Prepare the BSS schema, application role, TLS material and settings from [configuration](CONFIGURATION.md). The defaults start with issuance fenced. Run from the BSS checkout against the intended database and network.

```powershell
mvn -B clean verify
docker build -t broker-session-service:1.0.0 .
docker run -d --name broker-session-service --env-file .env --network broker-session-net `
  --mount 'type=bind,source=C:\secure\bss.p12,target=/run/secrets/bss.p12,readonly' `
  -p 8443:8443 broker-session-service:1.0.0
```

Use a versioned image and an operator-managed network with connectivity to the approved PostgreSQL instance and Kite API. Replace the example certificate mount path with the approved secret location. Database readiness is `GET /actuator/health/readiness`. The owner can check usable-session readiness at `GET /actuator/health/session` or inspect the lifecycle at `GET /owner/v1/kite/status`. Before manual login the expected lifecycle state is `WAITING_FOR_AUTH`. MBDC exposes a separate protected session status and a connectivity status.

## Manual login

With the example production origin, register exactly `https://bss.example.internal:8443/callback/v1/kite` in the Kite developer console for the configured key. Replace the hostname and port with the deployed `BSS_PUBLIC_BASE` when registering. Check TLS trust from the operator's browser and route the callback directly to BSS.

The operator starts the attempt with **POST `https://bss.example.internal:8443/owner/v1/kite/login`**. Use an authenticated REST client or PowerShell. Keep the returned URL private. Open it in an interactive browser during the attempt lifetime. Enter the broker's password, PIN, OTP/TOTP and CAPTCHA manually if prompted. Kite returns the browser to the registered callback. The callback response reports the attempt result and, after a committed exchange, the generation. Confirm that `GET /owner/v1/kite/status` shows the new generation and that MBDC and Sentinel reconcile to it. [Kite login flow](https://kite.trade/docs/connect/v3/user/)

```powershell
$bssBase = 'https://bss.example.internal:8443'
$bssProtected = Read-Host 'BSS owner bearer' -AsSecureString
$bssBearer = [System.Net.NetworkCredential]::new('', $bssProtected).Password
$bssHeaders = @{ Authorization = "Bearer $bssBearer" }
$bssAttempt = Invoke-RestMethod -Method Post -Uri "$bssBase/owner/v1/kite/login" -Headers $bssHeaders
Start-Process $bssAttempt.loginUrl
```

Close the callback tab after checking the result. Clear the transient shell variables when finished with the owner operation.

```powershell
Remove-Variable bssAttempt,bssHeaders,bssBearer,bssProtected
```

## Expiry and degradation

Schedule the next manual login around the Indian trading session. The BSS deadline uses 06:00 India time on the next day bounded from the start of the intent. A new login temporarily withholds the old generation during exchange. A returned generation is usable only after its database transaction commits. A repeated completed callback returns the recorded attempt outcome.

Transport faults, rate limiting and upstream 5xx may give `DEGRADED`. Inspect `validatedAt` and `usableUntil`. A locally authorized cache can last until the earliest configured contact, validation or hard expiry deadline. A typed rejection stops use during the next reconciliation. Restart BSS with the same database and key. Reconcile with the broker via the normal validation check.

## Unknown exchange or logout

A Kite response with duplicate JSON members or trailing content cannot establish a successful operation, even when its HTTP status indicates success. Treat an ambiguous exchange or logout as an unknown outcome.

Inspect the operation UUID in owner status. An upstream effect may have happened even if its response was lost. BSS withdraws the prior credential and blocks issuance pending acknowledgement. Wait for the bounded outbound attempt to finish and physically stop or fence any suspended issuer replica that could still execute it. The owner can inspect or end the broker session through official manual controls if required. Once the old attempt is externally fenced, submit `POST /owner/v1/kite/recover` with its UUID. Start a fresh attempt. Replaying the old callback returns its recorded outcome.

## Withdrawal and logout

Choose `LOCAL` at `POST /owner/v1/kite/revoke` with the currently observed generation to withdraw access centrally. Choose `BROKER` to request explicit Kite API session invalidation for that generation. BSS reports `BROKER_REVOKED` only when Kite confirms success. If logout is uncertain, follow the unknown-operation procedure. Consumer unsubscribe, disconnect or ordinary shutdown leaves the session alone. [Kite logout](https://kite.trade/docs/connect/v3/user/#logout)

## Socket recovery

List claims with `GET /owner/v1/kite/socket-owners`. Clean shutdown releases a claim after confirmed transport closure. For an isolated verification retirement, keep BSS and data dependencies available, allow the consumer to drain and exit, then reconcile committed observations and confirm its claim is empty. Read `GET /owner/v1/kite/status` to confirm the retained generation. Keep the database, Kafka logs, volumes and verification evidence. If an old process crashed, timed out during closure or lost BSS during shutdown, fence it externally and establish that its sockets have closed. Compare its recorded process UUID and use `POST /owner/v1/kite/socket-owner/fence` with `consumerId` and `instanceId`. Start the replacement with the same allocated service identity. Clear the separate MBDC database gateway claim only through its existing fenced runbook. An elapsed claim time alone cannot authorize another process.

Before opening an upgrade, MBDC charges it against its BSS allocation. An abnormal socket error, ambiguous upgrade or close timeout can keep the charge after the socket stops carrying data. MBDC may reconnect when a separately allocated slot is available. If every slot is charged, it waits for a peer close or externally fenced recovery. A delayed peer close returns the slot. An ordinary socket recovery keeps the current session generation.

## Migration

1. Build and verify the BSS and upgraded MBDC images. Stage BSS with `BSS_ISSUER_ENABLED=false`. Keep the incumbent database, Kafka, Redis and archive storage attached to their existing owners.
2. Stop and fence the old MBDC app or its issuing process. Remove access at the proxy to the retired `/api/v1/auth/kite/*` routes, including the old registered callback. Confirm the process is stopped and direct calls cannot reach it. Perform the existing MBDC gateway claim compare-and-delete procedure before a replacement gateway starts.
3. Start the new S1 image with the expected scope and its separate BSS consumer credential. Check `GET /api/v1/broker-session/kite/status` and connectivity with the MBDC REST bearer. Confirm that the retired owner routes are absent and that startup reports waiting if no BSS session exists.
4. Register the BSS callback at Kite. Recreate the BSS process with issuance enabled. The owner completes a fresh manual login. Compare generation and usable deadlines for both consumers and check their independent sockets and subscriptions.
5. Preserve the old S1 session records and migrations for prior-release evidence. This procedure starts with a fresh BSS session.

Deployment command forms for an approved maintenance window follow. Render the new S1 Compose configuration with its deployed project and manifest before applying the commands.

```powershell
docker compose -p <s1-project> stop app
docker compose -p <s1-project> ps -a app
# Apply the MBDC gateway fence and verify the retired route at ingress.
docker compose -p <s1-project> up -d --no-deps app
# Restart BSS with BSS_ISSUER_ENABLED=true through its versioned deployment configuration.
```

The first two S1 commands apply to the old checkout and the final S1 command to the verified upgraded image and configuration. [MBDC gateway runbook](https://github.com/vishalsgite/Market-Broker-Data-Cluster/blob/main/docs/09-operations/RUNBOOKS.md#single-live-gateway-and-historical-replicas)

## Rollback

Quiesce the new consumer and its sockets. Fence BSS issuance on every replica and block the BSS callback ingress before restoring any old issuer. Verify that the old gateway is fenced and clear its exact recorded claim if applicable. Use the reviewed prior S1 artifact and its owner-managed secret settings. Register the prior callback only after BSS is fenced. Have the operator create a fresh session for the restored release. Keep the current BSS database state through rollback. Capture both generation and issuer state before any further cutover.

```powershell
docker compose -p <s1-project> stop app
docker stop broker-session-service
# Verify BSS callback and issuing routes are unreachable and apply the MBDC gateway fence.
docker compose -p <s1-project> -f <prior-release-compose> --env-file <prior-release-secrets> up -d --no-deps app
```

The disposable rehearsal uses real packaged artifacts and a mock broker inside the fixture network. [Verification](VERIFICATION.md)

## Dhan operation

Fence previous acquisition and any prior issuer. Verify TLS, scope, slot approvals and credential redaction before enabling the authorized issuer. Follow [Dhan v1](API.md#dhan-v1). Enter all challenges yourself. Copy the returned tokenId privately into the authenticated operator channel. Suppress callback queries, header and body logging at every hop. In MANUAL mode use the original deadline supplied to the operator. The profile must confirm the expected client and any reported app identity. A provider deadline can shorten the grant. An unavailable profile during initial exchange cannot issue a credential.

Replace by a fresh owner attempt before the safety margin. BSS performs no automatic renewal. On ambiguous exchange, stop issuance, reconcile at the provider, fence affected consumers and use the existing owner recovery procedure. Only release a stuck claim after positively fencing the old process and broker sockets. Restore the previous deployment only after withdrawing and fencing Dhan. Preserve the schema and audit history. The default Kite deployment can continue independently.

Primary references checked 2026-12-25 IST include [generate consent](https://docs.dhanhq.co/api/v2/authentication/api-key-generate-consent), [browser handoff](https://docs.dhanhq.co/api/v2/authentication/api-key-browser-login), [consume](https://docs.dhanhq.co/api/v2/authentication/api-key-consume-consent), [SDK profile and app headers](https://github.com/dhan-oss/DhanHQ-py/blob/main/src/dhanhq/auth.py) and [renewal limited to active Dhan Web tokens](https://docs.dhanhq.co/api/v2/authentication/renew-token). Confirm the actual account's consent, profile fields, validity format, time zone and entitlements in a separately authorized test. No individual API logout guarantee was established.
