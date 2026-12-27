# Broker-free verification

The packaged fixture runs Java BSS, Java MBDC, a separate Sentinel contract process, a controllable mock and disposable PostgreSQL, TimescaleDB, Kafka and Redis. The fixture broker and applications share an internal Docker network. Only a separate forwarding process binds loopback ports. The mock records rejected unexpected operations and the test fails on any prohibited route or WebSocket action. All sessions, control messages, instruments and market data in this test are synthetic.

## Phase 10A offline qualification

See [scope, observations and limits](verification/VYT-E2E-10A/README.md). Use a clean, isolated Java 21 shell, Python with assertions enabled, local Docker, cached test images and synthetic configuration. Leave normal deployment variables unset. Keep `JAVA_HOME` and `keytool` on the Java 21 installation. Use a new evidence directory per attempt.

After the main `mvn -o -B clean verify` in BSS, run these supplemental groups from the BSS root. Each group uses a private temporary directory, generated credentials, loopback TLS, one disposable PostgreSQL instance and fresh scopes. The controlled Java clock is in test classes only. It does not change system time or ship in the executable jar.

```powershell
$run = Join-Path $env:TEMP ("bss-check-" + [Guid]::NewGuid())
foreach ($stage in @('startup','kite','dhan','time','ops','rev','burst','handover','noack')) {
    python -B verification/run_sessions.py "$run/$stage" $stage
    if ($LASTEXITCODE -ne 0) { throw "BSS fixture failed in $stage" }
}
```

Repeat the packaged upgrade, cutover and recovery procedures below against clean, dedicated projects. The recovery exercise now continues through database, Redis, Kafka and application restarts. A stopped process with an unresolved socket claim requires explicit fencing after peer closure. Use a Docker Compose version supporting `start --wait`.

After the MBDC verification has generated classes, test classes and Surefire reports, run the focused cross-service fixtures. Use a trusted local MBDC checkout and dependency cache. The driver reads the tested classpath and compiles only its own helpers into temporary storage. The cache scenario additionally requires a locally available Redis image.

```powershell
python -B verification/run_cross.py ../Market-Broker-Data-Cluster "$run/cross" cache tie capacity rates roles shift
if ($LASTEXITCODE -ne 0) { throw "BSS and MBDC fixture failed" }
```

These probes launch the packaged BSS with MBDC components and synthetic peers. The complete application startup, migration, rollback and restart evidence comes from the separate Compose drivers.

## Prepare artifacts

Build the reviewed legacy S1 release from `136c1f8137abed3a53a4a896a983cac57a8e9db9` in a separate checkout or source archive. This artifact exercises route availability and process fencing. Its login URL is read locally during the fixture. No legacy broker callback is invoked in the final procedure.

```powershell
# From BSS.
mvn -B clean verify
# From each S1 checkout, build its own JAR.
mvn -DskipTests package
# Back in BSS, substitute absolute paths to the two built JARs.
.\verification\prepare.ps1 -S1Jar C:\fixture\upgraded\market-data-service-1.0.0-SNAPSHOT.jar `
  -LegacyJar C:\fixture\legacy\market-data-service-1.0.0-SNAPSHOT.jar
python -B verification/run_acceptance.py --phase all
```

To resume a phase, inspect `fixture-output/acceptance.jsonl` and the running fixture. Valid phases are `migration`, `issuance`, `consumers`, `data_and_restart`, `restarts`, `faults`, `audit` and `rollback`. Keep the fixture PostgreSQL and Kafka state for review. Stop only the disposable project when finished.

```powershell
docker compose --env-file verification/fixture.env -f verification/compose.yml --profile legacy stop
```

The mock provides a volume of invented instrument definitions sufficient for MBDC's existing cold-start validator, including its NIFTY and BANKNIFTY benchmark definitions. The live smoke emits a bounded binary LTP packet for a fixture equity and compares the canonical mapping, price and instrument across the normalized event and SQL record. The historical check invokes MBDC's normal backfill endpoint and observes the broker generation on the corresponding mock candle request.

## Acceptance ledger

All results below use controlled mock or broker-free tests. [Packaged evidence and checksums](../verification/evidence/2026-12-18/)

| Check | Disposition |
| --- | --- |
| BSS-01 | Pass. One durable generation from one exchange. Two concurrent duplicates observed exchange in progress and a completed replay returned the committed outcome. |
| BSS-02 | Pass. Packaged S1 and an independent Sentinel process used the same binding and generation on distinct sockets. |
| BSS-03 | Pass. Independent subscriptions, unsubscriptions and a consumer stop left the other socket and central session intact. |
| BSS-04 | Pass. BSS, S1 and Sentinel restarted and resumed the committed generation without another exchange. |
| BSS-05 | Pass. Packaged startup reconciliation plus S1 tests for missed and out-of-order generations. |
| BSS-06 | Pass. Timeout, connection loss, 429, 5xx and untyped 403 produced degradation. Typed rejection and hard expiry stopped credential use. |
| BSS-07 | Pass. Competing intents and callbacks were serialized. A lost response and injected PostgreSQL failure advanced no generation and withheld the prior credential. |
| BSS-08 | Pass. Wrong account and application evidence, incompatible service identity, missing authorization and replay were rejected. |
| BSS-09 | Pass. A late profile result could not invalidate the replacement generation. Local withdrawal, unknown logout and confirmed broker logout drained both consumers with distinct outcomes. |
| BSS-10 | Pass. Bounded cache during BSS outage, closure at the local deadline, recovery on reconciliation and refusal after hard expiry or known rejection. |
| BSS-11 | Pass. The competing process was denied. The mock observed a peak of two sockets under the ceiling of three. Crash residue blocked replacement until the exact old claim was fenced. |
| BSS-12 | Pass. S1 normal historical backfill used the authorized BSS generation. S1's gateway, restricted replay, manifest and provider regressions were exercised in its suite. |
| BSS-13 | Pass. A fixture LTP packet produced matching normalized Kafka and TimescaleDB records with the expected price and canonical instrument ID. |
| BSS-14 | Pass. The packaged legacy route was reachable only during its issuer window. Its process was fenced before BSS issuance. Rollback fenced BSS before restoring the legacy process and retained the BSS generation. |
| BSS-15 | Pass. Source, packaged classes and runtime mappings and beans showed the removed S1 owner paths. The legacy auth migration and table were retained. |
| BSS-16 | Pass. Eight route probes, no-store response checks, ciphertext inspection and corruption rejection passed. Echoed fixture credentials were absent from application logs and prohibited broker calls were zero. |
| BSS-17 | Pass. BSS and S1 packaged builds and regression gates completed. The evidence records exact executed and conditional populations. |
| BSS-18 | Pass. Source inventory, runbooks, configuration, artifact identities and checksummed evidence accompany the two Git publications. |

## BSS-01R recovery fixture

Use a fresh disposable project. Stop the previous fixture first if it uses the same loopback ports. The recovery profile gives two slots to MBDC and one to Sentinel. MBDC runs one active connection with a generated NIFTY-first manifest for invented instruments.

```powershell
# From BSS. Build bss:fixture-1.0.0 from this repository if the verified fixture image is absent.
python -B verification/make_recovery_manifest.py
python -B verification/test_sentinel_upgrade.py
New-Item -ItemType Directory -Force fixture-output/mbdc
Copy-Item -LiteralPath C:\fixture\s1\market-data-service-1.0.0-SNAPSHOT.jar -Destination fixture-output/mbdc/app.jar
docker build --pull=false -f verification/jar.Dockerfile -t mbdc:bss01r-fixture fixture-output/mbdc
$env:BSS_FIXTURE_ISSUER = 'true'
docker compose --project-name bss01r-fixture --env-file verification/fixture.env -f verification/compose.yml -f verification/compose-recovery.yml up -d bss mbdc probe sentinel
python -B verification/run_recovery.py --phase all
docker compose --project-name bss01r-fixture --env-file verification/fixture.env -f verification/compose.yml -f verification/compose-recovery.yml stop
```

The runner saves events in `fixture-output/recovery`. To resume a named phase, verify the preceding ledger rows and inspect the running mock and its gates. Preserve a copy of any failed attempt before resuming. The evidence distinguishes an offer without a subscribed S1 socket from a frame written to a retired socket. [Source review](RECOVERY_REVIEW.md) · [Recovery evidence](../verification/evidence/2026-12-18-recovery/)

## Gates

```powershell
# S1 main module, including the opt-in embedded Kafka and PostgreSQL recovery case.
mvn -o '-Dmbdc.recovery.kafka-test=true' test
# Standalone data-lake module and shaded artifact.
mvn -o -f flink-datalake/pom.xml test package
# BSS.
mvn -B clean verify
```

The standalone S1 context test requires explicit isolated datasource and Redis properties. The packaged fixture checks full-context startup and real dependencies. The optional Flink bounded archive test requires an explicit loopback Kafka endpoint. The [evidence bundle](../verification/evidence/) records which tests ran and the dispositions of conditional cases. The existing NIFTY F.4/F.4R power-loss, quote latency and downstream authority gates stay in the [release status](https://github.com/vishalsgite/Market-Broker-Data-Cluster/blob/main/docs/01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary).

## Targeted live evidence

The BSS-01L production-endpoint smoke used one owner-completed login, one S1 connection and the 32-instrument NIFTY pin. All 19,411 accepted Kafka identities matched TimescaleDB over nine minutes. The later isolated gateway shutdown released its claim and preserved the session generation. Sentinel's independent consumer results remain broker-free. Production rollout still requires the deployment runbook and the existing durability, quote latency and downstream authority gates. [BSS-01L live report](https://github.com/vishal-gite/market-data-service/blob/cb2dff58837a7dd39e8ca853083e763ab9f3fbd5/docs/08-testing/BSS_LIVE_VERIFICATION.md) · [Engineering closure](https://github.com/vishal-gite/market-data-service/pull/1)

## VYT-E2E-09 isolated verification

Starting revision `0e650e4fbe1fa72a6f28433f3ee3e44f31c89f40`. Application pair [BSS](https://github.com/vishalsgite/broker-session-service/commit/02c7921f427627d200899819b64c7b5059586708) and [MBDC](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/fb1bf416c297cde3eeb837dbbd7eb052e786e3d8). The BSS jar exercised here had SHA-256 `fc681132e75a2a24919fc014e9e5cdd50c97ca21ced283303753bb1c72611068`. Tests used disposable infrastructure only.

* `mvn -o -B clean verify` passed all five tests, three Kite and two Dhan. No failures or skips. The Dhan test caught a repeated consent GET on HTTP 503 with Retry-After zero. A single-use request guard now prevents the second network exchange and retains the unknown outcome. Duplicate JSON keys and malformed grants also fail closed.
* `python -B verification/test_sentinel_upgrade.py` passed four tests. Build the jar image using `verification/jar.Dockerfile` with the BSS jar named `app.jar` in a fresh build context, tag it `bss:e2e09-fixture`, and run `python -B verification/run_upgrade.py` from BSS. Use Docker Compose with override support, cached fixture images, free loopback ports 28443, 28098 and 28099, and an empty bss09-fixture project. The driver removes only its own disposable resources.
* The upgrade driver used the new jar with Flyway target 1 to create a populated V1 schema. Four concurrent callbacks gave one exchange. Updating to V2 preserved issuer and generation, login intent, exact encrypted session, live claim and three consumer allocations. All three credential reads matched, history socket claim returned 409 and the gateway claim released. The Sentinel contract process reconnected on generation 2.
* `verification/run_acceptance.py --phase all` exited 0 with 32 records. The legacy cutover and rollback used the isolated legacy image. The new pair agreed on test token 421633, price 123.45 and canonical ID `af53e83d-4828-3838-8abb-a31f1311af36` in TimescaleDB and Kafka. The historical check proves a matching-generation request only. MBDC, BSS and the Sentinel contract restarted without exchanging another token. A competing claim returned 409, transport high-water was two, and both feeds closed at the outage deadline. Identity mismatch, ambiguous exchange, persistence failure, rotation, local withdrawal and mock logout ran. The audit checked eight routes and reported zero exposed fixture credentials and zero prohibited broker requests. Rollback preserved generation 9 with zero legacy exchanges.
* For coexistence the run changed only Compose project, local image tags and loopback host ports from 18xxx to 38xxx in a scratch copy. Earlier attempts exposed database startup timing, a master wait shorter than initial mapping and a scheduled reconciliation of the temporary subscription. Wait for disposable database readiness. The fixture now waits for an applied mapping and a closed minute within it, limits selection to NIFTY and India VIX, isolates the manual subscription check and records the stopped process fence under V54. No historical authority is backdated on V62.
* [Managed integration runs](https://github.com/vishalsgite/Market-Broker-Data-Cluster/blob/main/docs/verification/VYT-E2E-09/README.md) used real packaged BSS processes with local provider responses. No production identity, live operator challenge, paid entitlement or downstream service was exercised.
