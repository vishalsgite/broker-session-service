# Broker-free verification

The packaged fixture runs Java BSS, Java MBDC, a separate Sentinel contract process, a controllable mock and disposable PostgreSQL, TimescaleDB, Kafka and Redis. The fixture broker and applications share an internal Docker network. Only a separate forwarding process binds loopback ports. The mock records rejected unexpected operations and the test fails on any prohibited route or WebSocket action. All sessions, control messages, instruments and market data in this test are synthetic.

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

## Gates

```powershell
# S1 main module, including the opt-in embedded Kafka and PostgreSQL recovery case.
mvn -o '-Dmbdc.recovery.kafka-test=true' test
# Standalone data-lake module and shaded artifact.
mvn -o -f flink-datalake/pom.xml test package
# BSS.
mvn -B clean verify
```

The standalone S1 context test requires explicit isolated datasource and Redis properties. The packaged fixture checks full-context startup and real dependencies. The optional Flink bounded archive test requires an explicit loopback Kafka endpoint. The [evidence bundle](../verification/evidence/) records which tests ran and the dispositions of conditional cases. The existing NIFTY F.4/F.4R power-loss, quote latency and downstream authority gates stay in the [release status](https://github.com/vishal-gite/market-data-service/blob/main/docs/01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary).

**LIVE BROKER ACCEPTANCE NOT RUN.** Production rollout requires the owner-approved manual Kite login, TLS and service-identity configuration, and the actual consumer socket and subscription checks in the deployment runbook.
