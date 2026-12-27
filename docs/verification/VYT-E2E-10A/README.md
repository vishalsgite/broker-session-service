# VYT-E2E-10A — Broker Session Service

The offline scope covers the BSS process, the MBDC consumer and the Sentinel contract fixture. Each provider still uses a separately bound BSS deployment and store. No live authorization, broker account, entitlement, downstream deployment or exchange coverage was tested.

Baseline `bda411d2091f7c61105bc6b8afad8f5b60342911`. Java 21 full verification produced the BSS jar SHA-256 `73e987cffd658d059d27287dbe1550d5808e9c1cb82ed4a401e1a02a5240df2b`. See [reproduction commands](../../VERIFICATION.md#phase-10a-offline-qualification). The consolidated per-ID matrix and financial reconciliation are in MBDC under the matching verification directory.

## Reproduced production failures

| Finding | Unmodified implementation | Correction and direct evidence |
|---|---|---|
| P0 — BSS-OPS-02 | A synthetic successful Kite exchange with conflicting account members returned a grant when the last value matched. One of four Kite gateway tests failed. | `KiteGateway.send` rejects duplicate JSON members and trailing content before reading the result. `KiteGatewayTest.conflictingExchangeIdentityCannotBeSelectedByFieldOrder` and the packaged `kite` exercise withhold the ambiguous result. Operator recovery is required for an unknown exchange. |
| P1 — BSS-TIME-11 | With 20 simultaneous consumer hints the original jar began eight profile validations. Waiting for a row lock in a join could retain a stale snapshot of the joined session. | `SessionStore.lock` acquires the singleton first, then reads the scope and session together under PostgreSQL READ COMMITTED. `run_sessions.py burst` holds the first profile response, overlaps 19 additional hints and observes exactly one validation, one new revision and the unchanged G1 session. |

No migrations, APIs, issuer permissions, allocation ceilings or market authority rules changed.

## Evidence

The original BSS catalog contained 180 distinct IDs. Of these, 172 passed offline including the two corrected failures. Eight have simulation evidence only. No IDs were skipped. The original catalog SHA-256 is `920c73f14a20dc8d2fc8078d151e0bc549cf948177aadd00249845d35bad543a`.

* Maven ran six tests in two suites, including all five prior tests and the added Kite regression. No failures, errors or skips. The packaged groups are separate. They recorded 45 process launches, 16 expected startup refusals, 558 HTTP status records from the request helper and zero synthetic markers in the process-log check.
* The `startup`, `kite`, `dhan`, `time`, `ops`, `rev`, `burst`, `handover` and `noack` groups cover provider and application pins, authorization, manual and consent flows, clock boundaries, claims, handling uncertain outcomes, rechecks, process restarts and independent provider generations. The next-day simulation retained expired G1 after restart and issued new G2 identifiers. In the lost-response run the callback committed once and duplicate retrieval returned G1. A separate owner read confirmed release before replacement.
* The populated V1 to V2 upgrade retained the exact encrypted session, issuer and generation, intent, live claim and three allocations. History could read the grant and received HTTP 409 on a socket claim. The Sentinel fixture reconnected at G2 and four separate consumer tests passed.
* Packaged cutover, restart and rollback produced 34 recorded checks. Four callbacks produced one exchange. The synthetic instrument 421633 retained price 123.45 and canonical identity through TimescaleDB and Kafka. A short outage recovered under the original grant. A longer outage closed both consumers. Killed owners retained claims until fenced and stale releases were rejected. Rollback preserved G9 with no legacy exchange.
* In the packaged recovery fixture the simulator scheduled seven MBDC offers. Six were written. One had no connected gateway and another reached a retiring peer. The five accepted normalized prices 125.00 through 125.04 reached SQL and committed Kafka. Sentinel received all seven of its separate offers. One closed, mapped historical minute completed. The blocked close, pending upgrade at G2 and pending suspension at G3 never granted a retired subscription. The stopped owner retained the unconfirmed claim. Once peer closure was observed and the dead process explicitly fenced, the application, BSS, Sentinel fixture, PostgreSQL, TimescaleDB, Kafka and Redis restarted on retained stores. G3 resumed with zero exchanges. The five records retained their digest and offsets, the historical job remained complete and the two gaps remained open.

The above cutover and full restart used the MBDC candidate jar SHA-256 `744c28118c8a620c18f702c656819858f09e689dafd357a14ae51f99ff31ea5a`. The clock sample used a synthetic exchange second. Read visibility after a committed poll bounds observation time and does not measure the actual broker commit instant.

## Cross-service probes

`run_cross.py` launches real packaged sessions with MBDC components and local peers. Roles, connection budgets, price ties, Redis restoration and rotation are independent runs. The opposite historical provider continued with its authorized history identity. A Dhan 806 stopped acquisition while the session remained usable. A new grant did not remove the denial. A delayed 98 did not displace 102 and an eligible equal-time 103 won after a confirmed reconnection. The restored Redis snapshot could not overwrite the newer SQL head.

The accelerated shift checked 375 synthetic Kite index frames at raw application ingress. For Dhan the expected IDs covered one pre-open reference, 375 regular FULL positions, a CAS close and one new-expiry contract. A connection change and deliberately blocked SQL insert came at minute 150. The 378 individual raw records, identities, prices and committed events reconciled with zero pending. All FULL messages had explicit zero OI and the expected best bid and ask. The independent hybrid regression checked its own 27-record population and six Kite-only archive intentions.

With four rotations across eight short windows, the rate fixture sent 15,250 ordinary Dhan frames. It observed 15,250 exact SQL and committed consumer records after drain. Four separate retired callbacks were ignored. Publication was deliberately held during acquisition. Neither offered rate nor the eventual drain establishes sustainable processing capacity.

Keep live qualification open for authentication, entitlement, real callback and transport behaviour, shared connection ceilings, exchange clocks, limits and source completeness.

## Post-correction application pair

The [BSS implementation](https://github.com/vishalsgite/broker-session-service/commit/b8a4e219177e98dfa16d09574e530fa352e902cb) retains the v1 contracts. The BSS build has 21 inputs with LF-normalized list SHA-256 `26aebc70a1f0e2b7caeb1b089471b7fb7615b8804229bd10d8e642a7312fb610`. The two production files changed by nine added and two removed lines. Two Java test files added 74 lines. Fourteen verification files include the application, simulation and cross-service drivers.

The final packaged MBDC SHA-256 is `511d13e280181dc4510d702d9216ca64526e7e51bc013e2ef76d1159e010bcab`. The BSS jar hash above and this MBDC hash were verified inside both isolated projects. All 34 cutover checks and ten recovery checks passed on their first attempts with this pair. Five accepted observations and offsets retained digest `59f71ebb89fe79a59c62000f82fb2d3b9ef1edcd22669cc36766b44bc2b88c49` across restart. One historical minute persisted. One no-socket offer and one retired-socket rejection remained gaps. The two projects were removed.

**BSS offline PASS** for 172 original offline cases. Eight external cases succeeded only in simulation. The combined decision is partial. Refer to [MBDC's consolidated 10A evidence](https://github.com/vishalsgite/Market-Broker-Data-Cluster/tree/main/docs/verification/VYT-E2E-10A) for the 546 individual outcomes, both services' defect histories, the exact two implementation commits, financial reconciliation and unresolved external requirements.
