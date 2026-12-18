# BSS-01R isolated recovery evidence

The targeted checks ran against packaged BSS, packaged S1 and an independent Sentinel contract process with an internal mock network and disposable persistence. The retained BSS-01 checksums matched. No live broker acceptance ran.

| Requirement | Disposition |
| --- | --- |
| Terminal transport and peer close handling | PASS. The S1 baseline stranded an erroring transport, aborted a timed-out socket before its late Close, and blocked a new handshake after a canceled one. Packaged recovery observed a targeted reset, a watchdog stall, a retained slot at the close deadline and recovery after a gated peer Close. A definitive HTTP refusal returns its slot. A canceled upgrade or invalid 101 retains the charge. |
| Generation and pending work | PASS. The gate-controlled Java tests reproduced a lost newer generation after an old handshake and a lost same-generation recovery after suspension. The repaired tests pass, including concurrency, shutdown and ownership loss. Packaged S1 replayed generation 2 after a gated older upgrade and generation 3 after pending suspension. |
| BSS server guarantees | PASS within the original broker-free scope. Reviewed source, tests and retained lifecycle and fault evidence. The server code and persisted schema are unchanged. [Review](../../../docs/RECOVERY_REVIEW.md) |
| Owner routing and operations | PASS. S1 documents BSS owner operations and both independent process claims. Standalone Maven commands use the actual Flink POM. [S1 reviewer summary](https://github.com/vishal-gite/market-data-service/blob/c8bdbbdc230139776f937e9f690af272dd237f43/docs/08-testing/BROKER_SESSION_RECOVERY.md) |
| Packaged shared session and independent sockets | PASS. One initial simulated callback exchange and a duplicate safe response. Separate MBDC and Sentinel subscriptions. Three generations from three authorized simulated attempts. |
| Packaged population and history | PASS. Seven MBDC offers, six socket writes and five matching normalized Kafka and SQL records. One offer had no subscribed MBDC socket and one was written to the retired socket. Sentinel received seven of seven. The historical job used the current broker generation and persisted one candle. |
| Socket budget and shutdown | PASS. Peak two wire sockets, within the assigned ceiling of three. Local accounting also held the first unconfirmed charge through the late-close test. A competing owner received HTTP 409 and a missing service identity received 401. Shutdown left the exact unconfirmed MBDC claim held. |
| Restricted scope and sole issuer | PASS. The unpinned manual subscription was denied, with zero unpinned dispatches. S1 runtime mappings, beans and its actual JAR showed the BSS client without the retired issuer. The existing S1 migration files and legacy table were retained. Zero prohibited broker requests and zero broker logout calls. |
| Regression gates and publication | PASS for broker-free verification. S1 discovered 931 tests and passed 930 with one opt-in skip. BSS passed 3 of 3 and the updated Sentinel fixture passed 4 of 4. Retained Flink evidence applies to the unchanged standalone module. The GitHub PR remains open for review. |

- `acceptance.jsonl` records the recovered fixture and completed checks.
- `mock-observations.json` contains the broker-side offered population, wire writes, gate events and request counts.
- `mbdc-recovery-transitions.jsonl` contains S1's selected transport, liveness and shutdown messages.
- `test-results.json` gives commands, exact test populations and failure dispositions.
- `revisions-and-artifacts.json` binds the build inputs, packaged hash and image identities.
- `ATTEMPTS.md` records failed setup attempts and how the same fixture resumed.
- `static-audit.txt`, `s1-changed-files.tsv`, `INVENTORY.tsv` and `SHA256SUMS` provide scope and integrity checks.

The original and recovery fixture projects were stopped with their persistence retained. The recovery fixture's socket fence was intentionally retained where closure remained unconfirmed. The original S1/QFAE live release requirements remain open.
