# BSS-01 broker-free evidence, 18 December 2026

The [acceptance ledger](../../../docs/VERIFICATION.md#acceptance-ledger) lists all eighteen checks. Source commits and built artifact SHA-256 digests are in `revisions-and-artifacts.json`. The runtime journal and mock observations contain redacted state, request counts, process and socket coordinates, and synthetic market-data records.

- `acceptance.jsonl` records assertion outcomes in order.
- `mock-observations-*.json` are cumulative snapshots within the final mock process. `mock-before-final-image.json` captures the preceding mock process. Read request deltas from the journal or compare snapshots within an epoch.
- `test-results.json` lists regression and focused results, source test populations and conditional cases.
- `static-deletion-audit.txt` and `s1-changed-files.tsv` identify the removed or retained S1 ownership surfaces and exact change scope.
- [Attempt record](ATTEMPTS.md) gives the failed and resumed attempts.
- `INVENTORY.tsv` lists the evidence payloads. `SHA256SUMS` covers them and their inventory.

BSS passed 3 of 3 Maven tests. The final S1 suite passed 923 of 924 discovered tests, with the opt-in standalone context test skipped. The packaged S1 fixture exercised full startup against disposable dependencies. Flink passed 102 of 103 discovered tests, with the optional loopback-Kafka archive test skipped. No tests failed in those final runs.

The final S1 and BSS artifacts repeated the binary and historical smoke checks after the shutdown and security fixes. The historical job completed with one fixture candle persisted. The frozen S1 and QFAE live qualification gates remain outside this extraction.

**LIVE BROKER ACCEPTANCE NOT RUN.**
