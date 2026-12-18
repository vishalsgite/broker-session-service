# Execution record

The S1 and S2 baseline branches were clean and matched their reviewed GitHub main commits. S1 developed on the task branch. S2 was inspected read-only. The original stopped live qualification containers and retained volumes remained separate from Compose project `bss01-fixture`.

| Attempt | Result |
| --- | --- |
| Legacy S1 defect reproduction and package | Four tests passed against the baseline. A temporary reproduction test invoked mock provider code and exercised the old filter chain. Its source is retained under `verification/legacy-baseline`. |
| First offline BSS test run | Maven stopped before executing tests because the JUnit launcher cache entry came from a different repository ID. The online run resolved the launcher and passed all three tests. |
| First S1 focused test launch | PowerShell treated native JUnit stderr as a terminating command error. The rerun captured a complete 45-test pass. |
| Fixture startup | Early attempts exposed the scratch log directory requirement, the cold instrument master minimum and the two required benchmarks. The fixture provided writable log paths and invented master data. |
| Legacy callback experiment | The archived code rejected the first synthetic token format locally. A later isolated archived request returned 502 with no observed exchange. Automatic review blocked a diagnostic that targeted the archived SDK's production hostname. The completed migration and rollback used archived route and process fencing. All completed exchanges used BSS's explicit mock endpoint. |
| First successful commit and duplicate callback check | The fixture reached its database assertion after the expected exchange count and duplicate responses. The harness had omitted the BSS schema on that assertion. The corrected issuance phase independently verified one active row and one exchange. |
| Mock container restart during artifact update | The persisting BSS process had a stale upstream socket. The attempted exchange was recorded as unknown and produced zero mock exchange requests. The fixture stopped and compared the affected allocations, restarted the BSS HTTP client, acknowledged the unknown operation and used a fresh intent. |
| Initial subscription and SQL assertions | A forced reconciliation removed the manual fixture subscription under the existing legacy selector. The corrected test used the ordinary manual dispatch before the scheduled reconciliation. SQL and Kafka agreed on the price and canonical identity. The matcher was corrected to compare decimal values independently of SQL display scale. |
| Initial S1 restart | An early fixture calendar row used invalid segment enum spelling and prevented restart. The fixture row was corrected. A separate stop reproduced a real shutdown issue after a peer close. S1 now avoids Spring event dispatch after the gateway fence shuts admission, and BSS allocation release runs asynchronously. The packaged rerun passed restart and competing-owner/crash recovery checks. |
| First privilege audit | Spring's error dispatch converted the wrong-role response into HTTP 401. BSS now supplies the expected 403 directly, keeping the credential response blocked. The audit and rollback passed on the rebuilt BSS image. |

The focused and full suite results and each conditional case are recorded in `test-results.json`. The lifecycle journal preserves the distinct phases and recovery evidence. Each published observation file contains counters and opaque coordinates. The local task checkpoint retains the raw command logs separately.
The final artifact smoke resumed its historical status check after the driver used the wrong response-field name. It read back the already completed job and confirmed one persisted candle without creating another historical job.
