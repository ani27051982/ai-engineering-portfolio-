# Bad deploy: errors or latency right after a release
<!-- fault_type=bad_deploy; owner=platform -->

## Symptoms
The error ratio or p99 latency of one service steps up within a few minutes of a deploy of that
same service. Callers of the service show "call to <service> failed: HTTP 502" a minute later.
Logs of the service show a new exception that names the new build.

## Diagnosis
List recent deploys with get_recent_deploys and compare the deploy time with the onset time of the
error metric. A deploy is the likely cause of a bad deploy incident only when the deployed service
itself is anomalous and the anomaly starts after the deploy. A deploy to a service whose metrics
are normal is not the cause, however close in time it is.

## Remediation
Recommended action: `rollback_deploy` on the service that was deployed, back to the previous
version. A bad deploy is rolled back first and debugged afterwards. Rolling back a tier 1 service
needs a human approval.

## Verification
The error ratio returns to its baseline within five minutes of the rollback. If it does not, the
deploy was not the cause: reopen the investigation.

## Follow-up
Block the release in the pipeline, add a regression test, and link the postmortem to the change.
