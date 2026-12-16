# CPU throttling and noisy neighbours
<!-- fault_type=cpu_throttling; owner=platform -->

## Symptoms
p99 latency of a service climbs without errors, cpu_throttling rises well above its baseline and
the logs show requests exceeding their latency budget. A batch job or CronJob was often scheduled
onto the same node pool a few minutes earlier.

## Diagnosis
Query cpu_throttling and latency_p99_ms of the service. Look at recent changes for jobs on the
shared node pool. Throttling with no errors and no deploy points at contention, not at the code.

## Remediation
Recommended action: `scale_service` to add replicas to the throttled service, up to twice the
current count, so the load spreads over more nodes. Do not restart the pods: they come back on
the same contended nodes.

## Verification
Throttling falls below 20 percent and latency returns to baseline.

## Follow-up
Move the batch job to its own node pool with a taint, or give the service guaranteed CPU.
