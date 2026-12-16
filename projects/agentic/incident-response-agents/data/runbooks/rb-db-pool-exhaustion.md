# Database connection pool exhaustion
<!-- fault_type=db_pool_exhaustion; owner=data-platform -->

## Symptoms
db_pool_utilization of a service is pinned at 100 percent, p99 latency jumps to seconds and the
logs say "timed out acquiring connection from pool". The database itself is not overloaded: its
CPU and connection count look normal. That separates a client side pool problem from a slow
database.

## Diagnosis
Query db_pool_utilization and latency of the service and the CPU of its database. Search the logs
for "acquiring connection" and for connections held by transactions that were never committed
(a connection leak).

## Remediation
Recommended action: `restart_pods` on the service whose pool is exhausted, as a rolling restart of
at most 25 percent of the pods at a time. Restarting returns the leaked connections. Do not scale
the service out: more replicas open more connections and can push the database over its limit.
Never restart or scale the database itself from automation.

## Verification
Pool utilisation falls below 50 percent and latency recovers within minutes.

## Follow-up
Find the code path that holds connections (the log names the transaction) and add a leak
detection timeout to the pool.
