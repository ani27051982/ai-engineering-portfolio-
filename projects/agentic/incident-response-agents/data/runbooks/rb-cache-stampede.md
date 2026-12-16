# Cache stampede after a cache restart
<!-- fault_type=cache_stampede; owner=storefront -->

## Symptoms
The cache hit ratio collapses after a cache node restarted empty; every request misses and goes to
the database, whose CPU climbs; the service logs a "cache miss storm" with many concurrent
rebuilds of the same keys, and latency jumps to seconds.

## Diagnosis
Query cache_hit_ratio of the service and hit_ratio of the cache, and the CPU of the database
behind it. A maintenance event on the cache shortly before the onset confirms it.

## Remediation
Recommended action: `toggle_feature_flag` to enable the service's request coalescing flag
(the flag whose name contains request-coalescing, enabled=true), so that one request rebuilds a
key while the others wait for it. Do not flush the cache: it is already cold, and flushing starts
the stampede again. Restarting pods does not help either.

## Verification
Database CPU and service latency fall within minutes while the hit ratio climbs back.

## Follow-up
Keep request coalescing on permanently; add jitter to cache TTLs.
