# Poisoned cache entries
<!-- fault_type=cache_poisoning; owner=storefront -->

## Symptoms
A service fails to read values from its cache: "failed to deserialize cached value ... unknown
field". The cache itself is healthy (hit ratio normal) but serves entries in a format the service
cannot read, usually after a cache entry format migration.

## Diagnosis
Search the logs of the failing service for deserialize. Recent changes show a config or format
migration on the cache.

## Remediation
Recommended action: `flush_cache` on the cache that holds the bad entries, limited to the affected
key prefix where possible. The service rebuilds the entries in the old format.

## Verification
Deserialisation errors stop; the hit ratio dips briefly and recovers.

## Follow-up
Version cache keys by entry format so that a migration never mixes formats.
