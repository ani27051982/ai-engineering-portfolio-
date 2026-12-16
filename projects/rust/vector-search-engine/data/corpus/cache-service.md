# Cache service

The cache service runs managed Redis compatible caches. A cache node has between 1 GB and 256 GB of memory.

## Replication

A replicated cache keeps one primary and up to five replicas in different zones. Failover promotes a replica within 20 seconds.

## Security

Caches accept TLS connections on port 6380 and require an access token. Plain text connections on port 6379 are disabled unless the owner enables them for a private network.
