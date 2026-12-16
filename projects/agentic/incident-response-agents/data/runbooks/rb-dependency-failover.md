# Dependency failover
<!-- fault_type=general; owner=payments -->

## Providers with a secondary
payment-provider fails over to payment-provider-b, email-provider to email-provider-b. Datastores
have no automated failover from this tooling.

## Risk
Failover moves all traffic of the calling service at once; the secondary has lower rate limits.
It always needs a human approval and is reverted by the owning team once the primary recovers.
