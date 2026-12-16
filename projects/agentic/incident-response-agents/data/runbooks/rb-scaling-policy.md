# Scaling policy
<!-- fault_type=general; owner=platform -->

## Limits
Automation may scale a service to at most twice its current replica count in one action. Scaling
in below the minimum, scaling datastores and scaling to absorb a connection leak are not allowed.

## When scaling helps
Scaling helps when each pod is CPU bound or throttled. It does not help errors caused by a bug, and
it makes database connection problems worse.
