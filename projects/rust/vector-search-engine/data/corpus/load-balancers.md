# Load balancers

Larkspur offers application load balancers for HTTP and HTTPS and network load balancers for TCP and UDP.

## Health checks

A target is marked unhealthy after 3 failed health checks in a row and healthy again after 2 successful checks. The default check interval is 10 seconds.

## TLS

Application load balancers terminate TLS 1.2 and TLS 1.3 with certificates from the certificate service. Idle connections are closed after 60 seconds by default.
