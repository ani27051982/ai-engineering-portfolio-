# DNS

The DNS service hosts public and private zones. Private zones resolve only inside the virtual networks they are linked to.

## Records

Supported record types are A, AAAA, CNAME, MX, TXT, SRV and CAA. The minimum TTL is 30 seconds. Changes reach all Larkspur name servers within 60 seconds.

## Health based routing

Weighted and failover routing policies can use health checks to stop answering with unhealthy endpoints.
