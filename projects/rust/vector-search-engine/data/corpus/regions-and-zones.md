# Regions and availability zones

Larkspur runs in five regions: north-1, north-2, central-1, south-1 and west-1. Each region has three availability zones, named a, b and c.

## Latency

Zones in one region are connected by a private network with a round trip time below 2 milliseconds. Traffic between regions crosses the Larkspur backbone and is billed as inter-region transfer.

## Choosing a region

New projects default to central-1. Data stays in the region where a resource is created unless a replication feature copies it elsewhere. The region west-1 does not offer GPU instances.
