# Virtual networks

A virtual network is a private address space in one region. Subnets divide a network and each subnet lives in one zone.

## Address ranges

Networks use private IPv4 ranges between /16 and /28. IPv6 can be enabled per network. Two networks can be peered when their address ranges do not overlap.

## Firewall rules

Firewall rules are stateful and attached to network interfaces. By default all inbound traffic is denied and all outbound traffic is allowed.
