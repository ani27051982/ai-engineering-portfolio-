# Severity levels
<!-- fault_type=general; owner=incident-management -->

## Definitions
SEV1: customers cannot buy (checkout, payments, sign in down for most users). SEV2: a tier 1
service is degraded or a tier 2 service is down. SEV3: a tier 2 service is degraded. SEV4: a tier 3
service is degraded, or the impact is internal only.

## Paging
SEV1 and SEV2 page the on-call engineer and the incident commander. SEV3 pages the owning team in
working hours. SEV4 creates a ticket.

## Duplicates
An alert on a service that calls a service with an open incident is usually a symptom of that
incident. Attach it to the open incident instead of opening a new one.
