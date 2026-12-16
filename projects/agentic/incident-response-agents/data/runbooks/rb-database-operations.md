# Database operations
<!-- fault_type=general; owner=data-platform -->

## Automation limits
orders-db, inventory-db, catalog-db and accounts-db are never restarted, scaled, failed over or
modified by the incident responder. Database incidents are escalated to the data platform team.

## Pools
Connection pool settings live in the services, not in the databases. A full pool is a service
problem first.
