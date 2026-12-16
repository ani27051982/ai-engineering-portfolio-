# Managed Postgres

Managed Postgres runs PostgreSQL versions 15, 16 and 17. Larkspur applies minor version updates during the maintenance window chosen by the owner.

## High availability

A high availability cluster keeps a synchronous standby in a second zone. Failover to the standby takes between 30 and 60 seconds, and the connection endpoint stays the same.

## Extensions

Supported extensions include pgvector, PostGIS and pg_stat_statements. Connections require TLS, and the server certificate is signed by the Larkspur database CA.
