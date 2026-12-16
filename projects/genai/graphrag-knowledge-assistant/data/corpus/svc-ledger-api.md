---
id: svc-ledger-api
title: Ledger API
type: service
entity: Ledger API
---

# Ledger API

The Ledger API (also called Ledger) records every money movement as double-entry postings.

## Ownership

The Ledger API is owned by the Payments team.

## Dependencies

The Ledger API depends on Sentinel Auth. The Ledger API uses Brightline Payment for card settlement. The Ledger API runs on PostgreSQL.

## Operations

The Ledger API has an availability target of 99.95 percent. Its p99 latency objective is 180 milliseconds.

Deployments go through the shared pipeline with an automatic rollback on failed health checks.
