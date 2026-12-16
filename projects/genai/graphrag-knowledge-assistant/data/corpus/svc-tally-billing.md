---
id: svc-tally-billing
title: Tally Billing
type: service
entity: Tally Billing
---

# Tally Billing

The Tally Billing (also called Tally) generates customer invoices and applies usage-based pricing.

## Ownership

The Tally Billing is owned by the Payments team.

## Dependencies

The Tally Billing depends on Ledger API. The Tally Billing runs on PostgreSQL.

## Operations

The Tally Billing has an availability target of 99.9 percent. Its p99 latency objective is 450 milliseconds.

Deployments go through the shared pipeline with an automatic rollback on failed health checks.
