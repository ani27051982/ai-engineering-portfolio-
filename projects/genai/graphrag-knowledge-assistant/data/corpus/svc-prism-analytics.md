---
id: svc-prism-analytics
title: Prism Analytics
type: service
entity: Prism Analytics
---

# Prism Analytics

The Prism Analytics (also called Prism) serves dashboards and scheduled reports.

## Ownership

The Prism Analytics is owned by the Data Platform team.

## Dependencies

The Prism Analytics depends on Quarry Data Lake. The Prism Analytics runs on PostgreSQL.

## Operations

The Prism Analytics has an availability target of 99.5 percent. Its p99 latency objective is 1.5 seconds.

Deployments go through the shared pipeline with an automatic rollback on failed health checks.
