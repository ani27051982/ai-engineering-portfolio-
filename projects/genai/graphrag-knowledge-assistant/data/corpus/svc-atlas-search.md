---
id: svc-atlas-search
title: Atlas Search
type: service
entity: Atlas Search
---

# Atlas Search

The Atlas Search (also called Atlas) indexes shipments and customer records for full-text search.

## Ownership

The Atlas Search is owned by the Search and Discovery team.

## Dependencies

The Atlas Search depends on Quarry Data Lake. The Atlas Search runs on OpenSearch.

## Operations

The Atlas Search has an availability target of 99.9 percent. Its p99 latency objective is 250 milliseconds.

Deployments go through the shared pipeline with an automatic rollback on failed health checks.
