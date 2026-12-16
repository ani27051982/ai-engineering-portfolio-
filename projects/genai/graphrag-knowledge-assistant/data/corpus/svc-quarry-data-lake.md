---
id: svc-quarry-data-lake
title: Quarry Data Lake
type: service
entity: Quarry Data Lake
---

# Quarry Data Lake

The Quarry Data Lake (also called Quarry) stores raw and curated datasets for analytics.

## Ownership

The Quarry Data Lake is owned by the Data Platform team.

## Dependencies

The Quarry Data Lake uses Fernhill Storage for object storage. The Quarry Data Lake runs on Iceberg.

## Operations

The Quarry Data Lake has an availability target of 99.5 percent. Its p99 latency objective is 5 seconds.

Deployments go through the shared pipeline with an automatic rollback on failed health checks.
