---
id: eng-service-ownership
title: Service ownership and tiers
category: engineering
tags: ownership, tiers, runbooks
---
Every service has exactly one owning team, recorded in the service catalogue.

## Service tiers

Tier 1 services are on the critical path of customer traffic, such as the ingest API and the pipeline runtime. Tier 2 services support customers but can be degraded briefly, such as the dashboard. Tier 3 services are internal tools.

## Requirements by tier

Tier 1 services need an on-call rotation, a runbook, SLOs, two approvals per change and a quarterly disaster recovery test. Tier 2 services need an on-call rotation, a runbook and SLOs. Tier 3 services need an owner and a runbook.

## Runbooks

A runbook lists the service's dependencies, dashboards, common alerts with their first steps, and how to roll back. Runbooks are reviewed every six months by the owning team.

## Transferring ownership

When a service changes owner, the old team keeps the on-call duty for two weeks after the transfer while the new team shadows them.
