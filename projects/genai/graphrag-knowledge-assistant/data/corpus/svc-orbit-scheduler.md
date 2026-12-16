---
id: svc-orbit-scheduler
title: Orbit Scheduler
type: service
entity: Orbit Scheduler
---

# Orbit Scheduler

The Orbit Scheduler (also called Orbit) runs scheduled and batch jobs for every team.

## Ownership

The Orbit Scheduler is owned by the Platform Infrastructure team.

## Dependencies

The Orbit Scheduler depends on Relay Queue. The Orbit Scheduler uses Cobalt Monitoring for job monitoring. The Orbit Scheduler runs on Kubernetes.

## Operations

The Orbit Scheduler has an availability target of 99.5 percent. Its p99 latency objective is 2 seconds.

Deployments go through the shared pipeline with an automatic rollback on failed health checks.
