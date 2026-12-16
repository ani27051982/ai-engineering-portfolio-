---
id: svc-relay-queue
title: Relay Queue
type: service
entity: Relay Queue
---

# Relay Queue

The Relay Queue (also called Relay) carries internal events between services.

## Ownership

The Relay Queue is owned by the Messaging team.

## Dependencies

The Relay Queue runs on Kafka.

## Operations

The Relay Queue has an availability target of 99.95 percent. Its p99 latency objective is 25 milliseconds.

Deployments go through the shared pipeline with an automatic rollback on failed health checks.
