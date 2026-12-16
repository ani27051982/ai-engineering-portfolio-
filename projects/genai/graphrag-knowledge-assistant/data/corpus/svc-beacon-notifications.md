---
id: svc-beacon-notifications
title: Beacon Notifications
type: service
entity: Beacon Notifications
---

# Beacon Notifications

The Beacon Notifications (also called Beacon) sends email, push and SMS notifications to customers.

## Ownership

The Beacon Notifications is owned by the Messaging team.

## Dependencies

The Beacon Notifications depends on Relay Queue. The Beacon Notifications uses Kestrel SMS for SMS delivery. The Beacon Notifications runs on Redis.

## Operations

The Beacon Notifications has an availability target of 99.9 percent. Its p99 latency objective is 300 milliseconds.

Deployments go through the shared pipeline with an automatic rollback on failed health checks.
