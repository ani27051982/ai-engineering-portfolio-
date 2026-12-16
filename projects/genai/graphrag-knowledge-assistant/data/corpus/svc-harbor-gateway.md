---
id: svc-harbor-gateway
title: Harbor Gateway
type: service
entity: Harbor Gateway
---

# Harbor Gateway

The Harbor Gateway (also called Harbor) terminates TLS and routes all public API traffic.

## Ownership

The Harbor Gateway is owned by the Platform Infrastructure team.

## Dependencies

The Harbor Gateway depends on Sentinel Auth. The Harbor Gateway uses Northgate Cloud for load balancers and compute. The Harbor Gateway runs on Kubernetes.

## Operations

The Harbor Gateway has an availability target of 99.99 percent. Its p99 latency objective is 40 milliseconds.

Deployments go through the shared pipeline with an automatic rollback on failed health checks.
