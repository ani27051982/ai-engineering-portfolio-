---
id: svc-sentinel-auth
title: Sentinel Auth
type: service
entity: Sentinel Auth
---

# Sentinel Auth

The Sentinel Auth (also called Sentinel) issues and validates access tokens for staff and customers.

## Ownership

The Sentinel Auth is owned by the Security Engineering team.

## Dependencies

The Sentinel Auth uses Granite Identity for staff single sign-on. The Sentinel Auth runs on PostgreSQL.

## Operations

The Sentinel Auth has an availability target of 99.99 percent. Its p99 latency objective is 35 milliseconds.

Deployments go through the shared pipeline with an automatic rollback on failed health checks.
