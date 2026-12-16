---
id: eng-observability
title: Observability standards
category: engineering
tags: metrics, logging, tracing, slo
---
Every service exposes metrics, structured logs and traces from its first deployment.

## Metrics

Services export Prometheus metrics for the four golden signals: latency, traffic, errors and saturation. Metric names use the service name as a prefix. Metrics are kept for 13 months.

## Logging

Logs are structured JSON with a timestamp, level, service, request id and message. Logs never contain secrets, access tokens or customer event payloads. Application logs are kept for 30 days and audit logs for one year.

## Tracing

Services propagate W3C trace context. The default trace sampling rate is 10 percent, and every request that returns an error is sampled.

## Service level objectives

Tier 1 APIs target 99.9 percent availability over a rolling 28 days. Alerts fire on error budget burn rate: a fast burn of 14 times the budget over one hour pages the on-call engineer, and a slow burn of 2 times over six hours opens a ticket.
