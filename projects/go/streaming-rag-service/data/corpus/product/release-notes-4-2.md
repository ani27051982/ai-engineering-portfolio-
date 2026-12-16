---
id: prod-release-notes-4-2
title: Wavelet 4.2 release notes
category: product
tags: wavelet, release notes
---
Wavelet 4.2 was released on 3 November 2026.

## New features

Pipelines can now route events to different sinks based on a condition, without duplicating the pipeline. The event browser can search by any top-level field. The CLI adds `wavelet diff` to compare the deployed pipeline with the local `wavelet.yaml`.

## Improvements

Warehouse sinks start loading up to 40 percent sooner after a pipeline is resumed. Webhook retries now add jitter to avoid bursts against recovering endpoints.

## Deprecations

The legacy `v1/ingest` endpoint is deprecated and will be removed on 1 November 2027. Use the `events` endpoint with the `Wavelet-Version` header instead.
