---
id: prod-pipelines
title: Pipelines
category: product
tags: wavelet, pipelines, backfill
---
A pipeline connects one source to one or more sinks through a list of transforms.

## Limits

A pipeline can have at most 20 transforms and 5 sinks. Transforms run in order, and an event dropped by one transform is not seen by the next.

## Pausing and resuming

Pausing a pipeline stops delivery but keeps collecting events from the source. When the pipeline resumes, it delivers the buffered events in order. Events are buffered for as long as the plan's retention period allows.

## Backfills

A backfill replays historical events from the source through the current version of the pipeline. Backfills can reach back at most 30 days and run at a lower priority than live traffic, so they never delay real-time delivery.

## Versioning

Every deployment of a pipeline creates a new version. You can compare versions and roll back to any of the last 50 versions from the dashboard or with `wavelet rollback`.
