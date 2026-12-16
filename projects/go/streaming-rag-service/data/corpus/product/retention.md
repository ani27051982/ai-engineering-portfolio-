---
id: prod-retention
title: Data retention and deletion
category: product
tags: wavelet, retention, privacy, gdpr
---
Wavelet keeps events only as long as needed to deliver, replay and debug them.

## Retention by plan

Events are retained for 7 days on Starter, 30 days on Team and 90 days on Enterprise. Retention determines how long paused pipelines buffer events and how far back the event browser can search.

## Dead-letter events

Events in a dead-letter sink are kept for the same period as other events and can be replayed into the pipeline from the dashboard.

## Deletion requests

Customers can delete all events for a given user identifier through the deletion API, for example to meet a data subject request. Deletions complete within 30 days across all copies, including backups.

## Closing a workspace

When a workspace is closed, its events, configuration and tokens are deleted after a 14 day grace period, during which an owner can reopen it.
