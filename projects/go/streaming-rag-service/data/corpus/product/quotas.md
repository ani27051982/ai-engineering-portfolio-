---
id: prod-quotas
title: Quotas and limits
category: product
tags: wavelet, limits, throughput
---
Limits protect the platform and keep performance predictable for every customer.

## Throughput

Each workspace can ingest up to 1,000 events per second on Starter and 10,000 events per second on Team. Enterprise limits are agreed in the contract. Short bursts of up to twice the limit are absorbed for 60 seconds.

## Event size

A single event can be at most 1 MB after decompression. Larger payloads should be stored in object storage and referenced by URL in the event.

## API rate limits

The management API allows 100 requests per minute per API token. Responses include `RateLimit-Remaining` and `RateLimit-Reset` headers, and a request over the limit returns HTTP 429 with error code W2003.

## Raising a limit

Team customers can request a temporary throughput increase for a planned event, such as a product launch, at least five business days in advance through support.
