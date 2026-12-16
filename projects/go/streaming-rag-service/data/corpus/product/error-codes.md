---
id: prod-error-codes
title: Error codes
category: product
tags: wavelet, errors, troubleshooting
---
Wavelet errors carry a code that starts with W, a message and a link to this page.

## Ingest errors

W1001 means the event does not match the source schema; the response lists the failing fields. W1002 means the event is larger than 1 MB. W1401 means the API token is missing, invalid or expired.

## Limit errors

W2003 means a rate limit or throughput quota was exceeded; retry after the time in the `RateLimit-Reset` header. W2010 means the workspace has reached its pipeline limit for the plan.

## Delivery errors

W3005 means a sink was unreachable; Wavelet retries automatically. W3007 means the sink rejected the event, for example because of a type mismatch in the warehouse table; the event goes to the dead-letter sink.

## Transform errors

W4002 means a JavaScript transform exceeded its CPU time or memory limit. W4003 means a transform threw an exception; the error message and stack trace are attached to the dead-lettered event.
