---
id: prod-webhooks
title: Outgoing webhooks
category: product
tags: wavelet, webhooks, signatures, retries
---
The HTTP sink delivers events to your endpoint as webhook calls.

## Signatures

Every webhook request carries an `X-Wavelet-Signature` header with an HMAC-SHA256 signature of the timestamp and the body, computed with the sink's signing secret. Reject requests whose timestamp is more than five minutes old to prevent replays.

## Retries

A delivery succeeds when your endpoint returns a 2xx status within 10 seconds. Failed deliveries are retried up to 8 times over 24 hours with exponential backoff and jitter. After the last retry the event goes to the pipeline's dead-letter sink.

## Automatic disabling

If every delivery to an endpoint has failed for 3 consecutive days, Wavelet disables the sink and emails the workspace owners. Re-enabling the sink resumes delivery from the dead-letter sink if you choose to replay it.

## Rotating the signing secret

You can rotate the signing secret in the sink settings. For 24 hours after a rotation, requests are signed with both the old and the new secret, so you can update your endpoint without downtime.
