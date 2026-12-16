# Quotas and limits

Quotas cap how many resources a project can create, to protect customers from runaway costs. New projects can run 24 vCPUs per region.

## Raising quotas

Quota increases are requested in the console. Most requests are approved automatically within 15 minutes; large requests are reviewed by the capacity team within two business days.

## API rate limits

The REST API accepts 100 requests per second per project, with bursts up to 200. Requests over the limit receive HTTP 429 with a Retry-After header.
