# API keys

API keys authenticate scripts and tools to the Larkspur REST API. A key belongs to a service account and carries that account's roles.

## Rotation

API keys must be rotated every 90 days. After a rotation the previous key keeps working for a grace period of 24 hours, so clients can switch without downtime.

## Limits

A service account can hold at most two active keys. Keys that are unused for 180 days are disabled automatically.
