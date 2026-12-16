---
id: eng-secrets
title: Secrets management
category: engineering
tags: security, vault, credentials
---
Secrets are credentials, keys, tokens and passwords that grant access to systems or data.

## Storage

All service secrets live in Vault. Services read them at start-up through the Vault agent; they are never committed to a repository, baked into a container image or passed on the command line.

## Rotation

Database passwords and service API keys rotate automatically every 90 days. Signing keys for customer webhooks rotate every year. A secret that may have been exposed is rotated immediately and the security team is told in #security-help.

## Scanning

Every repository runs secret scanning in a pre-commit hook and again in continuous integration. A detected secret fails the build, and the finding is treated as an exposure even if the commit was never pushed to main.

## Break-glass access

Production break-glass credentials are stored in a sealed Vault path. Using them requires two people, opens a SEV3 incident automatically and is reviewed by security within one business day.
