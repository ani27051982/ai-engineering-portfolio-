---
id: eng-branching-releases
title: Branching and release trains
category: engineering
tags: git, releases
---
Larkspur uses trunk-based development. The main branch is always releasable.

## Branches

Feature branches live for less than three days. Work that takes longer is merged behind a feature flag in small steps rather than kept on a long-lived branch. Branch names follow `type/short-description`, for example `fix/webhook-retry-jitter`.

## Release trains

Backend services release on two trains a week, on Tuesday and Thursday at 09:00 UTC. A change merged to main before 17:00 UTC on the previous working day rides the next train. Mobile and desktop clients release every second Wednesday.

## Versioning

Libraries and the public CLI use semantic versioning. Services are identified by the commit hash and the train date, for example `2026-11-12.3f9c2ab`.

## Hotfixes

A hotfix skips the train when it fixes a SEV1 or SEV2 incident or a security vulnerability rated critical. The incident commander or the security on-call approves the hotfix, and it still goes through the full deployment pipeline, including the canary stage.
