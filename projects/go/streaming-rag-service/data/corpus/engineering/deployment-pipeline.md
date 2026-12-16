---
id: eng-deploy-pipeline
title: Deployment pipeline
category: engineering
tags: ci, deploys, canary
---
All services deploy through the shared pipeline called Conveyor. Nobody deploys from a laptop.

## Stages

A deployment runs build, unit tests, integration tests, a staging deploy with smoke tests, a canary and then the full rollout. The canary receives 5 percent of production traffic for 30 minutes before the rollout continues in steps of 25, 50 and 100 percent.

## Automatic rollback

Conveyor rolls back automatically when, during the canary or any rollout step, the error rate of the new version exceeds 2 percent or its p99 latency is more than 50 percent above the previous version. A rollback pages the owning team's on-call engineer.

## Deploy freezes

There are no production deploys on Fridays after 15:00 UTC, on public holidays in Germany or the United States, or during the year-end freeze, which covers the last two weeks of December. Exceptions need approval from a director of engineering and are logged in the change calendar.

## Database changes

Schema changes ship in their own deployment before the code that depends on them, following the expand and contract approach described in the database migration guide.
