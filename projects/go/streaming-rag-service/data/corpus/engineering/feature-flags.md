---
id: eng-feature-flags
title: Feature flags
category: engineering
tags: flags, rollout
---
Feature flags let us merge unfinished work and release it gradually. Flags are managed in Toggle, our internal flag service.

## Naming

Flag names use the pattern `team.feature-name`, for example `ingest.parallel-backfill`. Each flag has an owner and a short description of what it changes.

## Rollout

New behaviour is released to internal workspaces first, then to 1 percent, 10 percent and 50 percent of customer workspaces before it is enabled for everyone. Enterprise customers can be excluded from early rollouts on request.

## Cleanup

A flag is removed within 90 days after it reaches 100 percent. Toggle opens a cleanup ticket automatically for flags older than that, and stale flags are reviewed in the monthly architecture meeting.

## Kill switches

Long-lived kill switches are the exception to the cleanup rule. They let the on-call engineer turn off an expensive or risky feature, such as JavaScript transforms, without a deploy.
