---
id: eng-oncall
title: On-call rotation
category: engineering
tags: on-call, paging
---
Every team that owns a tier 1 or tier 2 service runs an on-call rotation.

## Rotation

A rotation shift lasts one week and hands over on Monday at 10:00 local time. Each shift has a primary and a secondary engineer. Engineers join the rotation after their first three months and after shadowing one full shift.

## Paging

Pages for SEV1 and SEV2 alerts must be acknowledged within 5 minutes. If the primary does not acknowledge, the page escalates to the secondary after 5 minutes and to the engineering manager after 15 minutes. Lower severity alerts open a ticket instead of paging.

## Compensation

On-call engineers receive a stipend of 300 EUR for each week on primary and 150 EUR for each week on secondary. A page answered between 22:00 and 07:00 earns time off in lieu equal to the time spent, rounded up to the next hour.

## Handover

At handover the outgoing primary writes a short summary of open issues, silenced alerts and planned changes in the rotation channel, and the incoming primary confirms they have read it.
