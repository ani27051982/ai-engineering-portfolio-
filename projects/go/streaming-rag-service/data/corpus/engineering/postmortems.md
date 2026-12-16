---
id: eng-postmortems
title: Postmortems
category: engineering
tags: incidents, learning
---
Postmortems are how Larkspur learns from incidents. They are blameless: they look at how the system and the process allowed the failure, not at who made a mistake.

## When a postmortem is required

A postmortem is required for every SEV1 and SEV2 incident and for any incident in which customer data was at risk. Teams may write one for a SEV3 incident when they think it is useful.

## Timeline

The draft is due within 5 business days after the incident is resolved. It is reviewed in the weekly reliability review on Wednesday, where the owning team presents it.

## Contents

A postmortem has a summary, the customer impact with numbers, a timeline in UTC, the contributing factors, what went well, and action items. Each action item has an owner and a due date and is tracked in Tracker with the label `postmortem`.

## Follow-up

Action items from SEV1 postmortems must be completed within 30 days. The reliability team reports overdue items to engineering leadership every month.
