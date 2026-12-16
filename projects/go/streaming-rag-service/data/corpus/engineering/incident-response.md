---
id: eng-incident-response
title: Incident response
category: engineering
tags: incidents, severity
---
An incident is any unplanned event that degrades a customer-facing service or puts data at risk.

## Severity levels

SEV1 is a full outage of a tier 1 service or confirmed loss or exposure of customer data. SEV2 is a major degradation affecting many customers, such as elevated error rates or a regional outage. SEV3 is a partial degradation with a workaround. SEV4 is a minor issue with no customer impact.

## Roles

Every SEV1 and SEV2 incident has an incident commander, who coordinates and makes decisions, a communications lead, who updates customers and the company, and one or more responders. The incident commander is not the person debugging.

## Communication

For SEV1 incidents the communications lead posts a status page update at least every 30 minutes, and for SEV2 incidents at least every hour. Internal updates go to the #incidents channel. Customer-facing wording is reviewed by the support lead before it is posted.

## Closing an incident

An incident is resolved when customer impact has ended, and closed once follow-up actions are recorded. SEV1 and SEV2 incidents require a postmortem.
