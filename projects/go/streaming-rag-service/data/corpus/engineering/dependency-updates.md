---
id: eng-dependency-updates
title: Dependency updates and vulnerabilities
category: engineering
tags: security, dependencies, cve
---
Keeping dependencies current is cheaper than catching up after a crisis.

## Update bot

An update bot opens pull requests for dependency updates every Monday. Patch and minor updates that pass continuous integration are merged by the owning team within the same week.

## Vulnerability deadlines

Vulnerabilities in production dependencies are fixed by severity: critical issues with a CVSS score of 9.0 or higher within 72 hours, high severity within 7 days, medium within 30 days and low at the next convenient update. The security team can grant an exception with a documented mitigation.

## Licences

Only dependencies with licences on the approved list may be added: MIT, BSD, Apache 2.0, ISC and MPL 2.0. Anything else, including any GPL licence, needs approval from the legal team before it is merged.
