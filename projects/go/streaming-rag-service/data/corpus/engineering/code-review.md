---
id: eng-code-review
title: Code review guidelines
category: engineering
tags: process, quality
---
Every change to a Larkspur repository goes through a pull request. Reviews exist to share knowledge and catch defects early, not to gatekeep.

## Approvals

Changes to tier 1 services need two approvals, one of them from a member of the owning team. Changes to tier 2 and tier 3 services need one approval. Authors never approve their own pull requests, and administrators do not bypass branch protection except during a declared SEV1 incident.

## Turnaround

Reviewers give a first response within one business day. If a pull request has waited longer, the author may ask in the team channel for another reviewer. Urgent fixes are labelled `expedite` and get a response within two hours during working hours.

## Size

Keep pull requests under 400 changed lines, excluding generated files and lockfiles. Larger changes are split into a stack of smaller pull requests, each of which builds and passes tests on its own.

## What reviewers check

Reviewers check correctness, test coverage of the new behaviour, error handling, naming and whether the change matches the design document when there is one. Style questions that a linter could answer are not raised in review; add the lint rule instead.
