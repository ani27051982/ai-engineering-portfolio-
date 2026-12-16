---
id: eng-testing-strategy
title: Testing strategy
category: engineering
tags: testing, quality, ci
---
Tests are how we keep shipping twice a week without fear.

## The test pyramid

Most tests are fast unit tests. Integration tests run against real dependencies in containers, and a small number of end-to-end tests cover the critical customer journeys: sign up, create a pipeline, send events and read them from a sink.

## Coverage

New code should have at least 80 percent line coverage. Coverage is a signal, not a target: a reviewer may accept less for glue code and ask for more for parsing and billing logic.

## Flaky tests

A flaky test is quarantined within 24 hours of being reported, with a ticket assigned to the owning team. Quarantined tests still run but do not block merges. A test that stays in quarantine for 30 days is deleted or rewritten.

## Contract tests

Services that call each other share consumer-driven contract tests, so a provider cannot release a change that breaks a consumer's expectations.
