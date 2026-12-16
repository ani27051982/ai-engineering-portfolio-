---
id: eng-database-migrations
title: Database migration guide
category: engineering
tags: postgres, schema, migrations
---
Schema changes are the riskiest deploys we do. This guide keeps them boring.

## Expand and contract

Every migration is backward compatible with the code currently running. To rename a column, add the new column, write to both, backfill, switch reads, and only drop the old column in a later release. Code must work with both the old and the new schema for at least one release train.

## Large tables

Migrations that take a lock on a table with more than one million rows must use the online migration tool and run outside peak hours, which are 08:00 to 18:00 UTC on weekdays. Indexes on large tables are created concurrently.

## Review

Every migration is reviewed by a member of the database guild in addition to the normal code review. The reviewer checks locking, the rollback plan and the estimated run time on a production-sized copy.

## Backfills

Backfills run as batch jobs that process at most 10,000 rows per batch and pause between batches, so replication lag stays under five seconds.
