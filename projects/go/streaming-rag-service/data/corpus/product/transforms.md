---
id: prod-transforms
title: Transforms
category: product
tags: wavelet, transforms, sql, javascript
---
Transforms change events as they flow through a pipeline.

## SQL transforms

SQL transforms filter, rename and reshape events with a SELECT statement over the single event being processed. They cannot join against other events or external tables.

## JavaScript transforms

JavaScript transforms run a function for each event. Each invocation may use at most 50 milliseconds of CPU time and 128 MB of memory, and has no network or file system access. An event that exceeds a limit is sent to the pipeline's dead-letter sink with the error.

## Determinism

Transforms must be deterministic, because Wavelet may run a transform more than once for the same event during retries. Functions such as random numbers and the current time are provided by the runtime with values that are fixed per event.

## Testing transforms

Run `wavelet test` with a file of sample events to run your transforms locally and compare the output with expected results before deploying.
