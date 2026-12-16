# Serverless functions

Serverless functions run code in response to HTTP requests, queue messages or schedules. Supported runtimes include Python, Node.js, Go and Java.

## Limits

A function invocation can run for at most 15 minutes and use up to 10 GB of memory. Concurrency is limited to 1,000 invocations per region by default.

## Cold starts

A function that has not run recently starts a new execution environment. Provisioned concurrency keeps environments warm to avoid cold starts.
