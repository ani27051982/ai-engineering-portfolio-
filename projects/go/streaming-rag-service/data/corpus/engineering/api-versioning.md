---
id: eng-api-versioning
title: Public API versioning
category: engineering
tags: api, compatibility
---
The Wavelet public API is versioned by date so customers can upgrade when they choose.

## Version format

A version is the date it was released, such as `2026-03-01`. Clients choose a version with the `Wavelet-Version` request header. Requests without the header use the version that was current when the API token was created.

## Breaking changes

Removing a field, renaming a field, changing a type or tightening validation is a breaking change and requires a new version. Adding an optional field or a new endpoint is not breaking and ships in the current version.

## Deprecation

A version is supported for at least 12 months after its successor is released. Deprecated endpoints return a `Sunset` header with the removal date and a `Deprecation` header. Customers still calling a deprecated version receive an email 90 days and 30 days before removal.
