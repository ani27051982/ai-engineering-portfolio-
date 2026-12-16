---
id: prod-auth
title: API authentication
category: product
tags: wavelet, api, tokens, sso
---
The Wavelet API authenticates every request with an API token.

## API tokens

Send the token in the `Authorization` header as a bearer token. Tokens belong to a workspace, not to a person, so they keep working when the person who created them leaves.

## Scopes

A token has one or more scopes: `read` lists and reads resources, `write` creates and changes pipelines, sources and sinks, and `admin` also manages members, billing and other tokens. Give each integration the narrowest scope it needs.

## Expiry

Tokens expire after at most one year; the default is 90 days. Workspace owners receive an email 14 days before a token expires. An expired token returns HTTP 401 with error code W1401.

## Single sign-on

Enterprise workspaces can require single sign-on through SAML 2.0 or OpenID Connect for dashboard access. SCIM provisioning creates and removes members automatically from the identity provider.
