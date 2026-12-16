# Rollback procedure
<!-- fault_type=general; owner=platform -->

## Steps
A rollback redeploys the previous version of one service through the release pipeline. Database
migrations shipped with the release must be backward compatible; the pipeline refuses a rollback
across an irreversible migration.

## Approval
Rolling back a tier 1 service (api-gateway, checkout, payments, accounts) needs a human approval.
Tier 2 and 3 services can be rolled back by automation.
