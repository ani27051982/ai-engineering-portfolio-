# Secrets vault

The secrets vault stores passwords, tokens and keys encrypted with keys that never leave the hardware security modules of the region.

## Versions

Each secret keeps up to 100 versions. A version can be disabled without being deleted. Deleted secrets can be recovered for 7 days.

## Access from workloads

Instances, functions and Kubernetes pods read secrets with their service account. Every read is written to the audit log.
