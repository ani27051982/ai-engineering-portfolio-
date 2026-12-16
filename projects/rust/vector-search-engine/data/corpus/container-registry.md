# Container registry

The container registry stores OCI images and Helm charts. Repositories are private and live in one region.

## Scanning

Images are scanned for known vulnerabilities when they are pushed and again every 24 hours. Scan results are shown per tag.

## Cleanup

Cleanup policies delete untagged images after a number of days or keep only the most recent tags. Pulls from the Kubernetes service in the same region are not billed.
