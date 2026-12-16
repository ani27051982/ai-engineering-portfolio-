# Certificates

The certificate service issues free TLS certificates for domains that the owner controls. Ownership is proven with a DNS record.

## Renewal

Issued certificates are valid for 90 days and renew automatically 30 days before they expire. Renewal fails if the validation record has been removed, and the owner receives an email 14 days before expiry.

## Imported certificates

Certificates from another authority can be imported, but they are not renewed automatically.
