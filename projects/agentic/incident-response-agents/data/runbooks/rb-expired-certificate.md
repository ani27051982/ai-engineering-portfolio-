# Expired TLS certificate
<!-- fault_type=expired_certificate; owner=security -->

## Symptoms
TLS handshakes fail with "x509: certificate has expired or is not yet valid". Errors start at an
exact minute (the certificate's notAfter time) and go straight to their maximum, with no ramp.

## Diagnosis
Search the logs of the calling side for x509 and certificate. The peer named in the message is the
side whose certificate expired. Check whether that peer is an external provider or one of our
internal services with describe_service.

## Remediation
Recommended action for an external provider: `failover_dependency` on the calling service to the
provider's secondary endpoint, which has its own certificate.
Recommended action for an internal service: `escalate` to the owning team and security on call.
No automated action can issue or install a certificate, and restarting pods does not help.

## Verification
The handshake errors stop. For an internal certificate, the owning team confirms the new
certificate's expiry date.

## Follow-up
Add the certificate to expiry monitoring with a 30 day warning.
