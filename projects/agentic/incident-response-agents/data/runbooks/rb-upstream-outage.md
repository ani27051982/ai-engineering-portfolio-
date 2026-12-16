# Upstream dependency outage (payment provider, e-mail provider)
<!-- fault_type=upstream_outage; owner=payments -->

## Symptoms
A service that calls an external provider returns errors; its logs say "upstream <provider>
returned 503" or "connection refused". The provider's success_rate as measured by our probes
drops. Callers further up see HTTP 502 from the service, so the alert often fires on checkout or
the gateway rather than on the service that talks to the provider.

## Diagnosis
Follow the errors down the dependency graph with get_service_dependencies and query_metrics until
you reach the provider whose success_rate fell. The root cause is the provider, not our service.

## Remediation
Recommended action: `failover_dependency` on the calling service, switching the failing provider
to its secondary (payment-provider-b, email-provider-b). Failover moves real customer traffic and
needs a human approval.

## Verification
The calling service's error ratio returns to baseline within a few minutes of the failover.

## Follow-up
Open a case with the provider. Fail back only after the provider confirms recovery.
