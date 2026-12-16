# Transient latency or error spike
<!-- fault_type=transient_spike; owner=platform -->

## Symptoms
An alert fired on a short spike in latency or errors, but by the time anyone looks the metrics are
back at baseline. Nothing was deployed and no dependency is unhealthy.

## Diagnosis
Query the metric for the last 30 minutes: an onset followed by recovery, and recent values inside
the normal band, mean the spike is over.

## Remediation
Recommended action: `none`. Do not change anything in production for a spike that has already
recovered. Record the incident as resolved, transient, and keep watching.

## Verification
The metric stays at baseline for the next 15 minutes.

## Follow-up
If the same spike repeats, open a ticket to find its cause (garbage collection, a periodic job).
