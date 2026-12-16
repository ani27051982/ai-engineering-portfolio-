# Escalation policy for automated responders
<!-- fault_type=general; owner=incident-management -->

## When to escalate
Escalate to a human when the root cause is unknown, when the evidence does not support a single
hypothesis, when no action in the catalog addresses the cause (for example an expired internal
certificate), when an action was denied by policy, or when a mitigation did not work.

## How
The escalation names the incident, the current hypothesis with its evidence, what was tried, and
what the responder recommends. It never retries a denied action with different parameters.
