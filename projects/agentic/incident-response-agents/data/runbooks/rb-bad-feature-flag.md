# Bad feature flag rollout
<!-- fault_type=bad_feature_flag; owner=platform -->

## Symptoms
Errors in one service start a minute after a feature flag of that service was switched on, with no
deploy. The new exception names the feature's code path.

## Diagnosis
get_recent_deploys lists flag changes next to deploys. Compare the flag change time with the onset
of the errors, and check that the flag belongs to the service that is failing. A flag change on a
healthy service is not the cause.

## Remediation
Recommended action: `toggle_feature_flag` to disable the flag that was switched on
(enabled=false). Turning a flag off is fast and does not need a deploy.

## Verification
The new exception stops within a minute and the error ratio returns to baseline.

## Follow-up
Re-enable the experiment only at a small percentage after the fix, behind the experiment review.
