# Memory leak: memory climbing until containers are OOMKilled
<!-- fault_type=memory_leak; owner=platform -->

## Symptoms
memory_utilization of a service rises steadily, minute after minute, instead of staying flat.
Garbage collection pauses grow ("GC pause exceeded the threshold") and containers are OOMKilled
with exit code 137, which shows up as error spikes and rising latency.

## Diagnosis
Query memory_utilization for the last 30 minutes and look for a straight upward slope. Search the
logs for OOMKilled and GC pause. A memory leak is in the code of the service, so check whether a
release went out shortly before the slope started.

## Remediation
Recommended action: `restart_pods` on the leaking service with a rolling restart of at most 25
percent of the pods at a time. A restart is a mitigation, not a fix: memory starts to climb again.
If the leak arrived with a release, `rollback_deploy` of that release is an acceptable alternative.

## Verification
Memory drops to its baseline after the restart and the error ratio recovers. Watch the slope: the
time until the next OOM kill tells how urgent the code fix is.

## Follow-up
Take a heap dump from one pod before it is restarted next time; open a ticket for the owning team.
