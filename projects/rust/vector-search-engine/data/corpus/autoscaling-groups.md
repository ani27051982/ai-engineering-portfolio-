# Autoscaling groups

An autoscaling group keeps a number of identical instances running from a template. The group replaces instances that fail health checks.

## Scaling policies

A target tracking policy adds or removes instances to keep a metric, such as average CPU use, near a target. Scale-out decisions are evaluated every 60 seconds. After a scale-in, the group waits for a cooldown of 300 seconds by default before removing more instances.

## Limits

A group can hold at most 500 instances. Instances are spread across all zones of the region unless the group is pinned to specific zones.
