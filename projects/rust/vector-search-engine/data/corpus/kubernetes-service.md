# Kubernetes service

The Kubernetes service runs managed Kubernetes control planes. Larkspur supports the three most recent minor versions of Kubernetes.

## Node pools

Workloads run on node pools of compute instances. A node pool can scale from 0 to 1,000 nodes, and a cluster can hold up to 5,000 nodes.

## Upgrades

Control planes are upgraded automatically within the maintenance window. Node pools are upgraded with a surge of one extra node at a time by default.
