# Compute instances

A compute instance is a virtual machine that runs in one availability zone. Instances boot from an image and attach a boot volume of at least 20 GB.

## Lifecycle

An instance can be running, stopped or terminated. A stopped instance keeps its volumes and private address, and is not billed for compute time. A terminated instance cannot be restarted, and its boot volume is deleted unless delete protection is set.

## Maintenance

Larkspur live-migrates instances during host maintenance. When live migration is not possible, the instance is restarted and the owner is notified at least 72 hours in advance.
