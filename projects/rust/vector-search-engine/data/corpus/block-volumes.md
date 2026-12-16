# Block volumes

Block volumes are network attached disks for compute instances. A volume lives in one availability zone and can be attached to one instance at a time.

## Volume types

Standard volumes deliver 3 IOPS per GB, up to 16,000 IOPS. Provisioned volumes deliver the IOPS that are configured, up to 64,000 IOPS per volume. Volumes range from 10 GB to 16 TB.

## Resizing

A volume can be grown while attached; the file system must then be extended inside the instance. Volumes cannot be shrunk.
