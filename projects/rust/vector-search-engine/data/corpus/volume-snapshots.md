# Volume snapshots

Larkspur takes an automatic snapshot of every block volume at 02:00 UTC each night. Automatic snapshots are kept for 35 days. Manual snapshots are kept until they are deleted.

## Copies

Snapshots are incremental: only blocks that changed since the previous snapshot are stored. A snapshot can be copied to another region for disaster recovery.

## Restores

A restore creates a new volume from a snapshot. A restore of a 500 GB volume typically completes in about four minutes, and the volume can be attached before all blocks are loaded.
