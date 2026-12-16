# Database backups

Managed Postgres takes a full backup every day and archives the write-ahead log continuously. Backups are kept for 7 days by default; the retention can be raised to 35 days.

## Point in time recovery

Point in time recovery restores a database to any second within the retention period. The restore always creates a new cluster; it never overwrites the source cluster.

## Cross-region copies

Daily backups can be copied to a second region. Copies are billed as backup storage in the destination region.
