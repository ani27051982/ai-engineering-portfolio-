# Object storage

Object storage keeps files as objects in buckets. Bucket names are unique across Larkspur. A single object can be up to 5 TB; uploads larger than 100 MB should use multipart upload.

## Durability

Objects are stored in three zones of a region and are designed for eleven nines of durability. Reads after a successful write always return the new data.

## Access

Buckets are private by default. Access is granted with roles or with presigned URLs, which expire after at most seven days.
