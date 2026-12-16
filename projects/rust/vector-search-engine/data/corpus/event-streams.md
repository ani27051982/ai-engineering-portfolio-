# Event streams

Event streams is a managed Apache Kafka compatible service. Clients connect with SASL over TLS on port 9093.

## Partitions and retention

A topic has between 1 and 256 partitions. Records are retained for 7 days by default and up to 90 days. Records with the same key always go to the same partition, which keeps their order.

## Throughput

Each partition accepts up to 5 MB per second of writes. Consumer groups track their offsets in the service.
