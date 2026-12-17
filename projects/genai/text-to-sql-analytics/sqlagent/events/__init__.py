# Author: Animesh Kumar Dubey

"""Kafka events: JSON Schemas and codec, clients and topic setup, the synchronous
publisher, the audit and feedback sinks the API uses, and the two consumers (audit log
and feedback). confluent_kafka is imported lazily, so nothing here needs a broker until a
worker or publisher is actually started."""
