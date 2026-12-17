# Author: Animesh Kumar Dubey

"""Kafka events: document ingestion through a worker, and question analytics.

Nothing here is imported on the default (synchronous, no broker) path. The confluent
client is imported lazily in ``kafka.py``; ``memory.py`` holds an in-memory broker with
the same small producer and consumer interface, used by the tests and the demo script.
"""

UPLOADED = "document.uploaded"
INGESTED = "document.ingested"
QUESTION_ANSWERED = "question.answered"
