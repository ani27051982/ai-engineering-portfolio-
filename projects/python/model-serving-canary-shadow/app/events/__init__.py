# Author: Animesh Kumar Dubey

"""Kafka events: versioned JSON Schemas, record encoding, producer and consumer helpers.

Event types and their topics (names configurable, see ``app.config.Settings``):

* ``prediction.logged`` on ``model-serving.predictions``, key = request id
* ``model.promoted`` and ``model.rolled_back`` on ``model-serving.releases``, key = model name

Nothing here imports confluent-kafka at module import time.
"""

PREDICTION_LOGGED = "prediction.logged"
MODEL_PROMOTED = "model.promoted"
MODEL_ROLLED_BACK = "model.rolled_back"
