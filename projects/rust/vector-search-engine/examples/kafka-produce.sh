#!/usr/bin/env sh

# Author: Animesh Kumar Dubey

# Produces one upsert to vse.vectors.upsert with the key the consumer expects
# ("<collection>/<id>"), using the Kafka console producer. KAFKA_BIN points at the
# Kafka distribution's bin/ directory.
set -eu
KAFKA_BIN=${KAFKA_BIN:-/opt/kafka/bin}
BROKERS=${BROKERS:-localhost:9092}
FILE=${1:-examples/kafka-upsert.json}
collection=$(sed -n 's/.*"collection": *"\([^"]*\)".*/\1/p' "$FILE")
id=$(sed -n 's/.*"id": *"\([^"]*\)".*/\1/p' "$FILE" | head -1)
printf '%s/%s|%s\n' "$collection" "$id" "$(tr -d '\n' < "$FILE")" | \
  "$KAFKA_BIN/kafka-console-producer.sh" --bootstrap-server "$BROKERS" --topic vse.vectors.upsert \
    --property parse.key=true --property key.separator='|'
echo "produced $collection/$id"
