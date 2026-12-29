# Author: Animesh Kumar Dubey

"""Kafka adapter: settings from the environment, produce helpers against fake clients, real librdkafka
accepting our client configs, fast failure when no broker answers, and the CLI's Kafka paths."""

import pytest

from evalh.cli import main
from evalh.distributed.kafka_client import (ConfluentFactory, DeliveryError, KafkaSettings, KafkaUnavailable,
                                            MessageRefused, partitions_of, produce, produce_and_wait)
from tests.conftest import BASELINE_PATH, SUITE_PATH

STUB = {"LLM_PROVIDER": "stub"}
# A localhost port nothing listens on: the clients start, but no broker ever answers.
NO_BROKER = "127.0.0.1:1"


def test_settings_from_env_defaults_and_overrides():
    s = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "k:9092"})
    assert (s.trials_topic, s.results_topic, s.runs_topic, s.dlq_topic, s.worker_group) == (
        "evalh.trials", "evalh.results", "evalh.runs", "evalh.trials.dlq", "evalh-workers")
    assert s.topic_partitions() == {"evalh.trials": 6, "evalh.results": 3, "evalh.runs": 3, "evalh.trials.dlq": 1}
    s2 = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "k:9092", "KAFKA_TOPIC_TRIALS": "t",
                                 "KAFKA_WORKER_GROUP": "g", "KAFKA_DELIVERY_TIMEOUT_S": "5"})
    assert s2.trials_topic == "t" and s2.worker_group == "g"
    assert s2.producer_config("c")["delivery.timeout.ms"] == 5000
    with pytest.raises(ValueError, match="KAFKA_BOOTSTRAP_SERVERS"):
        KafkaSettings.from_env({})


class FakeMsg:
    def __init__(self, partition=2, offset=41):
        self._p, self._o = partition, offset

    def partition(self):
        return self._p

    def offset(self):
        return self._o


class FakeProducer:
    """Records produce() arguments; queue full on the first call; delivery outcome configurable."""

    def __init__(self, delivery_error=None, ack=True, buffer_full_times=1):
        self.calls, self.polls, self.pending = [], 0, []
        self.delivery_error, self.ack, self.buffer_full_times = delivery_error, ack, buffer_full_times

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None):
        if self.buffer_full_times:
            self.buffer_full_times -= 1
            raise BufferError("Local: Queue full")
        self.calls.append({"topic": topic, "value": value, "key": key, "headers": headers})
        self.pending.append(on_delivery)

    def poll(self, timeout):
        self.polls += 1
        return 0

    def flush(self, timeout):
        if self.ack:
            for cb in self.pending:
                cb(self.delivery_error, FakeMsg())
            self.pending = []
        return len(self.pending)


def test_produce_and_wait_maps_key_value_headers_and_retries_full_queue():
    p = FakeProducer()
    assert produce_and_wait(p, "evalh.results", "run-1", b'{"a":1}', [("schema-version", b"1")], 1) == (2, 41)
    assert p.polls == 1  # served delivery reports once while the queue was full
    assert p.calls == [{"topic": "evalh.results", "value": b'{"a":1}', "key": b"run-1",
                        "headers": [("schema-version", b"1")]}]


def test_produce_and_wait_raises_on_delivery_error_and_on_no_ack():
    with pytest.raises(DeliveryError, match="produce to t failed: Broker: Not enough in-sync replicas"):
        produce_and_wait(FakeProducer("Broker: Not enough in-sync replicas"), "t", "k", b"v", [], 1)
    with pytest.raises(DeliveryError, match="no acknowledgement from t within 0 s"):
        produce_and_wait(FakeProducer(ack=False, buffer_full_times=0), "t", "k", b"v", [], 0.2)


def test_librdkafka_accepts_our_client_configs():
    """Real confluent-kafka clients built from our configs (catches a misspelt property); no broker needed."""
    s = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": NO_BROKER})
    f = ConfluentFactory()
    quiet = {"log_level": 0}
    producer = f.producer({**s.producer_config("t-producer"), **quiet})
    assert producer.flush(0) == 0
    for cfg in (s.worker_consumer_config("t-worker"), s.reader_consumer_config("t-reader", "evalh-test")):
        consumer = f.consumer({**cfg, **quiet})
        consumer.close()
    tp = f.topic_partition("evalh.results", 1, 7)
    assert (tp.topic, tp.partition, tp.offset) == ("evalh.results", 1, 7)
    nt = f.new_topic("evalh.runs", 3, 1, {"retention.ms": "-1"})
    assert (nt.topic, nt.num_partitions, nt.replication_factor) == ("evalh.runs", 3, 1)


def test_metadata_fails_fast_when_no_broker_answers():
    s = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": NO_BROKER})
    consumer = ConfluentFactory().consumer({**s.reader_consumer_config("t", "evalh-test"), "log_level": 0})
    try:
        with pytest.raises(KafkaUnavailable, match="cannot read metadata for topic evalh.results"):
            partitions_of(consumer, "evalh.results", timeout_s=1)
    finally:
        consumer.close()


def test_cli_kafka_paths_exit_codes(tmp_path, capsys):
    run = ["run", str(SUITE_PATH), "--target", "demo", "--out", str(tmp_path), "--transport", "kafka"]
    assert main(run, STUB) == 2
    assert "KAFKA_BOOTSTRAP_SERVERS" in capsys.readouterr().err
    env = {**STUB, "KAFKA_BOOTSTRAP_SERVERS": NO_BROKER, "KAFKA_METADATA_TIMEOUT_S": "1"}
    assert main(run, env) == 3
    assert "error: kafka: cannot read metadata" in capsys.readouterr().err
    assert main(["trend", "support-agent"], env) == 3


def test_cli_memory_transport_gates_and_publishes(tmp_path, capsys):
    args = ["run", str(SUITE_PATH), "--out", str(tmp_path), "--transport", "memory", "--workers", "3",
            "--baseline", str(BASELINE_PATH)]
    assert main(args + ["--target", "demo"], STUB) == 0
    out = capsys.readouterr().out
    assert "Gate: PASS" in out and "Transport memory" in out and "54/54 results" in out
    assert "Published run.completed to evalh.runs" in out
    assert main(args + ["--target", "demo-regressed"], STUB) == 1
    assert "Pass rate 0.333 (18/54 trials)" in capsys.readouterr().out
    assert main(args + ["--target", "nope"], STUB) == 2


def test_a_message_the_broker_can_never_take_is_told_from_an_outage():
    """Real librdkafka: over message.max.bytes it raises from produce() before anything is sent."""
    s = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": NO_BROKER})
    producer = ConfluentFactory().producer({**s.producer_config("t-large"), "log_level": 0})
    with pytest.raises(MessageRefused, match="MSG_SIZE_TOO_LARGE"):
        produce(producer, "t", "k", b"x" * 1_200_000, [], lambda err, msg: None)

    class Err:
        def __init__(self, code):
            self._code = code

        def code(self):
            return self._code

    with pytest.raises(MessageRefused):
        produce_and_wait(FakeProducer(Err(10)), "t", "k", b"v", [], 1)
    with pytest.raises(DeliveryError) as err:
        produce_and_wait(FakeProducer(Err(-192)), "t", "k", b"v", [], 1)  # timed out: the broker is away
    assert not isinstance(err.value, MessageRefused)
