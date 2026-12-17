# Author: Animesh Kumar Dubey

"""watermark_offsets retries while a new topic's partition has no leader yet."""
import pytest

from evalh.distributed.kafka_client import watermark_offsets


class _Err:
    def __init__(self, retriable: bool):
        self._retriable = retriable

    def retriable(self) -> bool:
        return self._retriable


class _Reader:
    def __init__(self, failures: int, retriable: bool = True):
        self.failures, self.retriable, self.calls = failures, retriable, 0

    def get_watermark_offsets(self, tp, timeout=-1, cached=False):
        self.calls += 1
        if self.calls <= self.failures:
            raise Exception(_Err(self.retriable))
        return 0, 7


def test_retries_a_retriable_error_until_the_leader_is_ready():
    reader = _Reader(failures=2)
    assert watermark_offsets(reader, object(), timeout_s=5) == (0, 7)
    assert reader.calls == 3


def test_a_non_retriable_error_is_raised_at_once():
    reader = _Reader(failures=1, retriable=False)
    with pytest.raises(Exception):
        watermark_offsets(reader, object(), timeout_s=5)
    assert reader.calls == 1


def test_gives_up_after_the_timeout():
    reader = _Reader(failures=10_000)
    with pytest.raises(Exception):
        watermark_offsets(reader, object(), timeout_s=0.3)
