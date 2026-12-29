# Author: Animesh Kumar Dubey

"""A slow candidate in shadow mode must be invisible to callers and to the probes."""

from __future__ import annotations

import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import uvicorn

from app.mirror import MirrorPool
from tests.fakes import SlowModel


def test_a_slow_candidate_delays_neither_callers_nor_probes(client, registry, models,
                                                            admin_headers, rows, monkeypatch):
    monkeypatch.setattr(SlowModel, "delay_s", 2.0)
    registry.register(SlowModel(models["baseline"]))  # v5
    r = client.post("/admin/router", json={"candidate_version": "v5", "mode": "shadow"},
                    headers=admin_headers)
    assert r.status_code == 200
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        server = uvicorn.Server(uvicorn.Config(client.app, log_level="error", lifespan="off"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{sock.getsockname()[1]}"
        with httpx.Client(base_url=base, timeout=60) as http:
            while not server.started:
                time.sleep(0.02)

            def call(i):
                resp = http.get("/livez") if i % 10 == 0 else http.post(
                    "/predict", json={"features": rows[0]})
                assert resp.status_code == 200

            start = time.monotonic()
            with ThreadPoolExecutor(20) as pool:
                list(pool.map(call, range(400)))
            took = time.monotonic() - start
        server.should_exit = True
        thread.join(10)
    # 360 copies of 2 s: on the 40 threads that answer callers they would take 18 s.
    assert took < 12
    metrics = client.get("/metrics").text
    assert 'gateway_mirror_dropped_total{version="v5"}' in metrics  # 4 threads, 200 may wait


def test_the_pool_drops_what_does_not_fit_and_finishes_the_rest_on_close():
    gate, done = threading.Event(), []
    pool = MirrorPool(workers=1, queue_size=2)

    def task():
        gate.wait(10)
        done.append(1)

    assert pool.submit(task)
    while pool._queue.qsize():  # until the thread has taken it
        time.sleep(0.01)
    assert [pool.submit(task) for _ in range(3)] == [True, True, False]
    assert pool.wait(0.05) is False
    assert pool.close(0.05) == 3
    assert pool.submit(task) is False  # closed
    gate.set()
    assert pool.wait(10) and len(done) == 3


def test_a_copy_that_raises_does_not_end_its_thread():
    pool = MirrorPool(workers=1)
    done = []
    pool.submit(lambda: 1 / 0)
    pool.submit(lambda: done.append(1))
    assert pool.close(10) == 0 and done == [1]


def test_shutdown_scores_the_queued_copies_before_the_log_is_closed(client, registry, models,
                                                                    admin_headers, rows,
                                                                    monkeypatch):
    monkeypatch.setattr(SlowModel, "delay_s", 0.1)
    registry.register(SlowModel(models["baseline"]))
    client.post("/admin/router", json={"candidate_version": "v5", "mode": "shadow"},
                headers=admin_headers)
    for _ in range(8):
        client.post("/predict", json={"features": rows[0]})
    service = client.app.state.service
    service.close()
    assert sum(r.role == "mirror" for r in service.log.snapshot()) == 8
