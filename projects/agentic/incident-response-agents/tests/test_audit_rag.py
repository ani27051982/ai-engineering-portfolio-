# Tests for the audit hash chain and redaction, BM25 and RRF ranking, runbook
# chunking and episodic memory.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from incident_agents.config import Settings
from incident_agents.policy.audit import GENESIS_HASH, build_entry, redact, verify_chain
from incident_agents.rag.corpus import load_history, load_runbooks
from incident_agents.rag.knowledge import MemoryKnowledge
from incident_agents.rag.retrieval import BM25, HashingEmbedder, rrf, tokenize
from incident_agents.sim.scenarios import FAULT_TYPES

SETTINGS = Settings()


def chain(n: int) -> list[dict]:
    entries, prev = [], GENESIS_HASH
    for i in range(1, n + 1):
        e = build_entry(
            {
                "incident_id": "i",
                "run_id": "r",
                "actor": "a",
                "kind": "tool_call",
                "name": f"t{i}",
                "args": {"api_key": "secret", "n": i},
                "outcome": "ok",
            },
            i,
            prev,
            datetime(2026, 1, 1, tzinfo=UTC),
        )
        entries.append(e)
        prev = e["hash"]
    return entries


def test_audit_chain_verifies_and_redacts():
    entries = chain(5)
    assert verify_chain(entries)[0]
    assert entries[0]["args"]["api_key"] == "[REDACTED]"
    assert redact({"x": "y" * 400})["x"].endswith("[truncated]")


@pytest.mark.parametrize("tamper", ["edit", "delete", "reorder"])
def test_audit_chain_detects_tampering(tamper):
    entries = chain(5)
    if tamper == "edit":
        entries[2]["outcome"] = "denied"
    elif tamper == "delete":
        del entries[2]
    else:
        entries[1], entries[2] = entries[2], entries[1]
    ok, message = verify_chain(entries)
    assert not ok and message


def test_bm25_and_rrf():
    docs = [tokenize("database connection pool exhausted"), tokenize("feature flag rollout")]
    scores = BM25(docs).scores(tokenize("connection pool"))
    assert scores[0] > 0 and scores[1] == 0
    fused = rrf({"bm25": ["a", "b"], "vector": ["b", "c"]}, k=60)
    assert fused[0][0] == "b"  # in both lists
    assert fused[0][2] == {"bm25": 2, "vector": 1}
    assert abs(fused[0][1] - (1 / 62 + 1 / 61)) < 1e-12


def test_runbooks_are_chunked_with_metadata():
    docs = load_runbooks(SETTINGS.runbooks_dir)
    assert 15 <= len({d.meta["runbook_id"] for d in docs}) <= 25
    fault_types = {d.meta.get("fault_type") for d in docs}
    assert set(FAULT_TYPES) <= fault_types
    assert all(d.id.startswith(d.meta["runbook_id"] + "#") for d in docs)


QUERIES = {
    "bad_deploy": "error rate jumped right after a release, how do I roll back the deploy",
    "memory_leak": "memory keeps climbing, GC pauses and OOMKilled pods",
    "db_pool_exhaustion": "timed out acquiring connection from pool",
    "expired_certificate": "TLS handshake failed x509 certificate has expired",
    "bad_feature_flag": "errors started when an experiment flag was enabled",
    "cpu_throttling": "CPU throttling on a shared node pool, latency up",
    "cache_stampede": "cache miss storm after the cache restarted empty",
    "cache_poisoning": "failed to deserialize cached value unknown field",
    "transient_spike": "short latency spike that already recovered",
    "upstream_outage": "payment provider returns 503, fail over to the secondary provider",
}


@pytest.mark.parametrize("fault", sorted(QUERIES))
def test_hybrid_search_finds_the_runbook_of_each_fault(fault):
    kn = MemoryKnowledge.from_files(SETTINGS.runbooks_dir, SETTINGS.history_file, HashingEmbedder())
    hits = kn.search_runbooks(QUERIES[fault], k=3)
    assert fault in {h["fault_type"] for h in hits}, [h["chunk_id"] for h in hits]
    assert set(hits[0]["ranks"]) <= {"keyword", "vector"}


def test_episodic_memory_learns_new_incidents():
    kn = MemoryKnowledge.from_files(SETTINGS.runbooks_dir, SETTINGS.history_file)
    before = kn.counts()
    kn.remember(
        {
            "id": "inc-new",
            "title": "zebra outage on stripes",
            "service": "search",
            "fault_type": "memory_leak",
            "symptoms": "zebra stripes fading",
            "root_cause": "leak",
            "resolution": "restart_pods search",
        }
    )
    assert kn.counts() != before
    assert kn.find_similar_incidents("zebra stripes", k=1)[0]["incident_id"] == "inc-new"
    assert len(load_history(SETTINGS.history_file)) >= 10
