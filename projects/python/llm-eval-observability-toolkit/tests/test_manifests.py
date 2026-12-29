# The deployment files keep three promises: a cloud overlay that publishes the API and the dashboard
# (reads have no login) admits only the listed address ranges, the managed brokers get settings they
# accept, and docker compose passes the judge's keys on.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import yaml

from tests.conftest import ROOT

OVERLAYS = ROOT / "k8s" / "overlays"


def docs(path: str) -> list:
    return [d for d in yaml.safe_load_all((OVERLAYS / path).read_text()) if d]


def values(patch: list[dict], path: str) -> dict:
    return next(op["value"] for op in patch if op["path"] == path)


def test_every_public_host_has_an_allow_list():
    aws = values(docs("aws/ingress-patch.yaml")[0], "/metadata/annotations")
    assert aws["alb.ingress.kubernetes.io/inbound-cidrs"] == "REPLACE_WITH_ALLOWED_CIDRS"
    allow = "nginx.ingress.kubernetes.io/whitelist-source-range"
    assert docs("azure/ingress.yaml")[0]["metadata"]["annotations"][allow] == "REPLACE_WITH_ALLOWED_CIDRS"
    assert values(docs("azure/ingress-patch.yaml")[0], "/metadata/annotations/" + allow.replace("/", "~1"))
    backends = [d for d in docs("gcp/ingress.yaml") if d["kind"] == "BackendConfig"]
    assert {d["metadata"]["name"] for d in backends if d["spec"].get("securityPolicy")} == {"llmobs-api", "llmobs-ui"}


def test_gke_and_event_hubs_get_what_they_accept():
    patch = docs("gcp/ingress-patch.yaml")[0]
    assert values(patch, "/metadata/annotations")["kubernetes.io/ingress.class"] == "gce"
    assert "ingressClassName" not in values(patch, "/spec")
    assert docs("azure/configmap-patch.yaml")[0]["data"]["KAFKA_COMPRESSION_TYPE"] == "gzip"


def test_compose_passes_the_judge_keys_on():
    env = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]["api"]["environment"]
    assert {"LLMOBS_JUDGE", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"} <= set(env)
