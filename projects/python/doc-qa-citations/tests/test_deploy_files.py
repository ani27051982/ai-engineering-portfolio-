# Author: Animesh Kumar Dubey

"""The compose file, the Makefile and the Kubernetes overlays agree with each other and with the
code. Plain text checks: CI renders the overlays with kubectl and checks the compose file."""

import re

import pytest

from tests.conftest import ROOT

OVERLAYS = ROOT / "k8s" / "overlays"


def test_the_documented_compose_url_matches_the_compose_file():
    compose = (ROOT / "docker-compose.yml").read_text()
    user = re.search(r"POSTGRES_USER: (\S+)", compose).group(1)
    password = re.search(r"POSTGRES_PASSWORD: \$\{POSTGRES_PASSWORD:-([^}]+)\}", compose).group(1)
    database = re.search(r"POSTGRES_DB: (\S+)", compose).group(1)
    url = f"PG=postgresql://{user}:{password}@localhost:5432/{database}"
    assert url in (ROOT / "Makefile").read_text()
    assert url in (ROOT / "README.md").read_text()


def test_kafka_writes_to_a_volume_in_compose():
    compose = (ROOT / "docker-compose.yml").read_text()
    log_dir = re.search(r"KAFKA_LOG_DIRS: (\S+)", compose).group(1)
    assert f"- kafka-data:{log_dir}\n" in compose and "\n  kafka-data:\n" in compose


@pytest.mark.parametrize("cloud, setting, hosts", [
    ("aws", "alb.ingress.kubernetes.io/inbound-cidrs: REPLACE_WITH_ALLOWED_CIDRS", 1),
    ("azure", "REPLACE_WITH_ALLOWED_CIDRS", 2),
    ("gcp", "securityPolicy:\n    name: REPLACE_WITH_CLOUD_ARMOR_POLICY", 2),
])
def test_cloud_overlays_restrict_who_may_connect(cloud, setting, hosts):
    files = sorted((OVERLAYS / cloud).glob("ingress*.yaml"))
    assert "".join(f.read_text() for f in files).count(setting) == hosts  # the API and the UI


def test_event_hubs_gets_a_compression_it_accepts():
    assert 'KAFKA_COMPRESSION: "gzip"' in (OVERLAYS / "azure" / "configmap-patch.yaml").read_text()


def test_gke_ingress_uses_the_annotation():
    text = (OVERLAYS / "gcp" / "ingress-patch.yaml").read_text()
    assert 'kubernetes.io/ingress.class: "gce"' in text and "ingressClassName:" not in text


@pytest.mark.parametrize("cloud", ["aws", "azure", "gcp"])
def test_terraform_path_starts_at_the_project_folder(cloud):
    text = (OVERLAYS / cloud / "kustomization.yaml").read_text()
    path = re.search(r"terraform -chdir=(\S+)", text).group(1)
    assert path == f"../../../infra/terraform/{cloud}"
