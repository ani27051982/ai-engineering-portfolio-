# Author: Animesh Kumar Dubey

# Google Cloud Managed Service for Apache Kafka. Brokers are reached through Private Service Connect
# endpoints created in the GKE subnet, so traffic stays in the VPC. Clients authenticate with their Google
# service account (Workload Identity) over SASL_SSL: OAUTHBEARER with a Google token (from Google's login
# callback handler or its local auth server as a sidecar), or SASL/PLAIN with a service account key or an access
# token as the password. Access is granted with roles/managedkafka.client in identity.tf.

locals {
  kafka_cluster_id = "${local.name}-kafka"
  kafka_bootstrap  = "bootstrap.${local.kafka_cluster_id}.${var.region}.managedkafka.${var.project_id}.cloud.goog:9092"

  kafka_topics = merge([
    for slug, topics in var.kafka_topics : {
      for t in topics : "${slug}/${t.name}" => t
    } if contains(var.projects, slug)
  ]...)
}

resource "google_managed_kafka_cluster" "main" {
  cluster_id = local.kafka_cluster_id
  location   = var.region

  capacity_config {
    vcpu_count   = var.kafka_vcpu_count
    memory_bytes = var.kafka_memory_gib * 1024 * 1024 * 1024
  }

  gcp_config {
    kms_key = var.kms_key_name

    access_config {
      network_configs {
        subnet = google_compute_subnetwork.nodes.id
      }
    }
  }

  rebalance_config {
    mode = "AUTO_REBALANCE_ON_SCALE_UP"
  }

  labels = local.labels

  depends_on = [google_project_service.enabled]
}

resource "google_managed_kafka_topic" "topic" {
  for_each = local.kafka_topics

  topic_id           = each.value.name
  cluster            = google_managed_kafka_cluster.main.cluster_id
  location           = var.region
  partition_count    = each.value.partitions
  replication_factor = each.value.replication_factor
  configs            = each.value.configs
}
