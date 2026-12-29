# Author: Animesh Kumar Dubey

# Amazon MSK (provisioned) with one broker per AZ in the private subnets, TLS between clients and brokers
# and between brokers, encryption at rest with the platform key, and either SASL/SCRAM (a username and
# password per project, stored in Secrets Manager and associated with the cluster) or IAM auth.

locals {
  kafka_scram = var.kafka_auth_mode == "scram"

  kafka_bootstrap = local.kafka_scram ? aws_msk_cluster.main.bootstrap_brokers_sasl_scram : aws_msk_cluster.main.bootstrap_brokers_sasl_iam

  # Topics are created by each project's topic Job or admin client, so auto-creation stays off and
  # replication defaults match a three-AZ cluster.
  kafka_server_properties = <<-EOT
    auto.create.topics.enable=false
    default.replication.factor=${min(3, var.az_count)}
    min.insync.replicas=${min(2, var.az_count)}
    num.partitions=3
    log.retention.hours=168
    allow.everyone.if.no.acl.found=true
  EOT
}

resource "aws_cloudwatch_log_group" "msk" {
  name              = "/aws/msk/${local.name}"
  retention_in_days = var.log_retention_days
}

resource "aws_msk_configuration" "main" {
  # A new Kafka version replaces the configuration, and the new one is created while the old one still exists,
  # so the version is part of the name (letters, digits and hyphens only).
  name              = "${local.name}-kafka-${replace(var.kafka_version, ".", "-")}"
  kafka_versions    = [var.kafka_version]
  server_properties = local.kafka_server_properties

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_msk_cluster" "main" {
  cluster_name           = "${local.name}-kafka"
  kafka_version          = var.kafka_version
  number_of_broker_nodes = var.az_count

  broker_node_group_info {
    instance_type   = var.kafka_broker_instance_type
    client_subnets  = aws_subnet.private[*].id
    security_groups = [aws_security_group.data["kafka"].id]

    storage_info {
      ebs_storage_info {
        volume_size = var.kafka_broker_volume_size_gb
      }
    }
  }

  client_authentication {
    unauthenticated = false

    sasl {
      scram = local.kafka_scram
      iam   = !local.kafka_scram
    }
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = local.kms_key_arn

    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.main.arn
    revision = aws_msk_configuration.main.latest_revision
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk.name
      }
    }
  }

  tags = { Name = "${local.name}-kafka" }
}

# --- SASL/SCRAM credentials -----------------------------------------------------------------------------
# MSK reads SCRAM users from Secrets Manager secrets whose names start with AmazonMSK_ and that are
# encrypted with a customer managed key.

resource "random_password" "kafka_project" {
  for_each = local.kafka_scram ? local.projects : {}

  length           = 32
  special          = true
  override_special = "-_"
}

resource "aws_secretsmanager_secret" "kafka_scram" {
  for_each = local.kafka_scram ? local.projects : {}

  name                    = "AmazonMSK_${local.name}_${each.value.database}"
  description             = "MSK SASL/SCRAM credentials for ${each.key}"
  kms_key_id              = local.kms_key_arn
  recovery_window_in_days = var.deletion_protection ? 30 : 0
}

resource "aws_secretsmanager_secret_version" "kafka_scram" {
  for_each = local.kafka_scram ? local.projects : {}

  secret_id = aws_secretsmanager_secret.kafka_scram[each.key].id
  secret_string = jsonencode({
    username = each.value.database
    password = random_password.kafka_project[each.key].result
  })
}

resource "aws_msk_single_scram_secret_association" "project" {
  for_each = local.kafka_scram ? local.projects : {}

  cluster_arn = aws_msk_cluster.main.arn
  secret_arn  = aws_secretsmanager_secret.kafka_scram[each.key].arn

  depends_on = [aws_secretsmanager_secret_version.kafka_scram]
}

# MSK must be allowed to read the SCRAM secrets.
data "aws_iam_policy_document" "kafka_scram_secret" {
  for_each = local.kafka_scram ? local.projects : {}

  statement {
    sid       = "AWSKafkaResourcePolicy"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.kafka_scram[each.key].arn]

    principals {
      type        = "Service"
      identifiers = ["kafka.amazonaws.com"]
    }
  }
}

resource "aws_secretsmanager_secret_policy" "kafka_scram" {
  for_each = local.kafka_scram ? local.projects : {}

  secret_arn = aws_secretsmanager_secret.kafka_scram[each.key].arn
  policy     = data.aws_iam_policy_document.kafka_scram_secret[each.key].json
}
