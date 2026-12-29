# Author: Animesh Kumar Dubey

# IRSA: one IAM role per project, assumable only by the project's Kubernetes service account
# (system:serviceaccount:<namespace>:<project>). External Secrets Operator uses the same service account to
# read the project's secret, and the pods use it for Bedrock and, with kafka_auth_mode = "iam", for MSK.
# EKS Pod Identity (aws_eks_pod_identity_association) is an alternative with a simpler trust policy; IRSA
# is used here because External Secrets Operator and every AWS SDK support it without extra agents.

locals {
  oidc_issuer = replace(aws_eks_cluster.main.identity[0].oidc[0].issuer, "https://", "")

  # Workloads that get a role: the projects, the database bootstrap Job and, with enable_sign_in, Keycloak.
  workloads = merge(
    { for slug, p in local.projects : slug => { namespace = p.namespace, service_account = p.service_account } },
    { "db-bootstrap" = { namespace = var.bootstrap_namespace, service_account = "db-bootstrap" } },
    { for key in local.sign_in : key => { namespace = local.keycloak.namespace, service_account = local.keycloak.service_account } },
  )

  # Bedrock: allow the base model in any region (cross-region inference profiles route between regions)
  # and the inference profile itself when a profile ID such as us.<provider>.<model> is given.
  bedrock_resources = flatten([
    for id in var.bedrock_model_ids : [
      "arn:${local.partition}:bedrock:*::foundation-model/${replace(id, "/^(us|eu|apac|global)\\./", "")}",
      "arn:${local.partition}:bedrock:${var.region}:${local.account_id}:inference-profile/${id}",
    ]
  ])

  msk_topic_arn_base = replace(aws_msk_cluster.main.arn, ":cluster/", ":topic/")
  msk_group_arn_base = replace(aws_msk_cluster.main.arn, ":cluster/", ":group/")
}

data "aws_iam_policy_document" "irsa_trust" {
  for_each = local.workloads

  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.eks.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_issuer}:sub"
      values   = ["system:serviceaccount:${each.value.namespace}:${each.value.service_account}"]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_issuer}:aud"
      values   = ["sts.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "workload" {
  for_each = local.workloads

  name                 = "${local.name}-${each.key}"
  description          = "IRSA role for ${each.value.namespace}/${each.value.service_account}"
  assume_role_policy   = data.aws_iam_policy_document.irsa_trust[each.key].json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "project" {
  for_each = local.projects

  statement {
    sid       = "ReadOwnRuntimeSecret"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = [aws_secretsmanager_secret.runtime[each.key].arn]
  }

  statement {
    sid       = "DecryptViaSecretsManager"
    actions   = ["kms:Decrypt"]
    resources = [local.kms_key_arn]

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["secretsmanager.${var.region}.amazonaws.com"]
    }
  }

  dynamic "statement" {
    for_each = var.enable_bedrock && length(local.bedrock_resources) > 0 ? [1] : []
    content {
      sid = "InvokeApprovedBedrockModels"
      # The Converse API is authorised by these two actions as well.
      actions   = ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"]
      resources = local.bedrock_resources
    }
  }

  dynamic "statement" {
    for_each = local.kafka_scram ? [] : [1]
    content {
      sid       = "MskConnect"
      actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster", "kafka-cluster:WriteDataIdempotently"]
      resources = [aws_msk_cluster.main.arn]
    }
  }

  dynamic "statement" {
    for_each = local.kafka_scram ? [] : [1]
    content {
      sid = "MskTopics"
      actions = [
        "kafka-cluster:CreateTopic",
        "kafka-cluster:DescribeTopic",
        "kafka-cluster:DescribeTopicDynamicConfiguration",
        "kafka-cluster:AlterTopic",
        "kafka-cluster:ReadData",
        "kafka-cluster:WriteData",
      ]
      resources = ["${local.msk_topic_arn_base}/${lookup(var.kafka_topic_prefixes, each.key, "")}*"]
    }
  }

  dynamic "statement" {
    for_each = local.kafka_scram ? [] : [1]
    content {
      sid       = "MskConsumerGroups"
      actions   = ["kafka-cluster:AlterGroup", "kafka-cluster:DescribeGroup"]
      resources = ["${local.msk_group_arn_base}/${lookup(var.kafka_topic_prefixes, each.key, "")}*"]
    }
  }
}

resource "aws_iam_role_policy" "project" {
  for_each = local.projects

  name   = "runtime"
  role   = aws_iam_role.workload[each.key].id
  policy = data.aws_iam_policy_document.project[each.key].json
}

data "aws_iam_policy_document" "db_bootstrap" {
  statement {
    sid       = "ReadBootstrapSecret"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = [aws_secretsmanager_secret.db_bootstrap.arn]
  }

  statement {
    sid       = "DecryptViaSecretsManager"
    actions   = ["kms:Decrypt"]
    resources = [local.kms_key_arn]

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["secretsmanager.${var.region}.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "db_bootstrap" {
  name   = "db-bootstrap"
  role   = aws_iam_role.workload["db-bootstrap"].id
  policy = data.aws_iam_policy_document.db_bootstrap.json
}
