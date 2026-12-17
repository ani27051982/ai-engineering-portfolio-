# Author: Animesh Kumar Dubey

# Shared naming, per-project settings and the customer managed KMS key used for encryption at rest.

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

data "aws_availability_zones" "available" {
  state = "available"

  filter {
    name   = "opt-in-status"
    values = ["opt-in-not-required"]
  }
}

locals {
  name       = "${var.name_prefix}-${var.environment}"
  account_id = data.aws_caller_identity.current.account_id
  partition  = data.aws_partition.current.partition
  azs        = slice(data.aws_availability_zones.available.names, 0, var.az_count)

  tags = merge(var.tags, {
    "project"     = "ai-engineering-portfolio"
    "environment" = var.environment
    "managed-by"  = "terraform"
  })

  # One entry per project. The Kubernetes service account is named after the project and lives in the
  # project's namespace; External Secrets Operator and the application pods both use it.
  projects = {
    for idx, slug in var.projects : slug => {
      namespace       = lookup(var.project_namespaces, slug, slug)
      service_account = slug
      database        = replace(slug, "-", "_")
      db_user         = "${replace(slug, "-", "_")}_app"
      redis_db        = idx
      secret_name     = "${local.name}/${slug}/runtime"
    }
  }

  kms_key_arn = var.kms_key_arn != null ? var.kms_key_arn : aws_kms_key.platform[0].arn
}

resource "aws_kms_key" "platform" {
  count = var.kms_key_arn == null ? 1 : 0

  description             = "${local.name} encryption at rest (EKS secrets, RDS, ElastiCache, MSK, Secrets Manager, ECR)"
  enable_key_rotation     = true
  deletion_window_in_days = var.deletion_protection ? 30 : 7

  tags = { Name = "${local.name}-platform" }
}

resource "aws_kms_alias" "platform" {
  count = var.kms_key_arn == null ? 1 : 0

  name          = "alias/${local.name}-platform"
  target_key_id = aws_kms_key.platform[0].key_id
}
