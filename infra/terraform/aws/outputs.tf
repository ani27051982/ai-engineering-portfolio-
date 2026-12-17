# Terraform outputs for AWS: EKS cluster, ECR repos, data store endpoints and
# per-project workload values.
#
# Author: Animesh Kumar Dubey

output "region" {
  description = "AWS region."
  value       = var.region
}

output "cluster_name" {
  description = "EKS cluster name."
  value       = aws_eks_cluster.main.name
}

output "cluster_endpoint" {
  description = "EKS API endpoint."
  value       = aws_eks_cluster.main.endpoint
}

output "kubeconfig_command" {
  description = "Command that writes a kubeconfig entry for the cluster."
  value       = "aws eks update-kubeconfig --region ${var.region} --name ${aws_eks_cluster.main.name}"
}

output "ecr_registry" {
  description = "ECR registry host for docker login."
  value       = "${local.account_id}.dkr.ecr.${var.region}.amazonaws.com"
}

output "ecr_repositories" {
  description = "ECR repository URL per project."
  value       = { for slug, repo in aws_ecr_repository.project : slug => repo.repository_url }
}

output "postgres_endpoint" {
  description = "RDS endpoint (private)."
  value       = aws_db_instance.postgres.address
}

output "redis_endpoint" {
  description = "ElastiCache primary endpoint (private, TLS)."
  value       = aws_elasticache_replication_group.redis.primary_endpoint_address
}

output "kafka_bootstrap_servers" {
  description = "MSK bootstrap brokers for the selected auth mode (private, TLS)."
  value       = local.kafka_bootstrap
}

output "kafka_auth_mode" {
  description = "MSK client authentication mode."
  value       = var.kafka_auth_mode
}

output "workloads" {
  description = "Per project: namespace, service account, IAM role ARN for the eks.amazonaws.com/role-arn annotation, Secrets Manager secret name and image repositories (API and web UI). Feed these into k8s/overlays/aws of each project."
  value = {
    for slug, p in local.projects : slug => {
      namespace       = p.namespace
      service_account = p.service_account
      role_arn        = aws_iam_role.workload[slug].arn
      secret_name     = aws_secretsmanager_secret.runtime[slug].name
      image           = aws_ecr_repository.project[slug].repository_url
      ui_image        = aws_ecr_repository.project["${slug}-ui"].repository_url
      redis_db        = p.redis_db
    }
  }
}

output "db_bootstrap" {
  description = "Values for infra/k8s/db-bootstrap/overlays/aws."
  value = {
    namespace       = var.bootstrap_namespace
    service_account = "db-bootstrap"
    role_arn        = aws_iam_role.workload["db-bootstrap"].arn
    secret_name     = aws_secretsmanager_secret.db_bootstrap.name
  }
}

output "llm" {
  description = "LLM endpoint settings for the projects' ConfigMaps (non-secret)."
  value = {
    provider         = var.enable_bedrock ? "bedrock" : "none"
    region           = var.region
    model_ids        = var.bedrock_model_ids
    private_endpoint = var.enable_bedrock ? aws_vpc_endpoint.bedrock_runtime[0].dns_entry[0].dns_name : null
    auth             = "IRSA role of the project service account"
  }
}
