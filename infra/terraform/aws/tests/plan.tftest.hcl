# Author: Animesh Kumar Dubey

# Plan-only tests with mocked providers: no cloud credentials, no API calls. They evaluate every
# expression, for_each, validation and precondition the way `terraform plan` would.
#   terraform init -backend=false && terraform test

mock_provider "aws" {
  mock_data "aws_availability_zones" {
    defaults = {
      names = ["us-east-1a", "us-east-1b", "us-east-1c"]
    }
  }

  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "111122223333"
    }
  }

  mock_data "aws_partition" {
    defaults = {
      partition = "aws"
    }
  }

  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
    }
  }

  mock_resource "aws_kms_key" {
    defaults = {
      arn = "arn:aws:kms:us-east-1:111122223333:key/00000000-0000-0000-0000-000000000000"
    }
  }

  mock_resource "aws_msk_cluster" {
    defaults = {
      arn = "arn:aws:kafka:us-east-1:111122223333:cluster/aiport-dev-kafka/11111111-2222-3333-4444-555555555555-1"
    }
  }

  mock_resource "aws_eks_cluster" {
    defaults = {
      identity = [{ oidc = [{ issuer = "https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE" }] }]
    }
  }
}

mock_provider "random" {}

run "dev_defaults" {
  command = plan

  assert {
    condition     = length(aws_ecr_repository.project) == 30
    error_message = "Expected an API and a UI ECR repository per default project."
  }

  assert {
    condition     = length(aws_iam_role.workload) == 16
    error_message = "Expected an IRSA role per project plus the bootstrap Job."
  }

  assert {
    condition     = aws_db_instance.postgres.publicly_accessible == false && aws_db_instance.postgres.multi_az == false
    error_message = "RDS must be private and single-AZ in dev."
  }

  assert {
    condition     = length(aws_nat_gateway.main) == 1
    error_message = "Dev uses a single NAT gateway."
  }

  assert {
    condition     = length(aws_msk_single_scram_secret_association.project) == 15
    error_message = "SCRAM mode associates one secret per project."
  }

  assert {
    condition     = local.projects["doc-qa-citations"].namespace == "docqa" && local.projects["streaming-rag-service"].namespace == "streaming-rag-service"
    error_message = "Namespaces must follow project_namespaces, falling back to the slug."
  }
}

run "prod_iam_bedrock" {
  command = plan

  variables {
    environment          = "prod"
    high_availability    = true
    kafka_auth_mode      = "iam"
    enable_bedrock       = true
    bedrock_model_ids    = ["us.anthropic.claude-sonnet-4-5-20250929-v1:0", "amazon.titan-embed-text-v2:0"]
    projects             = ["doc-qa-citations", "incident-response-agents"]
    kafka_topic_prefixes = { "doc-qa-citations" = "docqa." }
  }

  assert {
    condition     = aws_db_instance.postgres.multi_az && aws_elasticache_replication_group.redis.num_cache_clusters == 2
    error_message = "High availability turns on Multi-AZ RDS and a Redis replica."
  }

  assert {
    condition     = length(aws_nat_gateway.main) == 3
    error_message = "High availability uses a NAT gateway per AZ."
  }

  assert {
    condition     = length(aws_msk_single_scram_secret_association.project) == 0
    error_message = "IAM mode creates no SCRAM secrets."
  }

  assert {
    condition     = length(aws_vpc_endpoint.bedrock_runtime) == 1
    error_message = "Bedrock gets a private interface endpoint."
  }

  assert {
    condition     = contains(local.bedrock_resources, "arn:aws:bedrock:*::foundation-model/anthropic.claude-sonnet-4-5-20250929-v1:0")
    error_message = "Inference profile IDs must also grant the underlying foundation model."
  }
}

run "rejects_bad_slug" {
  command = plan

  variables {
    projects = ["Bad_Slug"]
  }

  expect_failures = [var.projects]
}
