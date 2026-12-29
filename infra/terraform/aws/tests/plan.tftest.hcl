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

  assert {
    condition     = aws_eks_addon.networking["vpc-cni"].configuration_values == jsonencode({ enableNetworkPolicy = "true" })
    error_message = "The VPC CNI must enforce NetworkPolicies."
  }

  assert {
    condition     = aws_msk_configuration.main.name == "aiport-dev-kafka-3-9-x"
    error_message = "The MSK configuration name must carry the Kafka version, so a new version can be created before the old one goes."
  }

  assert {
    condition     = aws_iam_role.load_balancer_controller.name == "aiport-dev-load-balancer-controller"
    error_message = "The AWS Load Balancer Controller needs an IRSA role."
  }

  assert {
    condition     = length(jsondecode(aws_iam_policy.load_balancer_controller.policy).Statement) > 0
    error_message = "The load balancer controller policy must be valid JSON with statements."
  }

  assert {
    condition     = length(aws_secretsmanager_secret.keycloak) == 0 && length(aws_iam_role_policy.keycloak) == 0 && length(local.bootstrap_sign_in) == 0 && output.sign_in == null
    error_message = "The shared sign-in must create nothing until enable_sign_in is set."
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

run "sign_in" {
  command = plan

  variables {
    enable_sign_in = true
  }

  assert {
    condition     = aws_ecr_repository.project["sign-in-gateway"].name == "aiport/sign-in-gateway" && aws_ecr_repository.project["sign-in-keycloak"].name == "aiport/sign-in-keycloak"
    error_message = "The gateway and Keycloak need an image repository each."
  }

  assert {
    condition     = contains(flatten([for s in data.aws_iam_policy_document.irsa_trust["keycloak"].statement : [for c in s.condition : c.values]]), "system:serviceaccount:identity:identity-secrets")
    error_message = "The role must trust the service account of Keycloak's overlay."
  }

  assert {
    condition     = aws_secretsmanager_secret.keycloak["keycloak"].name == "aiport-dev/keycloak/runtime" && length(aws_iam_role_policy.keycloak) == 1 && length(data.aws_iam_policy_document.keycloak["keycloak"].statement[0].resources) == 1
    error_message = "Keycloak's role must read Keycloak's secret and no other."
  }

  assert {
    condition = jsonencode(sort(nonsensitive(keys(local.keycloak_secret["keycloak"])))) == jsonencode([
      "KC_BOOTSTRAP_ADMIN_PASSWORD", "KC_BOOTSTRAP_ADMIN_USERNAME", "KC_DB_PASSWORD", "KC_DB_URL", "KC_DB_USERNAME",
    ])
    error_message = "Keycloak's secret must hold the five keys its overlay reads."
  }

  assert {
    condition     = length(local.projects) == 15 && !contains(keys(local.projects), "keycloak") && length(local.bootstrap_sign_in) == 1
    error_message = "Keycloak must reach the bootstrap Job without taking a project slot."
  }
}

run "sign_in_after_the_first_admin" {
  command = plan

  variables {
    enable_sign_in           = true
    keycloak_bootstrap_admin = false
  }

  assert {
    condition     = jsonencode(sort(nonsensitive(keys(local.keycloak_secret["keycloak"])))) == jsonencode(["KC_DB_PASSWORD", "KC_DB_URL", "KC_DB_USERNAME"])
    error_message = "keycloak_bootstrap_admin = false must take the first admin out of the secret."
  }
}
