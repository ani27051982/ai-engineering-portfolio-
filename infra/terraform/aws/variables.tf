# Author: Animesh Kumar Dubey

# ---------------------------------------------------------------------------------------------------------
# General
# ---------------------------------------------------------------------------------------------------------

variable "region" {
  description = "AWS region for every resource, for example us-east-1 or eu-west-1. Bedrock model availability differs by region."
  type        = string
  default     = "us-east-1"

  validation {
    condition     = can(regex("^[a-z]{2}(-gov)?-[a-z]+-[0-9]$", var.region))
    error_message = "region must be an AWS region name such as us-east-1."
  }
}

variable "name_prefix" {
  description = "Short prefix for resource names. Combined with environment as <name_prefix>-<environment>."
  type        = string
  default     = "aiport"

  validation {
    condition     = can(regex("^[a-z][a-z0-9]{1,11}$", var.name_prefix))
    error_message = "name_prefix must be 2 to 12 lowercase letters or digits and start with a letter."
  }
}

variable "environment" {
  description = "Environment name, used in resource names and tags (dev, staging, prod)."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of dev, staging, prod."
  }
}

variable "tags" {
  description = "Extra tags added to every resource, on top of project, environment and managed-by."
  type        = map(string)
  default     = {}
}

variable "projects" {
  description = "Project slugs to provision. Each gets a database and login role, a Redis database index, an ECR repository, an IAM role for its Kubernetes service account and a Secrets Manager secret. Append new slugs at the end: the list position is the project's Redis database index."
  type        = list(string)
  default = [
    "multi-tenant-llm-gateway",
    "realtime-fraud-decisioning",
    "model-serving-canary-shadow",
    "llm-eval-harness",
    "doc-qa-citations",
    "mcp-tool-server",
    "order-saga-ai",
    "streaming-rag-service",
    "vector-search-engine",
    "graphrag-knowledge-assistant",
    "incident-response-agents",
    "realtime-embedding-pipeline",
    "llm-guardrail-proxy",
    "text-to-sql-analytics",
    "customer-support-agents",
  ]

  validation {
    condition     = length(var.projects) > 0 && length(var.projects) <= 16 && length(distinct(var.projects)) == length(var.projects)
    error_message = "projects must hold 1 to 16 unique slugs (Redis offers 16 database indexes)."
  }

  validation {
    condition     = alltrue([for p in var.projects : can(regex("^[a-z][a-z0-9-]{1,38}[a-z0-9]$", p))])
    error_message = "Each project slug must be 3 to 40 characters of lowercase letters, digits and hyphens."
  }
}

variable "project_namespaces" {
  description = "Kubernetes namespace per project slug. Projects not listed use their slug. Defaults match the namespaces in each project's k8s overlays."
  type        = map(string)
  default = {
    "multi-tenant-llm-gateway"    = "llm-gateway"
    "realtime-fraud-decisioning"  = "fraud-decisioning"
    "model-serving-canary-shadow" = "model-serving"
    "llm-eval-harness"            = "llm-eval-harness"
    "doc-qa-citations"            = "docqa"
    "mcp-tool-server"             = "mcp-tool-server"
    "order-saga-ai"               = "order-saga"
  }

  validation {
    condition     = alltrue([for ns in values(var.project_namespaces) : can(regex("^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$", ns))])
    error_message = "Namespaces must be valid Kubernetes DNS labels."
  }
}

variable "bootstrap_namespace" {
  description = "Namespace of the database bootstrap Job (infra/k8s/db-bootstrap)."
  type        = string
  default     = "platform-bootstrap"
}

variable "enable_sign_in" {
  description = "Create what the shared sign-in (shared/sign-in-gateway) needs: a database and login role for Keycloak, a Secrets Manager secret with the KC_* settings and an IAM role for identity/identity-secrets that may read only that secret, and two ECR repositories (sign-in-gateway, sign-in-keycloak). The cloud overlays of order-saga-ai need it. Keycloak uses no Redis, so it takes none of the 16 project slots."
  type        = bool
  default     = false
}

variable "keycloak_bootstrap_admin" {
  description = "Keep KC_BOOTSTRAP_ADMIN_USERNAME and KC_BOOTSTRAP_ADMIN_PASSWORD in Keycloak's secret. Its first start makes a temporary admin from them; set false once a real admin exists."
  type        = bool
  default     = true
}

variable "high_availability" {
  description = "Production posture: Multi-AZ RDS, a Redis replica with automatic failover, a NAT gateway per AZ and a larger node group floor. Off by default for a small dev footprint."
  type        = bool
  default     = false
}

variable "deletion_protection" {
  description = "Protect stateful resources (EKS, RDS, Secrets Manager recovery window, ECR force delete, final snapshots). Turn off only for throwaway environments."
  type        = bool
  default     = true
}

variable "kms_key_arn" {
  description = "Existing customer managed KMS key ARN for encryption at rest. Null creates a dedicated key with rotation enabled."
  type        = string
  default     = null

  validation {
    condition     = var.kms_key_arn == null || can(regex("^arn:aws[a-z-]*:kms:", var.kms_key_arn))
    error_message = "kms_key_arn must be a KMS key ARN."
  }
}

variable "log_retention_days" {
  description = "Retention for the CloudWatch log groups created here (EKS control plane, MSK brokers)."
  type        = number
  default     = 30

  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653], var.log_retention_days)
    error_message = "log_retention_days must be a value CloudWatch Logs accepts, for example 7, 30 or 90."
  }
}

# ---------------------------------------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------------------------------------

variable "vpc_cidr" {
  description = "VPC CIDR. Split into public, private (nodes, MSK, endpoints) and database subnets across three AZs."
  type        = string
  default     = "10.40.0.0/16"

  validation {
    condition     = can(cidrhost(var.vpc_cidr, 0)) && tonumber(split("/", var.vpc_cidr)[1]) <= 18
    error_message = "vpc_cidr must be a valid IPv4 CIDR of /18 or larger."
  }
}

variable "az_count" {
  description = "Number of availability zones. Three is the default and the production recommendation; MSK brokers are spread across them."
  type        = number
  default     = 3

  validation {
    condition     = var.az_count >= 2 && var.az_count <= 3
    error_message = "az_count must be 2 or 3."
  }
}

# ---------------------------------------------------------------------------------------------------------
# EKS
# ---------------------------------------------------------------------------------------------------------

variable "kubernetes_version" {
  description = "EKS Kubernetes minor version. Keep it in standard support (1.36 until August 2, 2027): the cluster uses the STANDARD upgrade policy, so EKS upgrades an older one by itself and Terraform then plans a step back. Check supported versions with `aws eks describe-cluster-versions`."
  type        = string
  default     = "1.36"

  validation {
    condition     = can(regex("^1\\.[0-9]{2}$", var.kubernetes_version))
    error_message = "kubernetes_version must look like 1.36."
  }
}

variable "cluster_endpoint_public_access" {
  description = "Expose the EKS API endpoint publicly (restricted to cluster_endpoint_public_access_cidrs). Set false when you reach the cluster through a VPN or bastion; the private endpoint is always on."
  type        = bool
  default     = true
}

variable "cluster_endpoint_public_access_cidrs" {
  description = "CIDRs allowed to reach the public EKS API endpoint. Narrow this to your office or CI egress ranges."
  type        = list(string)
  default     = ["0.0.0.0/0"]

  validation {
    condition     = alltrue([for c in var.cluster_endpoint_public_access_cidrs : can(cidrhost(c, 0))])
    error_message = "Every entry must be a valid CIDR."
  }
}

variable "cluster_admin_principal_arns" {
  description = "IAM role or user ARNs granted cluster admin through EKS access entries, in addition to the identity that creates the cluster."
  type        = list(string)
  default     = []
}

variable "node_instance_types" {
  description = "Instance types for the managed node group."
  type        = list(string)
  default     = ["t3.large"]
}

variable "node_min_size" {
  description = "Minimum nodes in the managed node group (raised to 3 when high_availability is true)."
  type        = number
  default     = 2
}

variable "node_max_size" {
  description = "Maximum nodes in the managed node group. All fifteen projects request about 10.8 vCPU, which needs 7 or more t3.large nodes."
  type        = number
  default     = 10

  validation {
    condition     = var.node_max_size >= 3
    error_message = "node_max_size must be at least 3 so the high availability floor fits."
  }
}

variable "node_disk_size_gb" {
  description = "Root volume size of each node, in GiB (gp3, encrypted)."
  type        = number
  default     = 50
}

# ---------------------------------------------------------------------------------------------------------
# PostgreSQL (RDS)
# ---------------------------------------------------------------------------------------------------------

variable "postgres_engine_version" {
  description = "RDS for PostgreSQL engine version. A major version alone (16) lets RDS pick the current minor; pgvector ships with every supported minor."
  type        = string
  default     = "16"

  validation {
    condition     = can(regex("^16(\\.[0-9]+)?$", var.postgres_engine_version))
    error_message = "The projects are tested on PostgreSQL 16: use 16 or 16.x."
  }
}

variable "postgres_instance_class" {
  description = "RDS instance class. db.t4g.small suits dev; use db.m7g.large or larger for production."
  type        = string
  default     = "db.t4g.small"
}

variable "postgres_allocated_storage_gb" {
  description = "Initial gp3 storage in GiB."
  type        = number
  default     = 20

  validation {
    condition     = var.postgres_allocated_storage_gb >= 20
    error_message = "RDS gp3 storage starts at 20 GiB."
  }
}

variable "postgres_max_allocated_storage_gb" {
  description = "Upper bound for storage autoscaling in GiB (0 disables autoscaling)."
  type        = number
  default     = 100
}

variable "postgres_backup_retention_days" {
  description = "Automated backup retention in days."
  type        = number
  default     = 7

  validation {
    condition     = var.postgres_backup_retention_days >= 1 && var.postgres_backup_retention_days <= 35
    error_message = "postgres_backup_retention_days must be between 1 and 35."
  }
}

# ---------------------------------------------------------------------------------------------------------
# Redis (ElastiCache)
# ---------------------------------------------------------------------------------------------------------

variable "redis_engine" {
  description = "ElastiCache engine: redis (Redis OSS) or valkey (wire compatible, lower price)."
  type        = string
  default     = "redis"

  validation {
    condition     = contains(["redis", "valkey"], var.redis_engine)
    error_message = "redis_engine must be redis or valkey."
  }
}

variable "redis_engine_version" {
  description = "Engine version: 7.1 for Redis OSS, 7.2 or 8.0 for Valkey."
  type        = string
  default     = "7.1"
}

variable "redis_node_type" {
  description = "ElastiCache node type."
  type        = string
  default     = "cache.t4g.small"
}

# ---------------------------------------------------------------------------------------------------------
# Kafka (MSK)
# ---------------------------------------------------------------------------------------------------------

variable "kafka_version" {
  description = "Amazon MSK Apache Kafka version. The projects are tested on Kafka 3.9."
  type        = string
  default     = "3.9.x"
}

variable "kafka_broker_instance_type" {
  description = "MSK broker instance type. kafka.t3.small is the smallest; use kafka.m7g.large or larger for production."
  type        = string
  default     = "kafka.t3.small"
}

variable "kafka_broker_volume_size_gb" {
  description = "EBS storage per broker in GiB."
  type        = number
  default     = 50
}

variable "kafka_auth_mode" {
  description = "Client authentication for MSK: scram (SASL/SCRAM-SHA-512, a username and password per project, works with every Kafka client) or iam (SASL OAUTHBEARER signed with the pod's IAM role, needs the MSK IAM signer library in the client)."
  type        = string
  default     = "scram"

  validation {
    condition     = contains(["scram", "iam"], var.kafka_auth_mode)
    error_message = "kafka_auth_mode must be scram or iam."
  }
}

variable "kafka_topic_prefixes" {
  description = "Optional topic and consumer group name prefix per project for MSK IAM policies (for example doc-qa-citations = \"docqa.\"). Projects not listed may use any topic in the cluster. Only used when kafka_auth_mode is iam."
  type        = map(string)
  default     = {}
}

# ---------------------------------------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------------------------------------

variable "ecr_keep_images" {
  description = "Number of tagged images each ECR lifecycle policy keeps."
  type        = number
  default     = 30
}

# ---------------------------------------------------------------------------------------------------------
# LLM endpoint (Amazon Bedrock)
# ---------------------------------------------------------------------------------------------------------

variable "enable_bedrock" {
  description = "Grant each project role bedrock:InvokeModel on bedrock_model_ids and create a private VPC interface endpoint for bedrock-runtime. Model access itself is enabled per account in the Bedrock console."
  type        = bool
  default     = false
}

variable "bedrock_model_ids" {
  description = "Bedrock foundation model or inference profile IDs the projects may invoke (for example an Anthropic Claude model ID and an embeddings model ID from the Bedrock console)."
  type        = list(string)
  default     = []
}
