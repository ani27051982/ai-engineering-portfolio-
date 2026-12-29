# Author: Animesh Kumar Dubey

# ---------------------------------------------------------------------------------------------------------
# General
# ---------------------------------------------------------------------------------------------------------

variable "project_id" {
  description = "Google Cloud project ID that receives every resource."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be a valid Google Cloud project ID."
  }
}

variable "region" {
  description = "Region for the regional resources (GKE Autopilot, Cloud SQL, Memorystore, Managed Kafka, Artifact Registry)."
  type        = string
  default     = "us-central1"

  validation {
    condition     = can(regex("^[a-z]+-[a-z]+[0-9]$", var.region))
    error_message = "region must be a region name such as us-central1 or europe-west4."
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
  description = "Environment name, used in resource names and labels (dev, staging, prod)."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of dev, staging, prod."
  }
}

variable "labels" {
  description = "Extra labels added to every resource, on top of project, environment and managed-by."
  type        = map(string)
  default     = {}
}

variable "projects" {
  description = "Project slugs to provision. Each gets a Cloud SQL database and login role, a Redis database index, an Artifact Registry repository, a Google service account bound to its Kubernetes service account through GKE Workload Identity and a Secret Manager secret. Append new slugs at the end: the list position is the project's Redis database index."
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
    error_message = "projects must hold 1 to 16 unique slugs (Memorystore for Redis offers 16 database indexes)."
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
  description = "Create what the shared sign-in (shared/sign-in-gateway) needs: a database and login role for Keycloak, a Secret Manager secret with the KC_* settings, a Google service account for identity/identity-secrets that may read only that secret, and two Artifact Registry repositories (sign-in-gateway, sign-in-keycloak). The cloud overlays of order-saga-ai need it. Keycloak uses no Redis, so it takes none of the 16 project slots."
  type        = bool
  default     = false
}

variable "keycloak_bootstrap_admin" {
  description = "Keep KC_BOOTSTRAP_ADMIN_USERNAME and KC_BOOTSTRAP_ADMIN_PASSWORD in Keycloak's secret. Its first start makes a temporary admin from them; set false once a real admin exists."
  type        = bool
  default     = true
}

variable "high_availability" {
  description = "Production posture: regional (HA) Cloud SQL, Memorystore Standard tier with a replica, point-in-time recovery. Off by default for a small dev footprint. GKE Autopilot is regional in both cases."
  type        = bool
  default     = false
}

variable "deletion_protection" {
  description = "Protect stateful resources: GKE cluster, Cloud SQL instance (API and Terraform level), Memorystore and Secret Manager secrets."
  type        = bool
  default     = true
}

variable "kms_key_name" {
  description = "Optional Cloud KMS key (projects/<p>/locations/<region>/keyRings/<r>/cryptoKeys/<k>) for customer managed encryption of GKE secrets, Cloud SQL, Memorystore, Managed Kafka, Artifact Registry and Secret Manager. Grant each service agent roles/cloudkms.cryptoKeyEncrypterDecrypter on it before applying. Null uses Google-managed keys."
  type        = string
  default     = null

  validation {
    condition     = var.kms_key_name == null || can(regex("^projects/[^/]+/locations/[^/]+/keyRings/[^/]+/cryptoKeys/[^/]+$", var.kms_key_name))
    error_message = "kms_key_name must be a full Cloud KMS crypto key name."
  }
}

# ---------------------------------------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------------------------------------

variable "subnet_cidr" {
  description = "Primary range of the GKE and Managed Kafka subnet."
  type        = string
  default     = "10.44.0.0/20"
}

variable "pods_cidr" {
  description = "Secondary range for GKE pods."
  type        = string
  default     = "10.48.0.0/14"
}

variable "services_cidr" {
  description = "Secondary range for GKE services."
  type        = string
  default     = "10.52.0.0/20"
}

variable "private_service_access_prefix_length" {
  description = "Prefix length of the range reserved for private services access (Cloud SQL and Memorystore peering)."
  type        = number
  default     = 16

  validation {
    condition     = var.private_service_access_prefix_length >= 16 && var.private_service_access_prefix_length <= 24
    error_message = "private_service_access_prefix_length must be between 16 and 24."
  }
}

# ---------------------------------------------------------------------------------------------------------
# GKE Autopilot
# ---------------------------------------------------------------------------------------------------------

variable "gke_release_channel" {
  description = "GKE release channel. Autopilot clusters always follow a channel."
  type        = string
  default     = "REGULAR"

  validation {
    condition     = contains(["RAPID", "REGULAR", "STABLE"], var.gke_release_channel)
    error_message = "gke_release_channel must be RAPID, REGULAR or STABLE."
  }
}

variable "private_endpoint" {
  description = "Make the GKE control plane reachable only on its private endpoint (from the VPC or peered networks)."
  type        = bool
  default     = false
}

variable "master_authorized_cidrs" {
  description = "CIDRs allowed to reach the GKE control plane. Empty leaves the public endpoint open to any address (still authenticated); set it for anything beyond a sandbox."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for c in var.master_authorized_cidrs : can(cidrhost(c, 0))])
    error_message = "Every entry must be a valid CIDR."
  }
}

# ---------------------------------------------------------------------------------------------------------
# Cloud SQL for PostgreSQL
# ---------------------------------------------------------------------------------------------------------

variable "postgres_edition" {
  description = "Cloud SQL edition. ENTERPRISE allows small custom machine types for dev; ENTERPRISE_PLUS adds data cache and a higher SLA."
  type        = string
  default     = "ENTERPRISE"

  validation {
    condition     = contains(["ENTERPRISE", "ENTERPRISE_PLUS"], var.postgres_edition)
    error_message = "postgres_edition must be ENTERPRISE or ENTERPRISE_PLUS."
  }
}

variable "postgres_tier" {
  description = "Cloud SQL machine type, for example db-custom-1-3840 (1 vCPU, 3.75 GB) for dev or db-perf-optimized-N-2 with ENTERPRISE_PLUS."
  type        = string
  default     = "db-custom-1-3840"
}

variable "postgres_disk_size_gb" {
  description = "Initial SSD size in GB (auto-resize is on)."
  type        = number
  default     = 20
}

# ---------------------------------------------------------------------------------------------------------
# Memorystore for Redis
# ---------------------------------------------------------------------------------------------------------

variable "redis_memory_gb" {
  description = "Memorystore for Redis capacity in GB."
  type        = number
  default     = 1
}

variable "redis_version" {
  description = "Memorystore for Redis version."
  type        = string
  default     = "REDIS_7_2"
}

# ---------------------------------------------------------------------------------------------------------
# Managed Service for Apache Kafka
# ---------------------------------------------------------------------------------------------------------

variable "kafka_vcpu_count" {
  description = "vCPUs of the Managed Kafka cluster (minimum 3)."
  type        = number
  default     = 3

  validation {
    condition     = var.kafka_vcpu_count >= 3
    error_message = "Managed Service for Apache Kafka needs at least 3 vCPUs."
  }
}

variable "kafka_memory_gib" {
  description = "Memory of the Managed Kafka cluster in GiB (1 to 8 GiB per vCPU)."
  type        = number
  default     = 3
}

variable "kafka_topics" {
  description = "Optional topics per project created by Terraform: project slug to a list of { name, partitions, replication_factor, configs }. Projects can also create topics with their own topic Job."
  type = map(list(object({
    name               = string
    partitions         = optional(number, 3)
    replication_factor = optional(number, 3)
    configs            = optional(map(string), {})
  })))
  default = {}
}

# ---------------------------------------------------------------------------------------------------------
# LLM endpoint (Vertex AI)
# ---------------------------------------------------------------------------------------------------------

variable "enable_vertex_ai" {
  description = "Enable the Vertex AI API and grant each project service account roles/aiplatform.user, so pods can call Gemini or partner models (such as Claude on Vertex AI) with Workload Identity."
  type        = bool
  default     = false
}

variable "vertex_ai_location" {
  description = "Vertex AI location the projects call (a region such as us-east5, or global for models that support it)."
  type        = string
  default     = "us-central1"
}

variable "vertex_ai_models" {
  description = "Model IDs the projects are configured to call, passed through to the llm output for their ConfigMaps (for example a Gemini model and an embeddings model)."
  type        = list(string)
  default     = []
}
