# Author: Animesh Kumar Dubey

# ---------------------------------------------------------------------------------------------------------
# General
# ---------------------------------------------------------------------------------------------------------

variable "subscription_id" {
  description = "Azure subscription ID. Null uses the ARM_SUBSCRIPTION_ID environment variable."
  type        = string
  default     = null
}

variable "location" {
  description = "Azure region for every resource except, optionally, Azure OpenAI (see azure_openai_location)."
  type        = string
  default     = "eastus2"

  validation {
    condition     = can(regex("^[a-z]+[a-z0-9]*$", var.location))
    error_message = "location must be an Azure region name such as eastus2 or westeurope."
  }
}

variable "name_prefix" {
  description = "Short prefix for resource names. Combined with environment as <name_prefix>-<environment>. At most 10 characters, 11 with the environment dev, because the Key Vault name kv-<prefix>-<env>-<suffix> may have 24."
  type        = string
  default     = "aiport"

  validation {
    condition     = can(regex("^[a-z][a-z0-9]+$", var.name_prefix))
    error_message = "name_prefix must be 2 or more lowercase letters or digits and start with a letter."
  }

  validation {
    condition     = length(var.name_prefix) + length(substr(var.environment, 0, 4)) <= 14
    error_message = "name_prefix may have at most 10 characters, 11 with the environment dev: the Key Vault name has 24."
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
  description = "Project slugs to provision. Each gets a PostgreSQL database, a Redis database index, an Event Hubs namespace (its Kafka endpoint), a user-assigned managed identity federated with its Kubernetes service account and a Key Vault secret. Append new slugs at the end: the list position is the project's Redis database index."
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
    error_message = "projects must hold 1 to 16 unique slugs (Azure Cache for Redis offers 16 database indexes)."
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
  description = "Create what the shared sign-in (shared/sign-in-gateway) needs: a database and login role for Keycloak, a Key Vault secret with the KC_* settings, a managed identity for identity/identity-secrets that may read only that secret, and the Key Vault add-on of AKS, which its Gateways need for their certificates. The cloud overlays of order-saga-ai need it. Keycloak uses no Redis, so it takes none of the 16 project slots."
  type        = bool
  default     = false
}

variable "keycloak_bootstrap_admin" {
  description = "Keep KC_BOOTSTRAP_ADMIN_USERNAME and KC_BOOTSTRAP_ADMIN_PASSWORD in Keycloak's secret. Its first start makes a temporary admin from them; set false once a real admin exists."
  type        = bool
  default     = true
}

variable "high_availability" {
  description = "Production posture: zone-redundant PostgreSQL HA, Standard tier Redis with a replica, AKS Standard tier with nodes in three zones. Off by default for a small dev footprint."
  type        = bool
  default     = false
}

variable "deletion_protection" {
  description = "Protect stateful resources: Key Vault purge protection, resource group deletion only when empty, no purge of soft-deleted vaults and Azure OpenAI accounts on destroy."
  type        = bool
  default     = true
}

variable "management_cidrs" {
  description = "Public CIDRs of the operators and CI runners that run Terraform and kubectl. Used for the AKS API authorized ranges and the Key Vault firewall. Empty leaves both reachable from any address (still authenticated); set it for anything beyond a sandbox."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for c in var.management_cidrs : can(cidrhost(c, 0))])
    error_message = "Every entry must be a valid CIDR."
  }
}

# ---------------------------------------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------------------------------------

variable "vnet_cidr" {
  description = "VNet address space: AKS nodes, the delegated PostgreSQL subnet and the private endpoint subnet."
  type        = string
  default     = "10.42.0.0/16"

  validation {
    condition     = can(cidrhost(var.vnet_cidr, 0)) && tonumber(split("/", var.vnet_cidr)[1]) <= 18
    error_message = "vnet_cidr must be a valid IPv4 CIDR of /18 or larger."
  }
}

variable "aks_service_cidr" {
  description = "Kubernetes service CIDR; must not overlap the VNet."
  type        = string
  default     = "10.43.0.0/16"
}

variable "aks_pod_cidr" {
  description = "Pod CIDR for Azure CNI Overlay; pods do not consume VNet addresses."
  type        = string
  default     = "192.168.0.0/16"
}

# ---------------------------------------------------------------------------------------------------------
# AKS
# ---------------------------------------------------------------------------------------------------------

variable "kubernetes_version" {
  description = "AKS Kubernetes version (minor, for example 1.33). Null uses the AKS default; patch upgrades are automatic."
  type        = string
  default     = null
}

variable "private_cluster" {
  description = "Make the AKS API server private (reachable from the VNet or peered networks only)."
  type        = bool
  default     = false
}

variable "cluster_admin_object_ids" {
  description = "Entra ID object IDs (users, groups or service principals) granted Azure Kubernetes Service RBAC Cluster Admin. The identity running Terraform is always added."
  type        = list(string)
  default     = []
}

variable "node_vm_size" {
  description = "VM size of the AKS node pool."
  type        = string
  default     = "Standard_D2s_v5"
}

variable "node_min_count" {
  description = "Minimum nodes (the cluster autoscaler scales between min and max; raised to 3 when high_availability is true)."
  type        = number
  default     = 2
}

variable "node_max_count" {
  description = "Maximum nodes. All fifteen projects request about 10.8 vCPU, which needs 7 or more D2s_v5 nodes."
  type        = number
  default     = 10

  validation {
    condition     = var.node_max_count >= 3
    error_message = "node_max_count must be at least 3 so the high availability floor fits."
  }
}

variable "enable_app_routing" {
  description = "Enable the AKS application routing add-on (managed NGINX), whose Ingress class webapprouting.kubernetes.azure.com the projects' azure overlays use. Microsoft's security patches for its NGINX ended in November 2026, so it is off by default; without it those Ingresses get no address, and an add-on that somebody switched on by hand is switched off."
  type        = bool
  default     = false
}

# ---------------------------------------------------------------------------------------------------------
# PostgreSQL Flexible Server
# ---------------------------------------------------------------------------------------------------------

variable "postgres_sku_name" {
  description = "Flexible Server SKU. Burstable (B_) suits dev; zone-redundant HA needs General Purpose (GP_) or Memory Optimized (MO_)."
  type        = string
  default     = "B_Standard_B2s"

  validation {
    condition     = can(regex("^(B|GP|MO)_Standard_", var.postgres_sku_name))
    error_message = "postgres_sku_name must be a Flexible Server SKU such as B_Standard_B2s or GP_Standard_D2ds_v5."
  }
}

variable "postgres_storage_mb" {
  description = "Storage size in MB (auto-grow is on)."
  type        = number
  default     = 32768
}

variable "postgres_backup_retention_days" {
  description = "Backup retention in days (7 to 35)."
  type        = number
  default     = 7

  validation {
    condition     = var.postgres_backup_retention_days >= 7 && var.postgres_backup_retention_days <= 35
    error_message = "postgres_backup_retention_days must be between 7 and 35."
  }
}

variable "postgres_extensions" {
  description = "Extensions allow-listed through the azure.extensions server parameter. VECTOR (pgvector) is required by the projects."
  type        = list(string)
  default     = ["VECTOR", "PG_STAT_STATEMENTS"]

  validation {
    condition     = contains([for e in var.postgres_extensions : upper(e)], "VECTOR")
    error_message = "postgres_extensions must include VECTOR."
  }
}

# ---------------------------------------------------------------------------------------------------------
# Azure Cache for Redis
# ---------------------------------------------------------------------------------------------------------

variable "redis_sku_name" {
  description = "Azure Cache for Redis tier: Basic (single node, dev), Standard (replicated) or Premium. Basic is promoted to Standard when high_availability is true."
  type        = string
  default     = "Basic"

  validation {
    condition     = contains(["Basic", "Standard", "Premium"], var.redis_sku_name)
    error_message = "redis_sku_name must be Basic, Standard or Premium."
  }
}

variable "redis_capacity" {
  description = "Cache size within the family (C0 to C6 for Basic and Standard, P1 to P5 for Premium)."
  type        = number
  default     = 1
}

# ---------------------------------------------------------------------------------------------------------
# Event Hubs (Kafka endpoint)
# ---------------------------------------------------------------------------------------------------------

variable "eventhubs_sku" {
  description = "Event Hubs tier for the per-project namespaces. Standard (Kafka endpoint, up to 10 event hubs per namespace) or Premium (isolated capacity, Entra ID only setups, more topics)."
  type        = string
  default     = "Standard"

  validation {
    condition     = contains(["Standard", "Premium"], var.eventhubs_sku)
    error_message = "The Kafka endpoint needs Standard or Premium."
  }
}

variable "eventhubs_sku_overrides" {
  description = "Event Hubs tier for single projects: slug to Standard or Premium. order-saga-ai has 11 topics, one more than a Standard namespace holds, so it needs Premium here. Each Premium namespace is billed for at least one processing unit, many times the price of a Standard one. Set it before the first apply: a later change to or from Premium deletes the namespace with its topics and unread events, and the project gets a new connection string."
  type        = map(string)
  default     = {}

  validation {
    condition     = alltrue([for sku in values(var.eventhubs_sku_overrides) : contains(["Standard", "Premium"], sku)])
    error_message = "The Kafka endpoint needs Standard or Premium."
  }
}

variable "eventhubs_capacity" {
  description = "Throughput units (Standard) or processing units (Premium) per namespace."
  type        = number
  default     = 1
}

variable "eventhubs_allow_topic_admin" {
  description = "Give each project's SAS rule the Manage right so it can create its topics through the Kafka admin API, as the projects that are not in kafka_topics do. Set false once kafka_topics lists the topics of every project."
  type        = bool
  default     = true
}

variable "kafka_topics" {
  description = "Topics (event hubs) created by Terraform: project slug to a list of { name, partitions, retention_days }. The default covers the eight projects whose azure overlay does not create topics itself. Standard keeps events for 7 days at most."
  type = map(list(object({
    name           = string
    partitions     = optional(number, 3)
    retention_days = optional(number, 7)
  })))
  default = {
    "multi-tenant-llm-gateway" = [
      { name = "gateway.usage" },
      { name = "gateway.usage.DLT" },
    ]
    "realtime-fraud-decisioning" = [
      { name = "fraud.decisions" },
      { name = "fraud.decisions.DLT" },
      { name = "fraud.review-resolutions" },
      { name = "fraud.review-resolutions.DLT" },
    ]
    "model-serving-canary-shadow" = [
      { name = "model-serving.predictions", partitions = 6, retention_days = 3 },
      { name = "model-serving.predictions.dlq", partitions = 1 },
      { name = "model-serving.releases", partitions = 1 },
    ]
    "llm-eval-harness" = [
      { name = "evalh.trials", partitions = 6 },
      { name = "evalh.results" },
      { name = "evalh.runs" },
      { name = "evalh.trials.dlq", partitions = 1 },
    ]
    "doc-qa-citations" = [
      { name = "docqa.document.uploaded" },
      { name = "docqa.document.ingested" },
      { name = "docqa.question.answered" },
      { name = "docqa.document.uploaded.dlt", partitions = 1 },
    ]
    "graphrag-knowledge-assistant" = [
      { name = "kg.document.ingested" },
      { name = "kg.document.ingested.dlt", partitions = 1 },
      { name = "kg.graph.updated", partitions = 1 },
      { name = "kg.graph.updated.dlt", partitions = 1 },
    ]
    "incident-response-agents" = [
      { name = "ops.alert.fired" },
      { name = "ops.alert.fired.dlt", partitions = 1 },
      { name = "ops.incident.updated" },
      { name = "ops.action.requested" },
      { name = "ops.action.executed" },
    ]
    "text-to-sql-analytics" = [
      { name = "sql.query.executed" },
      { name = "sql.query.executed.dlt", partitions = 1 },
      { name = "sql.feedback.submitted" },
      { name = "sql.feedback.submitted.dlt", partitions = 1 },
    ]
  }
}

# ---------------------------------------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------------------------------------

variable "acr_sku" {
  description = "Azure Container Registry tier. Premium adds private endpoints, geo-replication and retention policies."
  type        = string
  default     = "Standard"

  validation {
    condition     = contains(["Basic", "Standard", "Premium"], var.acr_sku)
    error_message = "acr_sku must be Basic, Standard or Premium."
  }
}

# ---------------------------------------------------------------------------------------------------------
# LLM endpoint (Azure OpenAI)
# ---------------------------------------------------------------------------------------------------------

variable "enable_azure_openai" {
  description = "Create an Azure OpenAI account (Entra ID auth only, private endpoint) with the deployments in azure_openai_deployments, and grant each project identity Cognitive Services OpenAI User."
  type        = bool
  default     = false
}

variable "azure_openai_location" {
  description = "Region of the Azure OpenAI account. Null uses location. Model and quota availability differs by region."
  type        = string
  default     = null
}

variable "azure_openai_deployments" {
  description = "Model deployments: deployment name to { model, version, sku, capacity }. capacity is in thousands of tokens per minute."
  type = map(object({
    model    = string
    version  = string
    sku      = optional(string, "GlobalStandard")
    capacity = optional(number, 10)
  }))
  default = {}
}
