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
  description = "Maximum nodes."
  type        = number
  default     = 5

  validation {
    condition     = var.node_max_count >= 3
    error_message = "node_max_count must be at least 3 so the high availability floor fits."
  }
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

variable "eventhubs_capacity" {
  description = "Throughput units (Standard) or processing units (Premium) per namespace."
  type        = number
  default     = 1
}

variable "eventhubs_allow_topic_admin" {
  description = "Give each project's SAS rule the Manage right so its topic Job can create topics through the Kafka admin API. Set false and use kafka_topics to manage topics here instead."
  type        = bool
  default     = true
}

variable "kafka_topics" {
  description = "Optional topics (event hubs) per project, created by Terraform: project slug to a list of { name, partitions, retention_days }."
  type = map(list(object({
    name           = string
    partitions     = optional(number, 3)
    retention_days = optional(number, 7)
  })))
  default = {}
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
