# Azure root module

Builds the portfolio platform in one subscription and resource group. See `../../README.md` for the
cross-cloud overview, the deploy sequence, security notes and costs.

## What it creates

| File | Resources |
|---|---|
| `main.tf` | resource group, random suffix for globally unique names, naming and per-project locals |
| `network.tf` | VNet with an AKS subnet (Key Vault service endpoint), a subnet delegated to PostgreSQL Flexible Server, a private endpoint subnet; network security groups that admit only the AKS subnet to the data subnets; private DNS zones for PostgreSQL, Redis, Event Hubs and Azure OpenAI linked to the VNet |
| `kubernetes.tf` | AKS with Azure CNI Overlay and Cilium, OIDC issuer and Workload ID, Entra ID authentication with Azure RBAC and local accounts disabled, autoscaled Azure Linux node pool, automatic patch and node image upgrades; user-assigned control plane and kubelet identities with their role assignments made before the cluster; RBAC Cluster Admin for the deployer and `cluster_admin_object_ids` |
| `postgres.tf` | Flexible Server 16, VNet-integrated with no public access, `azure.extensions` allow-listing `VECTOR`, `require_secure_transport` on, zone-redundant HA with `high_availability`, one database per project |
| `redis.tf` | Azure Cache for Redis, TLS only (port 6380), public access off, private endpoint |
| `kafka.tf` | one Event Hubs namespace per project (Kafka endpoint on 9093), public access off, private endpoint, a SAS rule per namespace, optional topics from `kafka_topics` |
| `registry.tf` | one Azure Container Registry, admin user off, AcrPull for the kubelet identity |
| `identity.tf` | user-assigned identity and federated credential per project and for the bootstrap Job, Key Vault Secrets User on its own secret only, Event Hubs Data Sender and Receiver on its own namespace |
| `secrets.tf` | Key Vault (RBAC, purge protection with `deletion_protection`, firewall), runtime secret per project, bootstrap secret |
| `llm.tf` | Azure OpenAI account (Entra ID only, public access off, private endpoint), model deployments, Cognitive Services OpenAI User per project (with `enable_azure_openai`) |

## Design notes

* **One Event Hubs namespace per project.** A Standard namespace holds at most 10 event hubs (topics) and 12
  authorization rules, which fifteen projects with several topics each would exceed in one namespace. A
  namespace per project also isolates throughput and credentials. Premium raises the limits if you prefer a
  shared namespace. The projects create their topics through the Kafka admin API with the SAS rule's Manage
  right (`eventhubs_allow_topic_admin`); set it to `false` and list topics in `kafka_topics` to manage them
  here instead.
* **Kafka auth.** SASL_SSL with mechanism PLAIN, username `$ConnectionString` and the namespace connection
  string as password, which every Kafka client supports. The Entra ID data roles are also granted, so a
  client can move to OAUTHBEARER with its workload identity and the SAS rule can then be removed.
* **Azure Cache for Redis** is used because it keeps the 16 database indexes the projects rely on. Microsoft
  has announced its retirement in favour of Azure Managed Redis (`azurerm_managed_redis`), which exposes one
  database per instance; moving means separating projects by key prefix (they already use one) instead of
  index. Azure Cache for Redis runs Redis 6, which covers every command the projects use.
* **Key Vault firewall.** Terraform writes secrets through the vault's data plane, so the vault must be
  reachable from wherever Terraform runs. With `management_cidrs` set, only those addresses and the AKS
  subnet get through.
* **kubectl** needs `kubelogin` because local accounts are disabled (`kubeconfig_command` output).
* **Customer managed keys** are not wired in; see the Security section of `../../README.md`.

## Usage

```bash
export ARM_SUBSCRIPTION_ID=00000000-0000-0000-0000-000000000000
az login
cp terraform.tfvars.example terraform.tfvars
cp backend.tf.example backend.tf          # optional but recommended
terraform init
terraform plan -out=tfplan && terraform apply tfplan
eval "$(terraform output -raw kubeconfig_command)"
terraform output -json workloads
```

Checks without an Azure subscription:

```bash
terraform init -backend=false && terraform validate && terraform test
```

## Main inputs

| Variable | Default | Purpose |
|---|---|---|
| `location` | `eastus2` | region |
| `projects` | all fifteen slugs | what to provision; list position is the Redis index |
| `high_availability` | `false` | zone-redundant PostgreSQL (needs a `GP_` or `MO_` SKU), Standard Redis, AKS Standard tier across three zones |
| `deletion_protection` | `true` | Key Vault purge protection, resource group deletion only when empty, no purge on destroy |
| `management_cidrs` | `[]` | AKS API authorized ranges and Key Vault firewall |
| `postgres_sku_name` | `B_Standard_B2s` | server size |
| `eventhubs_sku` | `Standard` | `Standard` or `Premium` |
| `enable_azure_openai`, `azure_openai_deployments` | `false`, `{}` | LLM endpoint |

Every variable is described in `variables.tf`.

## Outputs

`resource_group_name`, `tenant_id`, `cluster_name`, `kubeconfig_command`, `oidc_issuer_url`,
`acr_login_server`, `acr_repositories`, `key_vault_uri`, `postgres_fqdn`, `redis_hostname`, `workloads`
(per project: namespace, service account, identity client ID, secret name, Event Hubs bootstrap, image,
Redis index), `db_bootstrap` and `llm`.
