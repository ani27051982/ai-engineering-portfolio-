# Azure root module

Builds the portfolio platform in one subscription and resource group. See `../../README.md` for the
cross-cloud overview, the deploy sequence, security notes and costs.

## What it creates

| File | Resources |
|---|---|
| `main.tf` | resource group, random suffix for globally unique names, naming and per-project locals |
| `network.tf` | VNet with an AKS subnet (Key Vault service endpoint), a subnet delegated to PostgreSQL Flexible Server, a private endpoint subnet; network security groups that admit only the AKS subnet to the data subnets; private DNS zones for PostgreSQL, Redis, Event Hubs and Azure OpenAI linked to the VNet |
| `kubernetes.tf` | AKS with Azure CNI Overlay and Cilium, OIDC issuer and Workload ID, Entra ID authentication with Azure RBAC and local accounts disabled, autoscaled Azure Linux node pool, the application routing add-on with `enable_app_routing`, automatic patch and node image upgrades; user-assigned control plane and kubelet identities with their role assignments made before the cluster; RBAC Cluster Admin for the deployer and `cluster_admin_object_ids` |
| `postgres.tf` | Flexible Server 16, VNet-integrated with no public access, `azure.extensions` allow-listing `VECTOR`, `require_secure_transport` on, zone-redundant HA with `high_availability`, one database per project |
| `redis.tf` | Azure Cache for Redis, TLS only (port 6380), public access off, private endpoint |
| `kafka.tf` | one Event Hubs namespace per project (Kafka endpoint on 9093), public access off, private endpoint, a SAS rule per namespace, the topics in `kafka_topics` |
| `registry.tf` | one Azure Container Registry, admin user off, AcrPull for the kubelet identity |
| `identity.tf` | user-assigned identity and federated credential per project and for the bootstrap Job, Key Vault Secrets User on its own secret only, Event Hubs Data Sender and Receiver on its own namespace |
| `secrets.tf` | Key Vault (RBAC, purge protection with `deletion_protection`, firewall), runtime secret per project, bootstrap secret |
| `sign-in.tf` | with `enable_sign_in`: the database `keycloak`, its login for the bootstrap Job, its Key Vault secret and an identity that reads only that secret; `kubernetes.tf` adds the Key Vault add-on for the Gateways' certificates |
| `llm.tf` | Azure OpenAI account (Entra ID only, public access off, private endpoint), model deployments, Cognitive Services OpenAI User per project (with `enable_azure_openai`) |

## Design notes

* **One Event Hubs namespace per project.** A Standard namespace holds at most 10 event hubs (topics) and 12
  authorization rules, which fifteen projects with several topics each would exceed in one namespace. A
  namespace per project also isolates throughput and credentials. Premium raises the limits if you prefer a
  shared namespace. `eventhubs_sku_overrides` moves a single project to Premium: order-saga-ai needs it for its
  11 topics. Set it before the first apply: later it deletes the namespace with its topics and unread events and gives
  the project a new connection string. Changing `eventhubs_sku` instead moves all fifteen, each billed for at least one processing unit.
* **Topics.** The `azure` overlays of eight projects do not create topics (gateway, fraud decisioning, model
  serving, eval harness, document Q&A, GraphRAG, incident response, text to SQL), so the default of
  `kafka_topics` lists theirs and Terraform creates them. The other seven create their own through the Kafka
  admin API with the SAS rule's Manage right (`eventhubs_allow_topic_admin`). To manage every topic here, add
  those of the seven to `kafka_topics` and set it to `false`. A `kafka_topics` of your own replaces the default
  as a whole. Standard keeps events for at most 7 days.
* **Kafka auth.** SASL_SSL with mechanism PLAIN, username `$ConnectionString` and the namespace connection
  string as password, which every Kafka client supports. The Entra ID data roles are also granted, so a
  client can move to OAUTHBEARER with its workload identity and the SAS rule can then be removed.
* **Azure Cache for Redis** is used because it keeps the 16 database indexes the projects rely on. It retires on
  September 30, 2028, and since April 1, 2026 Microsoft refuses new caches in tenants that never had one: for
  them the apply stops at `azurerm_redis_cache.main`. The successor, Azure Managed Redis
  (`azurerm_managed_redis`), exposes one database per instance; moving means separating projects by key prefix
  (they already use one) instead of index, and a `REDIS_URL` without an index. Azure Cache for Redis runs
  Redis 6, which covers every command the projects use.
* **Ingress.** The `azure` overlays except order-saga-ai's use the class of the application routing add-on
  (`webapprouting.kubernetes.azure.com`). `enable_app_routing` switches it on: off by default, on in the tfvars
  example. Microsoft's security patches for its NGINX ended in November 2026; the supported successor is the
  add-on's Gateway API variant, which order-saga-ai uses and for which the others have no Gateway and HTTPRoute objects
  yet.
* **Key Vault firewall.** Terraform writes secrets through the vault's data plane, so the vault must be
  reachable from wherever Terraform runs. With `management_cidrs` set, only those addresses and the AKS
  subnet get through.
* **kubectl** needs `kubelogin` because local accounts are disabled (`kubeconfig_command` output).
* **Customer managed keys** are not wired in; see the Security section of `../../README.md`.
* **Shared sign-in.** `enable_sign_in` makes what Keycloak needs, and the output `sign_in` has the values for
  `shared/sign-in-gateway/k8s/keycloak/overlays/azure`. Its Gateway and that of order-saga-ai need the Gateway API variant
  of the application routing add-on, which `az aks update` switches on: step 3 and "The shared sign-in" in
  `../../README.md`.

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
| `enable_sign_in` | `false` | what the shared Keycloak and gateway need; switch it on for order-saga-ai |
| `keycloak_bootstrap_admin` | `true` | keep the first admin in Keycloak's secret; `false` once a real one exists |
| `high_availability` | `false` | zone-redundant PostgreSQL (needs a `GP_` or `MO_` SKU), Standard Redis, AKS Standard tier across three zones |
| `deletion_protection` | `true` | Key Vault purge protection, resource group deletion only when empty, no purge on destroy |
| `management_cidrs` | `[]` | AKS API authorized ranges and Key Vault firewall |
| `postgres_sku_name` | `B_Standard_B2s` | server size |
| `name_prefix` | `aiport` | at most 10 characters, 11 with `dev` (Key Vault names have 24) |
| `node_min_count`, `node_max_count` | `2`, `10` | autoscaler range; all fifteen projects need 7 or more nodes |
| `enable_app_routing` | `false` | the ingress add-on the overlays use |
| `eventhubs_sku`, `eventhubs_sku_overrides` | `Standard`, `{}` | `Standard` or `Premium`, for all projects or for one |
| `kafka_topics` | the topics of eight projects | event hubs created by Terraform |
| `enable_azure_openai`, `azure_openai_deployments` | `false`, `{}` | LLM endpoint |

Every variable is described in `variables.tf`.

## Outputs

`resource_group_name`, `tenant_id`, `cluster_name`, `kubeconfig_command`, `oidc_issuer_url`,
`acr_login_server`, `acr_repositories`, `key_vault_uri`, `postgres_fqdn`, `redis_hostname`, `workloads`
(per project: namespace, service account, identity client ID, secret name, Event Hubs bootstrap, images,
Redis index), `sign_in`, `db_bootstrap` and `llm`.
