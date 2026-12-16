# Google Cloud root module

Builds the portfolio platform in one Google Cloud project and region. See `../../README.md` for the
cross-cloud overview, the deploy sequence, security notes and costs.

## What it creates

| File | Resources |
|---|---|
| `main.tf` | required APIs (left enabled on destroy), naming and per-project locals |
| `network.tf` | custom-mode VPC, one subnet with pod and service secondary ranges, Private Google Access and flow logs; Cloud Router and Cloud NAT; a reserved range and the servicenetworking peering (private services access) for Cloud SQL and Memorystore |
| `kubernetes.tf` | GKE Autopilot, regional, private nodes, release channel, optional authorized networks and private endpoint, optional Cloud KMS encryption of Secrets, maintenance window; a least-privilege node service account |
| `postgres.tf` | Cloud SQL for PostgreSQL 16 with a private IP only, `ENCRYPTED_ONLY` TLS, backups (point-in-time recovery and regional HA with `high_availability`), query insights; an admin user and, per project, a database and a user |
| `redis.tf` | Memorystore for Redis 7.2 on private services access, AUTH and TLS (server authentication), Standard HA with `high_availability` |
| `kafka.tf` | Managed Service for Apache Kafka with Private Service Connect endpoints in the cluster subnet, optional topics from `kafka_topics` |
| `registry.tf` | one Artifact Registry Docker repository per project, immutable tags, cleanup policies |
| `identity.tf` | Google service account per project and for the bootstrap Job, `roles/iam.workloadIdentityUser` for its Kubernetes service account, accessor on its own secret only, `roles/managedkafka.client` limited to the cluster by an IAM condition |
| `secrets.tf` | Secret Manager runtime secret per project (with `REDIS_CA_CERT`) and the bootstrap secret |
| `llm.tf` | `roles/aiplatform.user` per project service account (with `enable_vertex_ai`, which also enables the API) |

## Design notes

* **Autopilot rather than Standard.** The services are small stateless Deployments whose state lives in
  managed services, so node management adds work without adding value. Autopilot bills per pod request,
  runs regionally, enforces a hardened baseline (Workload Identity always on, Shielded nodes, no privileged
  pods) and upgrades nodes itself. Standard is the better choice for GPU node pools, privileged DaemonSets or
  dense packing of large steady workloads.
* **Cloud SQL users.** Users created through the Cloud SQL API join `cloudsqlsuperuser`. The db-bootstrap Job
  still grants each user its database and revokes `CONNECT` from `PUBLIC`, so projects cannot open each
  other's databases, and it runs `CREATE EXTENSION IF NOT EXISTS vector`. For tighter roles, remove
  `google_sql_user.project`: the Job then creates each role itself, without `cloudsqlsuperuser` membership.
  IAM database authentication is another option.
* **Kafka auth.** Managed Kafka authenticates Google identities over SASL_SSL. The runtime secret sets
  OAUTHBEARER with the project's service account email; the client obtains the token from the pod's Workload
  Identity (Google's login callback handler, or Google's local auth server as a sidecar). Service account keys
  are deliberately not created.
* **Memorystore TLS** uses a per-instance CA; `REDIS_CA_CERT` in the runtime secret lets clients verify it.
* **AlloyDB** is the higher-end option (PostgreSQL 16 compatible, pgvector with ScaNN indexes); it replaces
  the Cloud SQL instance with `google_alloydb_cluster` and `google_alloydb_instance` on the same private
  services access range.
* **Customer managed keys.** Set `kms_key_name` and grant the GKE, Cloud SQL, Memorystore, Managed Kafka,
  Artifact Registry and Secret Manager service agents `roles/cloudkms.cryptoKeyEncrypterDecrypter` on the
  key first.

## Usage

```bash
gcloud auth application-default login
cp terraform.tfvars.example terraform.tfvars   # set project_id
cp backend.tf.example backend.tf               # optional but recommended
terraform init
terraform plan -out=tfplan && terraform apply tfplan
$(terraform output -raw kubeconfig_command)
terraform output -json workloads
```

Checks without a Google Cloud project:

```bash
terraform init -backend=false && terraform validate && terraform test
```

## Main inputs

| Variable | Default | Purpose |
|---|---|---|
| `project_id` | required | target project |
| `region` | `us-central1` | region |
| `projects` | all fifteen slugs | what to provision; list position is the Redis index |
| `high_availability` | `false` | regional Cloud SQL with PITR, Memorystore Standard HA |
| `deletion_protection` | `true` | GKE, Cloud SQL, Memorystore and secrets refuse deletion |
| `master_authorized_cidrs`, `private_endpoint` | `[]`, `false` | control plane access |
| `postgres_tier`, `postgres_edition` | `db-custom-1-3840`, `ENTERPRISE` | database size |
| `kafka_vcpu_count`, `kafka_memory_gib` | `3`, `3` | Kafka capacity |
| `enable_vertex_ai`, `vertex_ai_models` | `false`, `[]` | LLM endpoint |
| `kms_key_name` | `null` | customer managed encryption |

Every variable is described in `variables.tf`.

## Outputs

`project_id`, `region`, `cluster_name`, `kubeconfig_command`, `artifact_registry_host`,
`artifact_registry_repositories`, `postgres_private_ip`, `postgres_connection_name`, `redis_host`,
`kafka_bootstrap_servers`, `workloads` (per project: namespace, service account, Google service account,
secret ID, image, Redis index), `db_bootstrap` and `llm`.
