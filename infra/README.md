# Cloud infrastructure

Terraform for running the portfolio on AWS, Azure or Google Cloud with managed services in place of the
single-replica Postgres, Redis and Kafka StatefulSets that each project's `k8s/overlays/local` starts in a
kind cluster. Each cloud is a self-contained root module that builds the same platform: a private network,
a Kubernetes cluster, PostgreSQL 16 with pgvector, Redis, Kafka, a container registry, a secret store,
one workload identity per project and, optionally, a managed LLM endpoint. The projects themselves do not
change: they keep reading `DATABASE_URL`, `REDIS_URL` and the `KAFKA_*` settings, which Terraform writes
into one secret per project and External Secrets Operator turns into the Kubernetes Secret each project
already mounts.

```
infra/
  terraform/
    aws/      EKS, RDS for PostgreSQL, ElastiCache, MSK, ECR, Secrets Manager, IRSA, Bedrock (optional)
    azure/    AKS, PostgreSQL Flexible Server, Azure Cache for Redis, Event Hubs, ACR, Key Vault,
              Entra Workload ID, Azure OpenAI (optional)
    gcp/      GKE Autopilot, Cloud SQL, Memorystore, Managed Service for Apache Kafka, Artifact Registry,
              Secret Manager, GKE Workload Identity, Vertex AI (optional)
    .tflint.hcl
  k8s/
    db-bootstrap/       Job that creates each project's role and database and enables pgvector
    external-secrets/   worked example: SecretStore and ExternalSecret for one project, per cloud
  docs/
    aws.png, azure.png, gcp.png   drawn by docs/diagrams/cloud_diagram.py
    diagram-spec-aws.md, diagram-spec-azure.md, diagram-spec-gcp.md
```

The modules use only the `hashicorp/aws`, `hashicorp/azurerm`, `hashicorp/google` and `hashicorp/random`
providers, with no registry modules, so every resource is visible in the code. Each module splits its
resources by concern (`network.tf`, `kubernetes.tf`, `postgres.tf`, `redis.tf`, `kafka.tf`,
`registry.tf`, `identity.tf`, `secrets.tf`, `llm.tf`) and has a `README.md`, a `terraform.tfvars.example`,
a `backend.tf.example` and plan-only tests under `tests/` that run against mocked providers.

## Diagrams

![AWS deployment](docs/aws.png)

![Azure deployment](docs/azure.png)

![Google Cloud deployment](docs/gcp.png)

Redraw them with `python docs/diagrams/cloud_diagram.py aws|azure|gcp infra/docs/<cloud>.png` from the repository root.

## Managed services per cloud

| Platform piece | AWS | Azure | Google Cloud |
|---|---|---|---|
| Kubernetes | Amazon EKS with a managed node group (private subnets, IMDSv2 hop limit 1) | AKS with Azure CNI Overlay and Cilium, Entra ID auth with Azure RBAC | GKE Autopilot, regional, private nodes |
| PostgreSQL 16 with pgvector | Amazon RDS for PostgreSQL 16 (option: Aurora PostgreSQL) | Azure Database for PostgreSQL Flexible Server 16 with `VECTOR` allow-listed in `azure.extensions` | Cloud SQL for PostgreSQL 16 (option: AlloyDB) |
| Redis | ElastiCache for Redis OSS or Valkey, TLS and AUTH token | Azure Cache for Redis, TLS only, private endpoint | Memorystore for Redis 7.2, TLS and AUTH |
| Kafka | Amazon MSK, SASL/SCRAM (default) or IAM auth, TLS | Azure Event Hubs Kafka endpoint (Standard or Premium), one namespace per project | Google Cloud Managed Service for Apache Kafka, SASL over TLS with the workload's Google identity |
| Container registry | Amazon ECR, two repositories per project (API and web UI) | Azure Container Registry, two repository paths per project (API and web UI) | Artifact Registry, one Docker repository per project holding the API and web UI images |
| Secrets | AWS Secrets Manager | Azure Key Vault (RBAC mode) | Secret Manager |
| Workload identity | IAM roles for service accounts (IRSA); EKS Pod Identity is a drop-in alternative | Microsoft Entra Workload ID (user-assigned identity and federated credential) | GKE Workload Identity (Google service account and `roles/iam.workloadIdentityUser`) |
| LLM endpoint (optional) | Amazon Bedrock (`enable_bedrock`, `bedrock_model_ids`), private VPC endpoint | Azure OpenAI (`enable_azure_openai`, `azure_openai_deployments`), Entra ID only, private endpoint | Vertex AI (`enable_vertex_ai`, `vertex_ai_models`), Private Google Access |
| Encryption keys | One customer managed KMS key (created, or bring your own with `kms_key_arn`) | Microsoft-managed keys; customer managed keys are an option (see Security) | Google-managed keys, or a Cloud KMS key with `kms_key_name` |

Aurora PostgreSQL and AlloyDB are named as options rather than built: both are PostgreSQL 16 compatible and
support pgvector, so `DATABASE_URL` stays the same, but they cost more than the small dev footprint these
modules aim at. Swapping `aws_db_instance` for an `aws_rds_cluster` with an instance, or the Cloud SQL
instance for a `google_alloydb_cluster` and instance, is a change to `postgres.tf` only.

## What each project gets

`projects` lists the project slugs (all fifteen by default). For each slug every module creates:

| Per project | AWS | Azure | Google Cloud |
|---|---|---|---|
| Database | created by the db-bootstrap Job (RDS creates one database) | `azurerm_postgresql_flexible_server_database` | `google_sql_database` |
| Login role | created by the db-bootstrap Job | created by the db-bootstrap Job | `google_sql_user` |
| Redis | database index = position in `projects` | same | same |
| Kafka | SCRAM user in Secrets Manager associated with the cluster | its own Event Hubs namespace and SAS rule | access through its Google service account |
| Image repositories | ECR `<prefix>/<slug>` and `<prefix>/<slug>-ui` | `<acr>.azurecr.io/<slug>` and `<slug>-ui` | `<region>-docker.pkg.dev/<project>/<slug>`, images `<slug>` and `<slug>-ui` |
| Identity | IAM role trusted for `system:serviceaccount:<namespace>:<slug>` | user-assigned identity with a federated credential for the same subject | Google service account with a Workload Identity binding for the same subject |
| Secret | `<prefix>-<env>/<slug>/runtime` | `<slug>-runtime` in Key Vault | `<prefix>-<env>-<slug>-runtime` |

The identity can read only its own secret. It may also call the LLM endpoint when that is enabled, and it
holds the Kafka data-plane permissions where the cloud authorises Kafka through IAM (MSK in IAM mode, Event
Hubs data roles, `roles/managedkafka.client` limited to the cluster by an IAM condition).

The secret is a JSON object with these keys:

```
DATABASE_URL             postgresql://<slug>_app:<password>@<private host>:5432/<slug_db>?sslmode=require
REDIS_URL                rediss://:<token>@<private host>:<tls port>/<index>
KAFKA_BOOTSTRAP_SERVERS  private, TLS listener
KAFKA_SECURITY_PROTOCOL  SASL_SSL
KAFKA_SASL_MECHANISM     SCRAM-SHA-512 or OAUTHBEARER (AWS), PLAIN (Azure), OAUTHBEARER (Google Cloud)
KAFKA_SASL_USERNAME      SCRAM user (AWS scram), $ConnectionString (Azure), service account email (Google Cloud)
KAFKA_SASL_PASSWORD      SCRAM password (AWS scram), namespace connection string (Azure), empty otherwise
REDIS_CA_CERT            Google Cloud only: the Memorystore server CA, for clients that verify it
```

Namespaces default to the ones the projects' local overlays use (`llm-gateway`, `fraud-decisioning`,
`model-serving`, `docqa`, `mcp-tool-server`, `order-saga`), and to the slug for the others; change them with
`project_namespaces`. The Kubernetes service account is named after the slug.

## How a project's `k8s/overlays/<cloud>` consumes the outputs

Each module prints a `workloads` output with everything an overlay needs, for example on AWS:

```bash
terraform -chdir=infra/terraform/aws output -json workloads | jq '."doc-qa-citations"'
# { "namespace": "docqa", "service_account": "doc-qa-citations", "role_arn": "arn:aws:iam::...",
#   "secret_name": "aiport-dev/doc-qa-citations/runtime", "image": "....dkr.ecr...../aiport/doc-qa-citations",
#   "redis_db": 4 }
```

A cloud overlay for a project is its `overlays/local` without the Postgres, Redis and Kafka StatefulSets and
without the `secretGenerator`, plus:

1. The project's `../../base`.
2. A ServiceAccount named after the slug, annotated with the identity from `workloads`
   (`eks.amazonaws.com/role-arn`, `azure.workload.identity/client-id` and `tenant-id`, or
   `iam.gke.io/gcp-service-account`).
3. A SecretStore pointing at the cloud's secret store through that service account, and an ExternalSecret
   whose `dataFrom.extract.key` is `secret_name` and whose target is the Secret the Deployments already read
   (`docqa-secrets`, `order-saga-secrets` and so on). `infra/k8s/external-secrets` is this part, written
   out for doc-qa-citations on each cloud.
4. An `images:` entry that sets `newName` to `image` and `newTag` to the pushed tag.
5. A patch that sets `serviceAccountName` on the Deployments and Jobs when they call the LLM endpoint or use
   IAM-authenticated Kafka. On Azure the pod template also needs the label
   `azure.workload.identity/use: "true"` so the webhook injects the token.
6. ConfigMap patches: drop `KAFKA_BOOTSTRAP_SERVERS` and `REDIS_URL` from the project ConfigMap or keep the
   Secret after the ConfigMap in `envFrom` (later sources win), set the topic replication factor to 3, and
   add the non-secret LLM settings from the `llm` output (provider, region or endpoint, model IDs).

Application keys that Terraform does not manage, such as a project's own API keys, go into a second secret
that operators create and that the same ExternalSecret merges in (see the comment in
`infra/k8s/external-secrets/base/externalsecret.yaml`).

## Deploying

Prerequisites: Terraform 1.9 or later, the cloud CLI (`aws`, `az` with `kubelogin`, or `gcloud`), `kubectl`,
`helm` and Docker. The identity running Terraform needs rights to create networking, IAM and the managed
services in the target account, subscription or project (for example AdministratorAccess in a sandbox
account, Owner on a dedicated subscription, or Owner on a dedicated project).

### 1. Remote state

Copy `backend.tf.example` to `backend.tf` in the cloud's folder and point it at a bucket or storage
container you created beforehand with versioning and encryption on. The state holds generated database,
Redis and Kafka passwords, so restrict who can read it.

```bash
cd infra/terraform/aws                 # or azure, gcp
cp backend.tf.example backend.tf       # edit bucket, key, region
cp terraform.tfvars.example terraform.tfvars
terraform init
```

### 2. Plan and apply

```bash
terraform plan -out=tfplan
terraform apply tfplan
```

A first apply takes roughly 30 to 45 minutes, most of it the cluster, the database and Kafka. On Azure,
Key Vault role assignments can take a few minutes to propagate; if the first apply stops with a 403 while
writing secrets, run `terraform apply` again.

### 3. Cluster access and cluster add-ons

```bash
$(terraform output -raw kubeconfig_command)
helm repo add external-secrets https://charts.external-secrets.io
helm upgrade --install external-secrets external-secrets/external-secrets \
  --namespace external-secrets --create-namespace
```

Install an ingress controller or Gateway API implementation if the projects are to be reached from outside
the cluster, and metrics-server where the cloud does not ship it (EKS), so the HorizontalPodAutoscalers work.

### 4. Database bootstrap

Fill `infra/k8s/db-bootstrap/overlays/<cloud>` from `terraform output db_bootstrap` and run it once, and
again whenever a project is added:

```bash
kubectl apply -k infra/k8s/db-bootstrap/overlays/aws
kubectl -n platform-bootstrap wait --for=condition=complete job/db-bootstrap --timeout=10m
kubectl -n platform-bootstrap logs job/db-bootstrap
```

The Job creates each project's login role and, on RDS, its database; grants the role its database and the
`public` schema; revokes `CONNECT` from `PUBLIC` so projects cannot open each other's databases; and runs
`CREATE EXTENSION IF NOT EXISTS vector` in every project database, which RDS and Cloud SQL need and which
needs the admin's privileges. See `infra/k8s/README.md`.

### 5. Build and push images

```bash
# AWS
aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin "$(terraform output -raw ecr_registry)"
# Azure
az acr login --name "$(terraform output -raw acr_login_server | cut -d. -f1)"
# Google Cloud
gcloud auth configure-docker "$(terraform output -raw artifact_registry_host)"

IMAGE=$(terraform output -json workloads | jq -r '."doc-qa-citations".image')
docker build -t "$IMAGE:$(git rev-parse --short HEAD)" ../../../projects/python/doc-qa-citations
docker push "$IMAGE:$(git rev-parse --short HEAD)"

# The web UI image of the same project
UI_IMAGE=$(terraform output -json workloads | jq -r '."doc-qa-citations".ui_image')
docker build -t "$UI_IMAGE:$(git rev-parse --short HEAD)" ../../../projects/python/doc-qa-citations/frontend
docker push "$UI_IMAGE:$(git rev-parse --short HEAD)"
```

ECR and Artifact Registry repositories use immutable tags, so tag with the commit rather than `latest`.

### 6. Deploy the projects

```bash
kubectl apply -k projects/python/doc-qa-citations/k8s/overlays/aws
kubectl -n docqa get externalsecret,secret,pods
```

## Security

* **Private networking.** Nodes run in private subnets with egress through NAT. PostgreSQL, Redis and Kafka
  have no public endpoints: RDS and ElastiCache sit in isolated database subnets whose route table has no
  internet route and whose security groups admit only the EKS cluster security group; on Azure, PostgreSQL
  is VNet-integrated in a delegated subnet and Redis, Event Hubs and Azure OpenAI are reached through private
  endpoints and private DNS zones, with network security groups that admit only the AKS subnet; on Google
  Cloud, Cloud SQL and Memorystore have private IPs only through private services access and Managed Kafka
  is reached through Private Service Connect endpoints in the cluster subnet.
* **Cluster API.** Restrict it with `cluster_endpoint_public_access_cidrs` (AWS), `management_cidrs`
  (Azure) or `master_authorized_cidrs` (Google Cloud), or make it private (`cluster_endpoint_public_access =
  false`, `private_cluster = true`, `private_endpoint = true`) and reach it over a VPN or bastion.
* **TLS everywhere.** `rds.force_ssl` on RDS, `require_secure_transport` on Flexible Server and
  `ENCRYPTED_ONLY` on Cloud SQL, with `sslmode=require` in every `DATABASE_URL`; Redis only on its TLS port
  (`rediss://`); Kafka only on SASL over TLS; MSK also encrypts traffic between brokers.
* **Least privilege.** Each project's identity is trusted only for its own namespace and service account,
  reads only its own secret, and gets LLM or Kafka permissions only when those features are on. Bedrock
  access is limited to the model IDs listed. The database bootstrap identity reads only the bootstrap
  secret, and the bootstrap Job pod itself has no cloud identity and no service account token. Node
  identities can pull images and write logs and metrics, nothing more; EKS nodes enforce IMDSv2 with a hop
  limit of 1 so pods cannot use the node role.
* **No shared credentials.** Every project has its own database role, Redis database index and Kafka
  credential (SCRAM user, Event Hubs namespace or service account). Redis is the exception that remains
  shared: one AUTH token or access key per instance. Use ElastiCache RBAC user groups or Redis ACLs where
  stronger isolation is needed.
* **Encryption at rest.** On by default everywhere. On AWS a customer managed KMS key with rotation encrypts
  Kubernetes Secrets in etcd, RDS, ElastiCache, MSK, Secrets Manager and ECR; bring your own with
  `kms_key_arn`. On Google Cloud set `kms_key_name` to use a Cloud KMS key for GKE application-layer secret
  encryption, Cloud SQL, Memorystore, Managed Kafka, Artifact Registry and Secret Manager, after granting
  the service agents `roles/cloudkms.cryptoKeyEncrypterDecrypter`. On Azure data is encrypted with
  Microsoft-managed keys; customer managed keys need a Key Vault key and a user-assigned identity per service
  (`customer_managed_key` blocks on the Flexible Server, Redis Premium, Event Hubs Premium and Azure OpenAI,
  and `key_management_service` on AKS) and are left as an extension.
* **Secrets out of git.** Terraform generates every password; they exist only in the remote state and the
  cloud secret store. Keep state in an encrypted, access-controlled backend. `terraform.tfvars`, state files
  and backend settings are ignored by git.
* **Known trade-offs.** MSK in SCRAM mode keeps `allow.everyone.if.no.acl.found=true` so the projects can
  create their topics; add Kafka ACLs per SCRAM user for stricter isolation, or use IAM mode with
  `kafka_topic_prefixes`. On Azure the Key Vault and AKS API stay reachable from any address until
  `management_cidrs` is set, because Terraform writes secrets through the Key Vault data plane.

## Rough monthly cost for the dev footprint

Rough list-price estimates for the defaults (two small nodes, single-zone databases, smallest Redis and
Kafka sizes) in a US region, on demand, for 730 hours, before free tiers, credits and discounts, and
without data transfer, logs or LLM tokens. They are not quotes; use each cloud's pricing calculator for
real numbers.

| Driver | AWS | Azure | Google Cloud |
|---|---|---|---|
| Kubernetes control plane | EKS about $73 | AKS Free tier $0 (Standard tier about $73 with HA) | Autopilot about $73, offset by the monthly GKE free tier credit for one cluster |
| Nodes or pods | 2 to 3 x t3.large about $120 to $180 | 2 to 3 x D2s_v5 about $140 to $210 | Autopilot pod requests, about $200 to $330 for fifteen small projects and their web UIs |
| PostgreSQL | db.t4g.small with 20 GB about $30 | B_Standard_B2s with 32 GB about $55 | db-custom-1-3840 with 20 GB about $55 |
| Redis | cache.t4g.small about $25 | Basic C1 about $40 | Basic 1 GB about $35 |
| Kafka | 3 x kafka.t3.small with storage about $115 | 15 Standard namespaces x 1 TU about $330 | 3 vCPU and 3 GiB about $250 |
| Networking | 1 NAT gateway and public IPv4 about $40 plus data processing | load balancer and public IP about $25, 16 private endpoints about $120 | Cloud NAT about $35 |
| Registry, secrets, keys | about $15 | ACR Standard about $20 | a few dollars |
| Approximate total | about $420 to $480 | about $730 to $800 | about $650 to $780 |

The largest levers are the Kafka choice (on Azure, one Event Hubs namespace per project; deploying a subset
of `projects` cuts it proportionally), node count, and `high_availability = true`, which roughly doubles the
database and Redis lines and adds NAT gateways on AWS.

## Teardown

Stateful resources are protected by default. To remove an environment:

```bash
# Remove workloads first so cloud load balancers and volumes created by Kubernetes are released.
kubectl delete -k projects/python/doc-qa-citations/k8s/overlays/aws   # every deployed project
kubectl delete -k infra/k8s/db-bootstrap/overlays/aws

# AWS and Google Cloud: lift deletion protection (it is stored on the resources), then destroy.
terraform apply -var deletion_protection=false
terraform destroy -var deletion_protection=false

# Azure: protection lives in provider settings and Key Vault purge protection, which cannot be turned off
# once on, so destroy directly.
terraform destroy -var deletion_protection=false
```

With `deletion_protection = true`, RDS takes a final snapshot, Secrets Manager secrets enter a 30-day
recovery window, and Cloud SQL, GKE and Memorystore refuse deletion. Key Vault purge protection cannot be
turned off once on, so a destroyed vault stays soft-deleted for 90 days; its name carries a random suffix,
so a new environment is not blocked by it. Cloud SQL instance names cannot be reused for about a week, which is why the
instance name carries a random suffix. Remote state buckets are not managed here and are kept.

## Validation status

Every module passes `terraform fmt -check -recursive`, `terraform init -backend=false`, `terraform validate`,
`tflint` with the Terraform language ruleset, and `terraform test`, whose plan-only runs use mocked providers
to exercise the dev defaults, a production variant of each cloud and the input validations. The bootstrap
SQL was run against PostgreSQL 16 with pgvector with a non-superuser admin. All Kubernetes overlays render
with `kubectl kustomize`. The `infra-terraform` workflow repeats these checks on every change under `infra/`.
None of this was applied to a real cloud account: no `terraform plan` or `apply` ran against AWS, Azure or
Google Cloud, so quotas, regional availability of the chosen sizes and versions, and service-side
validation are unverified.

### Client compatibility

The managed Kafka services all require SASL over TLS. All twenty-one projects read
`KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME` and `KAFKA_SASL_PASSWORD`, accept
`rediss://` Redis URLs with an optional `REDIS_CA_CERT`, and honour `sslmode` in `DATABASE_URL`; each has
`aws`, `azure` and `gcp` overlays. OAUTHBEARER (MSK IAM mode and Google Cloud) also needs a token provider in
the client: the MSK IAM signer library on AWS, and on Google Cloud either Google's login callback handler for
the client library or Google's local auth server run as a sidecar, which serves the pod's Google access token
on a local OAuth endpoint that standard OAUTHBEARER (OIDC) client settings can call. The AWS overlays use
SASL/SCRAM rather than IAM. On Google Cloud some projects use OAUTHBEARER through such a sidecar and
others override the mechanism with SASL/PLAIN and a service account key; each project's README says which. On Azure, Event Hubs Standard allows 10 event hubs (topics) per namespace; order-saga-ai uses 11,
so it needs the Premium tier or fewer topics.
