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
    db-bootstrap/       Job that creates each project's role and database and enables pgvector, and its test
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
| Redis | ElastiCache for Redis OSS or Valkey, TLS and AUTH token | Azure Cache for Redis, TLS only, private endpoint (closed to new customers, see below) | Memorystore for Redis 7.2, TLS and AUTH |
| Kafka | Amazon MSK, SASL/SCRAM (default) or IAM auth, TLS | Azure Event Hubs Kafka endpoint (Standard or Premium), one namespace per project | Google Cloud Managed Service for Apache Kafka, SASL over TLS with the workload's Google identity |
| Container registry | Amazon ECR, two repositories per project (API and web UI) | Azure Container Registry, two repository paths per project (API and web UI) | Artifact Registry, one Docker repository per project holding the API and web UI images |
| Secrets | AWS Secrets Manager | Azure Key Vault (RBAC mode) | Secret Manager |
| Workload identity | IAM roles for service accounts (IRSA); EKS Pod Identity is a drop-in alternative | Microsoft Entra Workload ID (user-assigned identity and federated credential) | GKE Workload Identity (Google service account and `roles/iam.workloadIdentityUser`) |
| Ingress | AWS Load Balancer Controller, installed with Helm (step 3); Terraform makes its IAM role | AKS application routing add-on (`enable_app_routing`), with Gateway API for order-saga-ai and the sign-in | GKE Ingress, built in |
| Sign-in (optional, `enable_sign_in`) | Keycloak's login, secret and IAM role, and two image repositories | Keycloak's database, secret and managed identity, and the Key Vault add-on | Keycloak's database, secret and service account, and two image repositories |
| LLM endpoint (optional, not used by the projects yet) | Amazon Bedrock (`enable_bedrock`, `bedrock_model_ids`), private VPC endpoint | Azure OpenAI (`enable_azure_openai`, `azure_openai_deployments`), Entra ID only, private endpoint | Vertex AI (`enable_vertex_ai`, `vertex_ai_models`), Private Google Access |
| Encryption keys | One customer managed KMS key (created, or bring your own with `kms_key_arn`) | Microsoft-managed keys; customer managed keys are an option (see Security) | Google-managed keys, or a Cloud KMS key with `kms_key_name` |

Aurora PostgreSQL and AlloyDB are named as options rather than built: both are PostgreSQL 16 compatible and
support pgvector, so `DATABASE_URL` stays the same, but they cost more than the small dev footprint these
modules aim at. Swapping `aws_db_instance` for an `aws_rds_cluster` with an instance, or the Cloud SQL
instance for a `google_alloydb_cluster` and instance, is a change to `postgres.tf` only.

**Azure Cache for Redis is closed to new customers.** Since April 1, 2026 Microsoft refuses new Basic, Standard
and Premium caches in tenants that never had one, so there `terraform apply` stops at
`azurerm_redis_cache.main`. A tenant that had a cache before that date can create caches until the service
retires on September 30, 2028. Its successor is Azure Managed Redis; `terraform/azure/README.md` says what a
move would change. AWS and Google Cloud are not affected.

**No project calls the LLM endpoints yet.** The adapters in the projects call the OpenAI and Anthropic APIs with
an API key. `enable_bedrock`, `enable_azure_openai` and `enable_vertex_ai` only prepare the endpoint and the
permissions for a client that is still to be written, so leave them off until then.

## What each project gets

`projects` lists the project slugs, by default the fifteen of the repository's twenty-one projects that these
modules provide. One environment holds at most 16 slugs, because each gets its own index in one Redis and Redis
has 16, so one more fits here. The six newest projects (the Java and Python payments ledger, regulated-docs RAG
assistant and LLM eval and observability toolkit) are not in the list. To run them, make a second environment
(another `environment` or `name_prefix` and its own state) with a `projects` list of its own, and set
`project_namespaces` to the namespaces in their overlays. A slug can be used once per environment and has one
namespace, database and identity: the Java and Python versions of a project therefore need two slugs, which the
overlays of the two payments ledgers already have (`payments-ledger-java`, `payments-ledger-py`) and those of the
other two pairs do not.

For each slug every module creates:

| Per project | AWS | Azure | Google Cloud |
|---|---|---|---|
| Database | created by the db-bootstrap Job (RDS creates one database) | `azurerm_postgresql_flexible_server_database` | `google_sql_database` |
| Login role | created by the db-bootstrap Job | same | same |
| Redis | database index = position in `projects` | same | same |
| Kafka | SCRAM user in Secrets Manager associated with the cluster | its own Event Hubs namespace and SAS rule, and for eight projects the topics (`kafka_topics`) | access through its Google service account |
| Image repositories | ECR `<prefix>/<slug>` and `<prefix>/<slug>-ui` | `<acr>.azurecr.io/<slug>` and `<slug>-ui` | `<region>-docker.pkg.dev/<project>/<slug>`, images `<slug>` and `<slug>-ui` |
| Identity | IAM role trusted for `system:serviceaccount:<namespace>:<slug>` | user-assigned identity with a federated credential for the same subject | Google service account with a Workload Identity binding for the same subject |
| Secret | `<prefix>-<env>/<slug>/runtime` | `<slug>-runtime` in Key Vault | `<prefix>-<env>-<slug>-runtime` |

The identity can read only its own secret. It may also call the LLM endpoint when that is enabled, and it
holds the Kafka data-plane permissions where the cloud authorises Kafka through IAM (MSK in IAM mode, Event
Hubs data roles, `roles/managedkafka.client` limited to the cluster by an IAM condition). On Google Cloud it also
holds `roles/cloudsql.client` for this one instance, which the Cloud SQL Auth Proxy sidecar needs.

The secret is a JSON object with these keys:

```
DATABASE_URL             postgresql://<slug>_app:<password>@<private host>:5432/<slug_db>?sslmode=require
REDIS_URL                rediss://:<token>@<private host>:<tls port>/<index> (Azure: the key is percent-encoded)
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

Four things an overlay may need are not made by Terraform:

* **A second database login for text-to-sql-analytics.** Generated SQL runs as `texttosql_reader`, a login that
  can only read the warehouse. The project's own login may not create roles on a managed server, so an
  administrator creates it once after the database bootstrap (step 4) and stores its URL as
  `WAREHOUSE_DATABASE_URL` in the project's operator-managed secret. `infra/k8s/README.md` has the statements.
* **A Cloud Armor policy** for the `gcp` overlays that name one (`REPLACE_WITH_CLOUD_ARMOR_POLICY`), because
  their API has no login and must not be open to every address:
  `gcloud compute security-policies create <name>`, a rule that allows your addresses
  (`gcloud compute security-policies rules create 1000 --security-policy <name> --src-ip-ranges <cidrs>
  --action allow`) and the default rule 2147483647 set to `--action deny-403`. The `aws` and `azure` overlays of
  the same projects take the addresses directly in the Ingress annotations.
* **The TLS certificate** of each Ingress or Gateway (ACM, Key Vault or a Google-managed certificate).
* **The operator-managed secret** and the right to read it: the project's identity can read only the secret Terraform
  wrote, so allow it this one as well (a resource policy on the secret on AWS, `Key Vault Secrets User` on the secret
  on Azure, `roles/secretmanager.secretAccessor` on the secret on Google Cloud). For order-saga-ai it must hold
  `SESSION_KEYS`, see "The shared sign-in".

## Deploying

Prerequisites: Terraform 1.9 or later, the cloud CLI (`aws`, `az` with `kubelogin`, or `gcloud`), `kubectl`,
`helm` and Docker. The identity running Terraform needs rights to create networking, IAM and the managed
services in the target account, subscription or project (for example AdministratorAccess in a sandbox
account, Owner on a dedicated subscription, or Owner on a dedicated project).

Steps 1 to 3 and 5 run in the cloud's Terraform folder (`infra/terraform/aws` below), steps 4 and 6 in the
repository root.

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

The default nodes hold about four of the projects. For all fifteen set `node_min_size = 7` (AWS) or let the
autoscaler grow (Azure, up to `node_max_count`); GKE Autopilot adds nodes by itself. Nothing scales the AWS node
group after the first apply unless you install the cluster autoscaler or Karpenter. By hand:

```bash
aws eks update-nodegroup-config --cluster-name "$(terraform output -raw cluster_name)" \
  --nodegroup-name default --scaling-config minSize=2,maxSize=10,desiredSize=7
```

A first apply takes roughly 30 to 45 minutes, most of it the cluster, the database and Kafka. On Azure,
Key Vault role assignments can take a few minutes to propagate; if the first apply stops with a 403 while
writing secrets, run `terraform apply` again.

### 3. Cluster access and cluster add-ons

```bash
eval "$(terraform output -raw kubeconfig_command)"
helm repo add external-secrets https://charts.external-secrets.io
helm upgrade --install external-secrets external-secrets/external-secrets \
  --namespace external-secrets --create-namespace
```

The projects' overlays reach the internet through each cloud's own ingress:

* **AWS** (class `alb`): install the AWS Load Balancer Controller with the role Terraform made for it. Region and
  VPC are given because its pods cannot read the instance metadata.

  ```bash
  helm repo add eks https://aws.github.io/eks-charts
  helm upgrade --install aws-load-balancer-controller eks/aws-load-balancer-controller \
    --namespace kube-system --version 3.6.3 \
    --set clusterName="$(terraform output -raw cluster_name)" \
    --set region="$(terraform output -raw region)" \
    --set vpcId="$(terraform output -raw vpc_id)" \
    --set serviceAccount.name=aws-load-balancer-controller \
    --set-string "serviceAccount.annotations.eks\\.amazonaws\\.com/role-arn=$(terraform output -raw load_balancer_controller_role_arn)"
  ```

* **Azure** (class `webapprouting.kubernetes.azure.com`): the application routing add-on, on with
  `enable_app_routing = true` as in the tfvars example. Microsoft supported its NGINX with security patches only
  through November 2026. Its successor is the add-on's Gateway API variant. order-saga-ai and the shared Keycloak
  use it already; the other overlays have no Gateway and HTTPRoute objects yet. The Terraform provider (azurerm 4.81)
  has no setting for it, so switch it on once with the Azure CLI (2.86 or later), next to `enable_app_routing`:

  ```bash
  az aks update --resource-group "$(terraform output -raw resource_group_name)" \
    --name "$(terraform output -raw cluster_name)" --enable-gateway-api --enable-app-routing-istio
  ```

  Whether a later `terraform apply` that changes the cluster leaves it on was not tried. Check with
  `az aks show --query ingressProfile` and run the command again if it is off.
* **Google Cloud** (class `gce`): built into GKE, nothing to install.

Install metrics-server where the cloud does not ship it (EKS), so the HorizontalPodAutoscalers work.

### 4. Database bootstrap

Fill `infra/k8s/db-bootstrap/overlays/<cloud>` from `terraform output db_bootstrap` and run it once, and
again whenever a project or the sign-in is added or a database password replaced. The first command matters from the second run
on: a finished Job is not started again by `apply`, and the operator copies a changed secret only once an hour, so
both go first and `apply` makes them new. The Job's pod waits until the Secret is there.

```bash
kubectl -n platform-bootstrap delete externalsecret,secret,job db-bootstrap --ignore-not-found   # not the first time
kubectl apply -k infra/k8s/db-bootstrap/overlays/aws
kubectl -n platform-bootstrap wait --for=condition=complete job/db-bootstrap --timeout=10m
kubectl -n platform-bootstrap logs job/db-bootstrap
```

The Job creates each project's login role and, on RDS, its database; grants the role its database and the
`public` schema; revokes `CONNECT` from `PUBLIC` so projects cannot open each other's databases; sets the
password of a role that exists to the one in the secret; and runs
`CREATE EXTENSION IF NOT EXISTS vector` in every project database, which RDS and Cloud SQL need and which
needs the admin's privileges. A role that the admin may not change is left as it is, with a warning in the log. See
`infra/k8s/README.md`. After a changed password also restart the project's
Deployments once its own ExternalSecret has synced.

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

order-saga-ai needs the shared sign-in first, see the next section.

## The shared sign-in

People sign in to order-saga-ai through Keycloak and the gateway in `shared/sign-in-gateway`. One Keycloak, in the
namespace `identity`, serves all projects that use it. Set `enable_sign_in = true` before you deploy the cloud overlays
of order-saga-ai; it is off by default. Each module then adds:

* a database `keycloak` with its login role `keycloak_app`, made like the projects' (on AWS both by the db-bootstrap Job);
* a secret with `KC_DB_URL`, `KC_DB_USERNAME`, `KC_DB_PASSWORD` and, for the first start, `KC_BOOTSTRAP_ADMIN_USERNAME`
  and `KC_BOOTSTRAP_ADMIN_PASSWORD`;
* an identity for the service account `identity/identity-secrets` that may read this one secret;
* image repositories `sign-in-gateway` and `sign-in-keycloak` (Azure makes them at the first push), and on Azure the Key
  Vault add-on of AKS, through which the Gateways get their certificates.

Keycloak uses no Redis, so it takes none of the 16 slots of `projects`. The gateway keeps its sessions in the Redis index
of its project. Both rely on NetworkPolicies, which all three clusters enforce (see Security).

1. Apply with `enable_sign_in = true` and run the database bootstrap (step 4) again. On Azure also run the `az aks update`
   command of step 3.
2. Build and push both images, tagged like the others. `gateway_image` and `keycloak_image` are in `terraform output -json
   sign_in`:

   ```bash
   docker build -t "<gateway_image>:<commit>" shared/sign-in-gateway
   docker build -t "<keycloak_image>:<commit>" shared/sign-in-gateway/keycloak
   docker push "<gateway_image>:<commit>" && docker push "<keycloak_image>:<commit>"
   ```

3. Fill `shared/sign-in-gateway/k8s/keycloak/overlays/<cloud>` from the same output, then apply the project's realm before
   Keycloak, which reads it at its first start:

   ```bash
   kubectl apply -f shared/sign-in-gateway/k8s/keycloak/base/namespace.yaml
   kubectl apply -k projects/nodejs/order-saga-ai/sign-in
   kubectl apply -k shared/sign-in-gateway/k8s/keycloak/overlays/aws
   ```

4. **`SESSION_KEYS` stays yours.** The gateway seals its sessions with it, and Terraform does not make it: put
   `openssl rand -base64 32` under that name into the operator-managed secret of order-saga-ai, and let the project's
   identity read that secret. Then deploy order-saga-ai (step 6).
5. Sign in to Keycloak's admin pages with the first admin from the secret (`kubectl -n identity port-forward svc/keycloak
   8081:80`), make a real admin and delete the first one. Then set `keycloak_bootstrap_admin = false` and apply, which
   takes the two `KC_BOOTSTRAP_ADMIN_*` keys out of the secret.

On Azure the identity of each Gateway also reads its certificate from Key Vault. Grant it `Key Vault Secrets User` on the
secret that Key Vault keeps under the certificate's name; Microsoft's guide grants it on the whole vault, which would open
the other secrets too.

## Updating an environment made with an earlier version

A first apply needs nothing from this section.

* **AWS, Kubernetes 1.36.** EKS goes up one minor version at a time. From 1.34 set `kubernetes_version = "1.35"` first,
  apply, bring the node group to the same version (`aws eks update-nodegroup-version --cluster-name <cluster>
  --nodegroup-name default`), and then do the same with 1.36.
* **AWS, Kafka.** The MSK configuration gets a new name, so Terraform makes a new one and the cluster takes it over in
  place, one broker after the other.
* **Azure, Premium for one project.** `eventhubs_sku_overrides` on a running project deletes its Event Hubs namespace with
  all topics and unread events and makes a new one with a new connection string. Set it before the first apply, or drain
  the project first and restart it afterwards.
* **Azure, topics.** `kafka_topics` now lists the topics of eight projects by default. Topics that somebody already made by
  hand stop the apply with "already exists": import them first
  (`terraform import 'azurerm_eventhub.topic["<slug>/<topic>"]' <resource id>`).
* **Azure, ingress add-on.** If somebody switched it on with `az aks approuting enable`, set `enable_app_routing = true`,
  or the next apply switches it off.
* **Google Cloud, database roles.** The project roles used to be users of the Cloud SQL API. Terraform forgets them without
  deleting them, and the projects still log in with them. They also keep their membership in `cloudsqlsuperuser`, which
  opens every project's database, and the db-bootstrap Job may not change them: it prints a warning for each and leaves
  its password as it is. Take the membership away from each one with `gcloud sql users assign-roles` and its option
  `--revoke-existing-roles`, giving no new role (Google's page "Create and manage users"), and then run the Job again. Or
  make a new environment.

## Security

* **Private networking.** Nodes have no public addresses. They reach the internet through a NAT gateway (AWS),
  Cloud NAT (Google Cloud) or the public address of the cluster's load balancer (Azure). PostgreSQL, Redis and Kafka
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
  reads only its own secret, and gets LLM or Kafka permissions only when those features are on. The pods'
  NetworkPolicies are enforced by the VPC CNI (AWS, switched on here), Cilium (Azure) and Dataplane V2 (Google Cloud,
  always on in new Autopilot clusters). Bedrock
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
  `management_cidrs` is set, because Terraform writes secrets through the Key Vault data plane. The Azure
  application routing add-on gets no more security patches (step 3).

## Rough monthly cost for the dev footprint

Rough list-price estimates for all fifteen default projects with the default sizes (single-zone databases,
smallest Redis and Kafka sizes) in a US region, on demand, for 730 hours, before free tiers, credits and
discounts, and without node disks, data transfer, logs or LLM tokens. They are not quotes; use each cloud's
pricing calculator for real numbers.

| Driver | AWS | Azure | Google Cloud |
|---|---|---|---|
| Kubernetes control plane | EKS $73 | AKS Free tier $0 (Standard tier about $73 with HA) | Autopilot $73, offset by the monthly GKE free tier credit for one cluster |
| Nodes or pods | 7 x t3.large $425 | 7 x D2s_v5 $490 | Autopilot pod requests $440 |
| PostgreSQL | db.t4g.small with 20 GB $30 | B_Standard_B2s with 32 GB $55 | db-custom-1-3840 with 20 GB $55 |
| Redis | cache.t4g.small $25 | Basic C1 $40 | Basic 1 GB $35 |
| Kafka | 3 x kafka.t3.small with storage $115 | 15 Standard namespaces x 1 TU $330 | 3 vCPU and 3 GiB $250 |
| Networking | 1 NAT gateway and public IPv4 $40 plus data processing | load balancer and public IP $25, 16 private endpoints $120 | Cloud NAT $35 |
| Registry, secrets, keys | $15 | ACR Standard $20 | $5 |
| Total for fifteen projects | about $723 | about $1,080 | about $893 |
| The same with about four projects running | 2 x t3.large $120 instead of 7: about $418 | 2 x D2s_v5 $140 instead of 7: about $730 | $115 for the pods: about $568 |

The node lines come from what the pods request, because Kubernetes schedules by requests: with the minimum
replicas in the overlays the fifteen projects and their web UIs are 87 pods with 10.8 vCPU and 16.1 GiB on AWS
and Azure. A 2 vCPU node has less than 2 vCPU left for them after the system pods, so that takes at least 7
nodes, and more once the autoscalers add replicas. On Google Cloud Autopilot bills the requests themselves
(11.6 vCPU and 17.6 GiB after its minimum sizes and ratios, at $0.0445 per vCPU-hour and $0.0049225 per
GiB-hour). Load balancers created by the projects' Ingresses come on top.

The table leaves out `enable_sign_in`. It adds no managed service, only a secret and Keycloak's two pods with 0.5 vCPU
and 2.4 GiB: about $25 a month on Autopilot, room on the nodes of the other two, and a load balancer for the sign-in
page.

The largest levers are the node count, the Kafka choice (on Azure one Event Hubs namespace and private endpoint
per project, about $30 each; deploying a subset of `projects` cuts it proportionally) and
`high_availability = true`, which roughly doubles the database and Redis lines and adds NAT gateways on AWS. Do
not raise `eventhubs_sku` to Premium for all projects: a Premium namespace is billed for at least one processing
unit, about $740 a month according to a 2024 answer on Microsoft Q&A, so fifteen of them cost thousands. Use
`eventhubs_sku_overrides` for the one project that needs it.

## Teardown

Stateful resources are protected by default. To remove an environment:

```bash
# In the repository root: remove workloads first so cloud load balancers and volumes created by Kubernetes are
# released (on AWS while the load balancer controller still runs).
kubectl delete -k projects/python/doc-qa-citations/k8s/overlays/aws   # every deployed project
kubectl delete -k infra/k8s/db-bootstrap/overlays/aws

# In the cloud's Terraform folder. AWS and Google Cloud: lift deletion protection (it is stored on the resources), then destroy.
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
instance name carries a random suffix; its databases and admin user are not deleted one by one but go with the
instance. Remote state buckets are not managed here and are kept.

## Validation status

Every module passes `terraform fmt -check -recursive`, `terraform init -backend=false`, `terraform validate`,
`tflint` with the Terraform language ruleset, and `terraform test`, whose plan-only runs use mocked providers
to exercise the dev defaults, a production variant of each cloud, the shared sign-in and the input validations (5 runs on AWS, 7 on Azure, 4 on Google
Cloud). The bootstrap
SQL was run against PostgreSQL 16 with pgvector with a non-superuser admin (26 checks). All Kubernetes overlays render
with `kubectl kustomize`. The `infra-terraform` workflow repeats these checks on every change under `infra/`:
the Terraform checks, the bootstrap test and the overlays under `infra/k8s`; each project's own workflow renders
the project's overlays.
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
others override the mechanism with SASL/PLAIN and a service account key; each project's `gcp` overlay says which.

On Azure, eight projects do not create their topics (`KAFKA_CREATE_TOPICS=false`, or no topic Job): the default of
`kafka_topics` holds them, with the partition counts of the projects' READMEs. The other seven create theirs
through the Kafka admin API. Event Hubs Standard keeps events for at most 7 days, so topics that a README keeps
longer (dead letters for 14 or 28 days, model releases for 90, the run history of llm-eval-harness without limit)
are kept for 7 there, unless the project is on Premium (up to 90 days). Standard also allows only 10 event hubs
(topics) per namespace; order-saga-ai uses 11, so it needs
`eventhubs_sku_overrides = { "order-saga-ai" = "Premium" }` or fewer topics.
