# AWS root module

Builds the portfolio platform in one AWS account and region. See `../../README.md` for the cross-cloud
overview, the deploy sequence, security notes and costs.

## What it creates

| File | Resources |
|---|---|
| `main.tf` | naming and per-project locals, customer managed KMS key with rotation (unless `kms_key_arn` is given) |
| `network.tf` | VPC over three AZs: public subnets (load balancers, NAT), private subnets (nodes, MSK, endpoints), isolated database subnets with no internet route; NAT gateway (one, or one per AZ with `high_availability`); S3 gateway endpoint; locked-down default security group; security groups for Postgres, Redis and Kafka that admit only the EKS cluster security group |
| `kubernetes.tf` | EKS cluster (API authentication mode with access entries, KMS envelope encryption of Secrets, control plane logs with retention), managed node group on Amazon Linux 2023 with a launch template (IMDSv2 only, hop limit 1, encrypted gp3), VPC CNI (with NetworkPolicy enforcement) and kube-proxy before the nodes and CoreDNS after, admin access entries, IAM OIDC provider for IRSA |
| `postgres.tf` | RDS for PostgreSQL 16 (gp3, storage autoscaling, KMS, `rds.force_ssl`, Multi-AZ with `high_availability`, final snapshot and deletion protection by default), admin and per-project passwords |
| `redis.tf` | ElastiCache replication group (Redis OSS 7.1 or Valkey), TLS in transit, AUTH token, KMS at rest, a replica with automatic failover with `high_availability` |
| `kafka.tf` | MSK provisioned cluster with one broker per AZ, TLS client and inter-broker encryption, KMS at rest, broker logs to CloudWatch, a configuration with auto topic creation off; SASL/SCRAM users per project in `AmazonMSK_` secrets, or IAM auth |
| `registry.tf` | two ECR repositories per project (API and web UI), immutable tags, scan on push, KMS, lifecycle policy |
| `identity.tf` | IRSA role per project and for the bootstrap Job, each trusted only for its namespace and service account, with a policy for its own secret, Bedrock models when enabled and MSK topics and groups in IAM mode |
| `ingress.tf` | IRSA role for the AWS Load Balancer Controller with the policy its project publishes (`policies/`); the controller is installed with Helm |
| `secrets.tf` | Secrets Manager runtime secret per project and the bootstrap secret |
| `sign-in.tf` | with `enable_sign_in`: Keycloak's login for the bootstrap Job, its Secrets Manager secret and the policy of its IRSA role; `registry.tf` adds the repositories `sign-in-gateway` and `sign-in-keycloak` |
| `llm.tf` | bedrock-runtime interface endpoint reachable only from the cluster (with `enable_bedrock`) |

## Design notes

* **RDS creates one database.** Per-project databases and login roles are made by the db-bootstrap Job
  (`infra/k8s/db-bootstrap`) because the module uses provider resources only; the bootstrap secret carries
  `CREATE_DATABASES=true` for that reason.
* **IRSA over EKS Pod Identity.** Both work. IRSA is used because External Secrets Operator's AWS provider
  and every AWS SDK support it without the Pod Identity agent. Switching means replacing the trust policy in
  `identity.tf` with `pods.eks.amazonaws.com` and adding `aws_eks_pod_identity_association` per project.
* **SCRAM by default.** SASL/SCRAM-SHA-512 works with every Kafka client the projects use. `kafka_auth_mode =
  "iam"` switches the cluster to IAM auth; clients then need the MSK IAM signer (OAUTHBEARER), and
  `kafka_topic_prefixes` limits each project to its own topics and consumer groups.
* **Kubernetes version.** The cluster uses the `STANDARD` upgrade policy, so EKS upgrades it by itself when its
  version leaves standard support, and Terraform would then plan a step back. Raise `kubernetes_version` before
  that: 1.36, the default, is in standard support until August 2, 2027 (EKS release calendar). One minor version per
  apply: a 1.34 cluster goes to 1.35 first, and its node group must be on the cluster's version before the next step.
* **Node count.** The node group starts with `node_min_size` nodes and nothing installed here scales it. Two
  t3.large hold about four projects; see "Plan and apply" in `../../README.md`.
* **Bedrock** needs model access enabled in the console for the account. Inference profile IDs such as
  `us.<provider>.<model>` are granted on the profile and on the underlying model in every region, because
  cross-region profiles route between regions.
* **Aurora PostgreSQL** is a drop-in for `aws_db_instance` (an `aws_rds_cluster` with engine
  `aurora-postgresql` 16 and one `aws_rds_cluster_instance`) when storage auto-scaling, fast failover or read
  replicas matter more than the dev cost.
* **Shared sign-in.** With `enable_sign_in` the db-bootstrap Job also makes the database `keycloak`, and the output `sign_in`
  has the values for `shared/sign-in-gateway/k8s/keycloak/overlays/aws`. Steps and the key that stays with the operator:
  "The shared sign-in" in `../../README.md`.

## Usage

```bash
cp terraform.tfvars.example terraform.tfvars
cp backend.tf.example backend.tf          # optional but recommended
terraform init
terraform plan -out=tfplan && terraform apply tfplan
eval "$(terraform output -raw kubeconfig_command)"
terraform output -json workloads
```

Checks without an AWS account:

```bash
terraform init -backend=false && terraform validate && terraform test
```

## Main inputs

| Variable | Default | Purpose |
|---|---|---|
| `region` | `us-east-1` | region |
| `projects` | all fifteen slugs | what to provision; list position is the Redis index |
| `enable_sign_in` | `false` | what the shared Keycloak and gateway need; switch it on for order-saga-ai |
| `keycloak_bootstrap_admin` | `true` | keep the first admin in Keycloak's secret; `false` once a real one exists |
| `high_availability` | `false` | Multi-AZ RDS, Redis replica, NAT per AZ, three-node floor |
| `deletion_protection` | `true` | EKS and RDS protection, final snapshot, secret recovery window, ECR force delete off |
| `cluster_endpoint_public_access_cidrs` | `0.0.0.0/0` | who may reach the public EKS API |
| `kubernetes_version` | `1.36` | EKS version |
| `node_min_size`, `node_max_size` | `2`, `10` | nodes at the first apply and the ceiling; all fifteen projects need 7 or more |
| `kafka_auth_mode` | `scram` | `scram` or `iam` |
| `enable_bedrock`, `bedrock_model_ids` | `false`, `[]` | LLM endpoint |
| `kms_key_arn` | `null` | bring your own KMS key |

Every variable is described in `variables.tf`.

## Outputs

`region`, `cluster_name`, `cluster_endpoint`, `kubeconfig_command`, `vpc_id`,
`load_balancer_controller_role_arn`, `ecr_registry`, `ecr_repositories`, `postgres_endpoint`,
`redis_endpoint`, `kafka_bootstrap_servers`, `kafka_auth_mode`, `workloads` (per project: namespace, service
account, role ARN, secret name, images, Redis index), `sign_in`, `db_bootstrap` and `llm`.
