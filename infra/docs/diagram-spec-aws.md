# Diagram spec: AWS deployment

Specification for drawing `infra/terraform/aws` as one architecture diagram. Five horizontal bands, top to
bottom, each a full-width rounded rectangle with its title at the left edge. Boxes inside a band are laid out
left to right in the order listed. Solid arrows carry application traffic, dashed arrows carry identity,
secrets, image pulls or network rules. Arrow labels are short and sit at the arrow's midpoint.

Suggested canvas 1860 x 1825 px. Outer frame labelled "AWS account, region (VPC 10.40.0.0/16 across
3 AZs)" around bands 2 to 5; band 1 sits above it.

## Band 1: Users and ingress

| Id | Box | Sub-label |
|---|---|---|
| U1 | Clients and AI assistants | HTTPS, MCP |
| U2 | Operators and CI | terraform, kubectl, docker push |
| I1 | AWS Load Balancer | public subnets, created by the AWS Load Balancer Controller from each Ingress |
| I2 | NAT gateway | one, or one per AZ when high_availability |

## Band 2: EKS cluster (private subnets)

A large box "Amazon EKS (managed node group, IMDSv2, KMS-encrypted Secrets)" containing:

| Id | Box | Sub-label |
|---|---|---|
| K1 | Namespace per project | 15 namespaces: llm-gateway, fraud-decisioning, model-serving, llm-eval-harness, docqa, mcp-tool-server, order-saga, streaming-rag-service, vector-search-engine, graphrag-knowledge-assistant, incident-response-agents, realtime-embedding-pipeline, llm-guardrail-proxy, text-to-sql-analytics, customer-support-agents |
| K2 | App pods | API and worker Deployments, HPA, PDB; service account = project slug |
| K3 | External Secrets Operator | SecretStore per namespace |
| K4 | Kubernetes Secret | <project>-secrets: DATABASE_URL, REDIS_URL, KAFKA_* |
| K5 | db-bootstrap Job | namespace platform-bootstrap; creates roles, databases, CREATE EXTENSION vector |
| K6 | Sign-in gateway | in the project's namespace; for order-saga-ai; sessions in Redis |
| K7 | Keycloak | namespace identity (enable_sign_in); one for all projects, reads its KC_* settings from a Secret of its own |

Draw K1 as a container around K2 and K4, with "x15" in its corner.

## Band 3: Managed data services (isolated database subnets and private subnets)

| Id | Box | Sub-label |
|---|---|---|
| D1 | Amazon RDS for PostgreSQL 16 | pgvector, one database and role per project, TLS forced, Multi-AZ option, KMS |
| D2 | Amazon ElastiCache (Redis OSS or Valkey) | TLS + AUTH token, database index per project, replica option |
| D3 | Amazon MSK | 3 brokers (one per AZ), SASL/SCRAM or IAM over TLS, KMS |
| D4 | Security groups | ingress only from the EKS cluster security group |

Draw D4 as a thin bar along the bottom edge of band 3.

## Band 4: Identity, secrets and registry

| Id | Box | Sub-label |
|---|---|---|
| S1 | IAM OIDC provider + IRSA roles | one role per project, trusted for system:serviceaccount:<ns>:<slug>, and one for identity:identity-secrets |
| S2 | AWS Secrets Manager | <prefix>-<env>/<slug>/runtime, bootstrap secret, AmazonMSK_ SCRAM secrets, keycloak/runtime |
| S3 | AWS KMS | customer managed key, rotation on |
| S4 | Amazon ECR | an API and a web UI repository per project, immutable tags, scan on push; sign-in-gateway and sign-in-keycloak |

## Band 5: LLM endpoint (optional)

| Id | Box | Sub-label |
|---|---|---|
| L1 | VPC interface endpoint | bedrock-runtime, private DNS |
| L2 | Amazon Bedrock | approved model IDs only (enable_bedrock) |

## Arrows

| From | To | Style | Label |
|---|---|---|---|
| U1 | I1 | solid | HTTPS |
| I1 | K2 | solid | other projects |
| I1 | K6 | solid | order-saga-ai |
| I1 | K7 | solid | sign-in page |
| K6 | K7 | both ways | sign-in |
| K6 | K2 | solid | signed token |
| K7 | D1 | solid | Keycloak's own database |
| U2 | S4 | dashed | docker push |
| U2 | K1 | dashed | kubectl apply -k |
| K2 | D1 | solid | 5432 TLS |
| K2 | D2 | solid | 6379 TLS |
| K2 | D3 | solid | 9096 SCRAM / 9098 IAM |
| K5 | D1 | solid | admin bootstrap |
| K3 | S1 | dashed | assume role (web identity) |
| K3 | S2 | dashed | read own secret |
| K3 | K4 | solid | sync |
| K4 | K2 | solid | envFrom |
| S3 | S2 | dashed | encrypts |
| S3 | D1 | dashed | encrypts |
| S4 | K2 | dashed | image pull |
| K2 | L1 | solid | InvokeModel (IRSA) |
| L1 | L2 | solid | private |
| D4 | D1 | dashed | network rule |
| D4 | D2 | dashed | network rule |
| D4 | D3 | dashed | network rule |
| K2 | I2 | solid | egress |

## Legend

Solid arrow: request or data flow. Dashed arrow: identity, secret or image flow. Grey box: optional
(band 5). Footnote: "Terraform: infra/terraform/aws. Rough dev cost about $723 per month at list price for all fifteen projects, about $418 with two nodes."
