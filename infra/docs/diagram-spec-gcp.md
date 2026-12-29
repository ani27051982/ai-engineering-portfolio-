# Diagram spec: Google Cloud deployment

Specification for drawing `infra/terraform/gcp` as one architecture diagram. Five horizontal bands, top to
bottom, each a full-width rounded rectangle with its title at the left edge. Boxes inside a band are laid out
left to right in the order listed. Solid arrows carry application traffic, dashed arrows carry identity,
secrets, image pulls or network rules. Arrow labels are short and sit at the arrow's midpoint.

Suggested canvas 1860 x 1825 px. Outer frame labelled "Google Cloud project, region (VPC with
private services access)" around bands 2 to 5; band 1 sits above it.

## Band 1: Users and ingress

| Id | Box | Sub-label |
|---|---|---|
| U1 | Clients and AI assistants | HTTPS, MCP |
| U2 | Operators and CI | terraform, kubectl, docker push |
| I1 | Cloud Load Balancing | created by GKE Ingress or Gateway |
| I2 | Cloud NAT | egress for private nodes |

## Band 2: GKE Autopilot cluster (private nodes)

A large box "GKE Autopilot, regional (Workload Identity, Shielded nodes)" containing:

| Id | Box | Sub-label |
|---|---|---|
| K1 | Namespace per project | 15 namespaces, as in the project overlays |
| K2 | App pods | API and worker Deployments; service account = project slug |
| K3 | External Secrets Operator | SecretStore per namespace (gcpsm, workloadIdentity) |
| K4 | Kubernetes Secret | <project>-secrets: DATABASE_URL, REDIS_URL, REDIS_CA_CERT, KAFKA_* |
| K5 | db-bootstrap Job | namespace platform-bootstrap; roles, grants, CREATE EXTENSION vector |
| K6 | Sign-in gateway | in the project's namespace; for order-saga-ai; sessions in Redis |
| K7 | Keycloak | namespace identity (enable_sign_in); one for all projects, reads its KC_* settings from a Secret of its own |

Draw K1 as a container around K2 and K4, with "x15" in its corner.

## Band 3: Managed data services

| Id | Box | Sub-label |
|---|---|---|
| D1 | Cloud SQL for PostgreSQL 16 | private IP only, ENCRYPTED_ONLY, one database and role per project, regional HA option |
| D2 | Memorystore for Redis 7.2 | AUTH + TLS (port 6378), database index per project, Standard HA option |
| D3 | Managed Service for Apache Kafka | 3 vCPU, Private Service Connect endpoints in the cluster subnet, SASL_SSL with Google identity |
| D4 | Private services access | servicenetworking peering, reserved /16 |

Draw D4 as a thin bar along the bottom edge of band 3 under D1 and D2 only.

## Band 4: Identity, secrets and registry

| Id | Box | Sub-label |
|---|---|---|
| S1 | GKE Workload Identity | Google service account per project, roles/iam.workloadIdentityUser for <ns>/<slug>, and one for identity/identity-secrets |
| S2 | Secret Manager | <prefix>-<env>-<slug>-runtime, bootstrap secret, keycloak-runtime; accessor on own secret only |
| S3 | Artifact Registry | one Docker repository per project, immutable tags, cleanup policies; sign-in-gateway and sign-in-keycloak |
| S4 | Cloud KMS (optional) | kms_key_name for GKE secrets, Cloud SQL, Memorystore, Kafka, registry, secrets |

## Band 5: LLM endpoint (optional)

| Id | Box | Sub-label |
|---|---|---|
| L1 | Private Google Access | Google APIs from private nodes without public IPs |
| L2 | Vertex AI | Gemini and partner models (roles/aiplatform.user per project) |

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
| U2 | S3 | dashed | docker push |
| U2 | K1 | dashed | kubectl apply -k |
| K2 | D1 | solid | 5432 TLS |
| K2 | D2 | solid | 6378 TLS |
| K2 | D3 | solid | 9092 SASL_SSL |
| K5 | D1 | solid | admin bootstrap |
| K3 | S1 | dashed | impersonate GSA |
| K3 | S2 | dashed | read own secret |
| K3 | K4 | solid | sync |
| K4 | K2 | solid | envFrom |
| S3 | K2 | dashed | image pull (node service account) |
| S4 | S2 | dashed | encrypts (optional) |
| K2 | L1 | solid | generateContent, embeddings |
| L1 | L2 | solid | private |
| D4 | D1 | dashed | network rule |
| D4 | D2 | dashed | network rule |
| K2 | I2 | solid | egress |

## Legend

Solid arrow: request or data flow. Dashed arrow: identity, secret or image flow. Grey box: optional
(band 5 and S4). Footnote: "Terraform: infra/terraform/gcp. Rough dev cost about $893 per month at list
price for all fifteen projects, about $568 with four."
