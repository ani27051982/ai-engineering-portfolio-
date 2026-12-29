# Diagram spec: Azure deployment

Specification for drawing `infra/terraform/azure` as one architecture diagram. Five horizontal bands, top to
bottom, each a full-width rounded rectangle with its title at the left edge. Boxes inside a band are laid out
left to right in the order listed. Solid arrows carry application traffic, dashed arrows carry identity,
secrets, image pulls or network rules. Arrow labels are short and sit at the arrow's midpoint.

Suggested canvas 1860 x 1825 px. Outer frame labelled "Azure subscription, resource group
rg-<prefix>-<env> (VNet 10.42.0.0/16)" around bands 2 to 5; band 1 sits above it.

## Band 1: Users and ingress

| Id | Box | Sub-label |
|---|---|---|
| U1 | Clients and AI assistants | HTTPS, MCP |
| U2 | Operators and CI | terraform, kubectl with kubelogin, docker push |
| I1 | Azure Load Balancer (Standard) | created by the Kubernetes ingress or Service |

## Band 2: AKS cluster (snet-aks)

A large box "AKS (Azure CNI Overlay + Cilium, Entra ID + Azure RBAC, Workload ID)" containing:

| Id | Box | Sub-label |
|---|---|---|
| K1 | Namespace per project | 15 namespaces, as in the project overlays |
| K2 | App pods | API and worker Deployments; service account = project slug; label azure.workload.identity/use |
| K3 | External Secrets Operator | SecretStore per namespace (azurekv, WorkloadIdentity) |
| K4 | Kubernetes Secret | <project>-secrets: DATABASE_URL, REDIS_URL, KAFKA_* |
| K5 | db-bootstrap Job | namespace platform-bootstrap; roles, grants, CREATE EXTENSION vector |
| K6 | Sign-in gateway | in the project's namespace; for order-saga-ai; sessions in Redis |
| K7 | Keycloak | namespace identity (enable_sign_in); one for all projects, reads its KC_* settings from a Secret of its own |

Draw K1 as a container around K2 and K4, with "x15" in its corner.

## Band 3: Managed data services (snet-postgres and snet-private-endpoints)

| Id | Box | Sub-label |
|---|---|---|
| D1 | Azure Database for PostgreSQL Flexible Server 16 | delegated subnet, private DNS zone, azure.extensions = VECTOR, one database per project, zone-redundant HA option |
| D2 | Azure Cache for Redis | TLS 6380 only, private endpoint, database index per project |
| D3 | Azure Event Hubs (Kafka endpoint) | one namespace per project, :9093 SASL_SSL, private endpoints |
| D4 | Private DNS zones + NSGs | postgres, privatelink.redis, privatelink.servicebus; only snet-aks admitted |

Draw D4 as a thin bar along the bottom edge of band 3.

## Band 4: Identity, secrets and registry

| Id | Box | Sub-label |
|---|---|---|
| S1 | Microsoft Entra Workload ID | user-assigned identity + federated credential per project (AKS OIDC issuer) and for identity/identity-secrets |
| S2 | Azure Key Vault | RBAC mode, <slug>-runtime secrets, platform-db-bootstrap, keycloak-runtime, firewall |
| S3 | Azure Container Registry | <acr>.azurecr.io/<slug> and <slug>-ui, AcrPull for the kubelet identity; sign-in-gateway and sign-in-keycloak |
| S4 | AKS identities | control plane identity (Network Contributor on snet-aks), kubelet identity |

## Band 5: LLM endpoint (optional)

| Id | Box | Sub-label |
|---|---|---|
| L1 | Private endpoint | privatelink.openai.azure.com |
| L2 | Azure OpenAI | Entra ID only (local auth off), deployments from azure_openai_deployments |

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
| U2 | S3 | dashed | docker push (AcrPush) |
| U2 | K1 | dashed | kubectl apply -k |
| U2 | S2 | dashed | terraform writes secrets |
| K2 | D1 | solid | 5432 TLS |
| K2 | D2 | solid | 6380 TLS |
| K2 | D3 | solid | 9093 SASL_SSL |
| K5 | D1 | solid | admin bootstrap |
| K3 | S1 | dashed | token exchange |
| K3 | S2 | dashed | read own secret |
| K3 | K4 | solid | sync |
| K4 | K2 | solid | envFrom |
| S3 | K2 | dashed | image pull |
| S4 | S3 | dashed | AcrPull |
| K2 | L1 | solid | chat and embeddings (Entra token) |
| L1 | L2 | solid | private |
| D4 | D1 | dashed | network rule |
| D4 | D2 | dashed | network rule |
| D4 | D3 | dashed | network rule |

## Legend

Solid arrow: request or data flow. Dashed arrow: identity, secret or image flow. Grey box: optional
(band 5). Footnote: "Terraform: infra/terraform/azure. Rough dev cost about $1,080 per month at list price for all fifteen projects, about $730 with two nodes."
