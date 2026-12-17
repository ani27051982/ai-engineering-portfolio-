# Author: Animesh Kumar Dubey

"""Cloud deployment diagrams for infra/terraform/<cloud>.

Usage: python docs/diagrams/cloud_diagram.py aws|azure|gcp infra/docs/<cloud>.png
The boxes follow infra/docs/diagram-spec-<cloud>.md.
"""
import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
q=(75,85,99)

CLOUDS={
'aws':dict(
  title="AWS deployment: EKS with RDS, ElastiCache and Amazon MSK",
  sub="infra/terraform/aws • VPC across three AZs • per project: a namespace, database, Redis index and Kafka user",
  ingress=("AWS Load Balancer",["public subnets; created by the","Kubernetes ingress or Service"]),
  ops=("Operators and CI",["terraform apply, kubectl","apply -k, docker push to ECR"]),
  egress=("NAT gateway",["egress for private nodes; one","per AZ when high_availability"]),
  cluster="Amazon EKS cluster (private subnets)",
  db=("RDS for PostgreSQL 16",["pgvector; a database and role","per project; TLS forced;","Multi-AZ option, KMS"]),
  redis=("ElastiCache (Redis OSS)",["TLS and AUTH token; a","database index per project;","replica option"]),
  kafka=("Amazon MSK",["3 brokers, one per AZ;","SASL/SCRAM over TLS;","KMS encryption"]),
  ports=("5432 TLS","6379 TLS","9096 SASL_SSL"),
  net="Security groups: only the EKS cluster security group reaches the data services",
  registry=("Amazon ECR",["an API and a web UI repository per","project, immutable tags, scan on push"]),
  identity=("IAM OIDC provider and IRSA",["one IAM role per project, trusted for","system:serviceaccount:<ns>:<slug>"]),
  secrets=("AWS Secrets Manager",["<prefix>-<env>/<slug>/runtime, the","bootstrap secret, MSK SCRAM secrets"]),
  other=("AWS KMS",["customer managed key with rotation;","encrypts RDS, MSK and the secrets"]),
  llm1=("VPC interface endpoint",["bedrock-runtime with private DNS"]),
  llm2=("Amazon Bedrock (optional)",["approved model IDs only (enable_bedrock); the","services call OpenAI or Anthropic today"]),
  overlay="k8s/overlays/aws",
  tests="terraform fmt, validate and test pass for this module (3 plan-only test runs); nothing was applied to a real account.",
  cost="Rough dev cost about $420 to $480 per month at list price (infra/README.md). Placeholders in the overlays come from terraform output."),
'azure':dict(
  title="Azure deployment: AKS with Flexible Server, Azure Cache and Event Hubs",
  sub="infra/terraform/azure • private networking • per project: a namespace, database, Redis index and Event Hubs namespace",
  ingress=("Azure Load Balancer",["Standard SKU; created by the","Kubernetes ingress or Service"]),
  ops=("Operators and CI",["terraform apply, kubectl with","kubelogin, docker push to ACR"]),
  egress=("AKS outbound",["through the cluster's Standard","load balancer and public IP"]),
  cluster="Azure Kubernetes Service (snet-aks)",
  db=("Flexible Server",["PostgreSQL 16 with VECTOR;","a database per project;","zone-redundant HA option"]),
  redis=("Azure Cache for Redis",["TLS on 6380 only; private","endpoint; a database index","per project"]),
  kafka=("Event Hubs (Kafka)",["one namespace per project;","SASL_SSL on 9093;","private endpoints"]),
  ports=("5432 TLS","6380 TLS","9093 SASL_SSL"),
  net="Private DNS zones and NSGs: only snet-aks reaches Postgres, Redis and Event Hubs",
  registry=("Azure Container Registry",["<acr>.azurecr.io/<slug> and <slug>-ui;","AcrPull for the kubelet identity"]),
  identity=("Microsoft Entra Workload ID",["a user-assigned identity and federated","credential per project (AKS OIDC issuer)"]),
  secrets=("Azure Key Vault",["RBAC mode, <slug>-runtime secrets, the","bootstrap secret, network firewall"]),
  other=("AKS identities",["control plane identity (Network Contributor","on snet-aks) and the kubelet identity"]),
  llm1=("Private endpoint",["privatelink.openai.azure.com"]),
  llm2=("Azure OpenAI (optional)",["Entra ID only, local auth off; deployments","from azure_openai_deployments"]),
  overlay="k8s/overlays/azure",
  tests="terraform fmt, validate and test pass for this module (3 plan-only test runs); nothing was applied to a real subscription.",
  cost="Rough dev cost about $730 to $800 per month at list price, mostly one Event Hubs namespace per project (infra/README.md)."),
'gcp':dict(
  title="GCP deployment: GKE Autopilot with Cloud SQL, Memorystore and Managed Kafka",
  sub="infra/terraform/gcp • private VPC • per project: a namespace, database and user, Redis index, Kafka topics and a service account",
  ingress=("Cloud Load Balancing",["created by GKE Ingress","or Gateway"]),
  ops=("Operators and CI",["terraform apply, kubectl apply -k,","docker push to Artifact Registry"]),
  egress=("Cloud NAT",["egress for private nodes"]),
  cluster="GKE Autopilot cluster (private nodes)",
  db=("Cloud SQL",["PostgreSQL 16, private IP, TLS;","a database and user per","project; regional HA option"]),
  redis=("Memorystore",["Redis 7.2, AUTH and TLS on 6378;","a database index per project;","Standard HA option"]),
  kafka=("Managed Kafka",["Google Managed Service for","Apache Kafka; Private Service","Connect; SASL_SSL on 9092"]),
  ports=("5432 TLS","6378 TLS","9092 SASL_SSL"),
  net="Private services access: a peered, reserved /16 for Cloud SQL and Memorystore",
  registry=("Artifact Registry",["a Docker repository per project for the","API and UI images, immutable tags"]),
  identity=("GKE Workload Identity",["a Google service account per project;","workloadIdentityUser for <ns>/<slug>"]),
  secrets=("Secret Manager",["<prefix>-<env>-<slug>-runtime and the","bootstrap secret; access to its own only"]),
  other=("Cloud KMS (optional)",["kms_key_name for GKE secrets, Cloud SQL,","Memorystore, Kafka, registry, secrets"]),
  llm1=("Private Google Access",["Google APIs from private nodes"]),
  llm2=("Vertex AI (optional)",["Gemini and partner models with","roles/aiplatform.user per project"]),
  overlay="k8s/overlays/gcp",
  tests="terraform fmt, validate and test pass for this module (2 plan-only test runs); nothing was applied to a real project.",
  cost="Rough dev cost about $650 to $780 per month at list price (infra/README.md)."),
}

def draw(cloud,out):
    c=CLOUDS[cloud]
    g=D(1800,1375,c['title'],c['sub'])
    def panel(x0,y0,x1,y1,label,i,right=False):
        g.d.rounded_rectangle((x0,y0,x1,y1),radius=12,fill=(249,250,251) if i%2==0 else (243,244,246))
        if label:
            tx=x1-14-g.d.textlength(label,font=_f(18,True)) if right else x0+14
            g.d.text((tx,y0+8),label,font=_f(18,True),fill=q)
    panel(20,140,1780,300,"Users and ingress",0)
    panel(20,320,580,950,"Identity, secrets and registry",0)
    panel(600,320,1780,650,c['cluster'],1,right=True)
    panel(600,670,1780,950,None,1)
    panel(20,970,1780,1125,"Deployment overlay and LLM endpoint",0)

    Y0,Y1=172,288
    g.box(40,Y0,440,Y1,"Clients and AI assistants",["HTTPS and MCP to each","project's API and web UI"],'gray')
    g.box(470,Y0,870,Y1,*c['ingress'],'blue')
    g.box(900,Y0,1330,Y1,*c['ops'],'gray')
    g.box(1360,Y0,1760,Y1,*c['egress'],'gray')
    g.arrow([(440,230),(468,230)])

    # cluster
    g.box(620,352,1240,472,"App pods: API, workers and web UI",["Deployments; service account = project slug;","nginx UI pod proxies /api/ to the API"],'teal',w=4)
    g.box(1280,352,1760,472,"Namespace per project",["15 namespaces, one per","project overlay"],'teal')
    g.box(620,500,920,630,"External Secrets",["one SecretStore per","namespace"],'purp')
    g.box(950,500,1240,630,"Kubernetes Secret",["DATABASE_URL, REDIS_*,","KAFKA_* (envFrom)"],'purp')
    g.box(1280,500,1760,630,"db-bootstrap Job",["platform-bootstrap namespace: roles,","grants, CREATE EXTENSION vector"],'teal')
    g.arrow([(760,288),(760,350)],"ingress",(772,302))
    g.arrow([(1305,288),(1305,350)],"kubectl apply -k",(1317,302),dash=True)
    g.arrow([(920,565),(948,565)])
    g.arrow([(1080,500),(1080,474)],"envFrom",(1092,476))

    # data
    xs=(800,1180,1570)
    g.box(620,705,980,840,*c['db'],'blue',w=4)
    g.box(1000,705,1360,840,*c['redis'],'red',w=4)
    g.box(1380,705,1760,840,*c['kafka'],'amber',w=4)
    g.box(620,860,1760,930,c['net'],[],'gray')
    g.arrow([(1240,412),(1260,412),(1260,660)])
    g.d.line([(xs[0],660),(xs[2],660)],fill=(120,130,145),width=4)
    for x,p in zip(xs,c['ports']):
        g.arrow([(x,660),(x,703)])
        g.d.text((x+12,672),p,font=_f(17),fill=q)

    # identity column, ordered so each box sits beside what uses it
    g.box(40,352,560,472,*c['registry'],'green')
    g.box(40,500,560,620,*c['identity'],'purp')
    g.box(40,650,560,770,*c['secrets'],'purp')
    g.box(40,800,560,925,*c['other'],'gray')
    g.arrow([(618,412),(562,412)],dash=True); g.d.text((566,382),"image",font=_f(15),fill=q)
    g.arrow([(620,545),(562,545)],dash=True); g.d.text((566,515),"token",font=_f(15),fill=q)
    g.arrow([(620,610),(590,610),(590,705),(562,705)],dash=True)

    # overlay and LLM
    g.box(40,1000,560,1110,"Project overlay",[f"{c['overlay']}: images, identity, secrets"],'gray')
    g.box(620,1000,1100,1110,*c['llm1'],'gray')
    g.box(1140,1000,1760,1110,*c['llm2'],'gray')
    g.arrow([(1100,1055),(1138,1055)])

    g.foot(1145,"Solid arrow: request or data flow  •  Dashed arrow: identity, secret or image flow  •  Gray boxes: optional or supporting",
           "App pods reach every data service over TLS; credentials come from the cloud secret store through External Secrets, never from the image",
           c['tests'],c['cost'])
    g.save(out)

if __name__=='__main__':
    draw(sys.argv[1],sys.argv[2])
