# Author: Animesh Kumar Dubey

"""Cloud deployment diagrams for infra/terraform/<cloud>.

Usage: python docs/diagrams/cloud_diagram.py aws|azure|gcp infra/docs/<cloud>.png
The boxes follow infra/docs/diagram-spec-<cloud>.md.
"""
import sys; from PIL import Image, ImageDraw; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
q=(75,85,99)

CLOUDS={
'aws':dict(
  key_gray="clients, operators, NAT, network rules, KMS key, overlay, and the optional LLM path",
  key_dash="identity, secrets, images, encryption keys, deployment, and model calls when Bedrock is enabled",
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
  key_gray="clients, operators, outbound, network rules, AKS identities, overlay, and the optional LLM path",
  key_dash="identity, secrets, images, deployment, and model calls when Azure OpenAI is enabled",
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
  key_gray="clients, operators, NAT, network, optional KMS key, overlay, and the optional LLM path",
  key_dash="identity, secrets, images, optional encryption keys, deployment, and model calls when Vertex AI is enabled",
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

def widen(g,px):
    """Adds white space on the right, for the lines that run beside the panels."""
    im=Image.new('RGB',(g.img.width+px,g.img.height),'white'); im.paste(g.img,(0,0))
    g.img=im; g.d=ImageDraw.Draw(im)

def draw(cloud,out):
    c=CLOUDS[cloud]
    g=D(1800,1503,c['title'],c['sub'])
    def panel(x0,y0,x1,y1,label,i,right=False):
        g.d.rounded_rectangle((x0,y0,x1,y1),radius=12,fill=(249,250,251) if i%2==0 else (243,244,246))
        if label:
            tx=x1-14-g.d.textlength(label,font=_f(18,True)) if right else x0+14
            g.d.text((tx,y0+8),label,font=_f(18,True),fill=q)
    def small(xy,t,s=15): g.d.text(xy,t,font=_f(s),fill=q)
    panel(20,140,1780,300,"Users and ingress",0)
    panel(20,350,580,1020,"Identity, secrets and registry",0)
    panel(600,350,1780,680,c['cluster'],1,right=True)
    panel(600,740,1780,1020,None,1)
    panel(20,1070,1780,1262,"Deployment overlay and LLM endpoint",0)

    Y0,Y1=172,288
    g.box(40,Y0,440,Y1,"Clients and AI assistants",["HTTPS and MCP to each","project's API and web UI"],'gray')
    g.box(470,Y0,870,Y1,*c['ingress'],'blue')
    g.box(900,Y0,1330,Y1,*c['ops'],'gray')
    g.box(1360,Y0,1760,Y1,*c['egress'],'gray')
    g.arrow([(440,230),(468,230)])

    # cluster
    g.box(620,382,1240,502,"App pods: API, workers and web UI",["Deployments; service account = project slug;","nginx UI pod proxies /api/ to the API"],'teal',w=4)
    g.box(1280,382,1760,502,"Namespace per project",["21 namespaces, one per","project overlay"],'teal')
    g.box(620,530,920,660,"External Secrets",["one SecretStore per","namespace"],'purp')
    g.box(950,530,1240,660,"Kubernetes Secret",["DATABASE_URL, REDIS_*,","KAFKA_* (envFrom)"],'purp')
    g.box(1280,530,1760,660,"db-bootstrap Job",["platform-bootstrap namespace: roles,","grants, CREATE EXTENSION vector"],'teal')
    g.arrow([(760,288),(760,380)],"ingress",(772,316))
    g.arrow([(1305,288),(1305,380)],"kubectl apply -k",(1317,332),dash=True)
    g.arrow([(920,595),(948,595)])
    g.arrow([(1080,530),(1080,504)],"envFrom",(1092,506))
    # outbound traffic of the pods
    g.arrow([(1240,412),(1260,412),(1260,322),(1560,322),(1560,290)],"egress",(1572,304))

    # data
    g.box(620,775,980,910,*c['db'],'blue',w=4)
    g.box(1000,775,1360,910,*c['redis'],'red',w=4)
    g.box(1380,775,1760,910,*c['kafka'],'amber',w=4)
    g.box(620,930,1760,1000,c['net'],[],'gray')
    xs=(870,1180,1570)
    g.arrow([(1240,452),(1260,452),(1260,722),(xs[0],722),(xs[0],773)])
    g.arrow([(xs[1],722),(xs[1],773)])
    g.arrow([(1260,722),(xs[2],722),(xs[2],773)])
    for x,p in zip(xs,c['ports']): small((x+12,746),p,17)
    # the bootstrap Job runs psql against the database server
    g.arrow([(1400,660),(1400,694),(690,694),(690,773)],"roles, grants",(702,744))

    # identity column, ordered so each box sits beside what uses it
    g.box(40,382,560,502,*c['registry'],'green')
    g.box(40,530,560,650,*c['identity'],'purp')
    g.box(40,680,560,800,*c['secrets'],'purp')
    g.box(40,850,560,975,*c['other'],'gray')
    g.arrow([(618,442),(562,442)],dash=True); small((566,412),"image")
    g.arrow([(620,575),(562,575)],dash=True); small((566,545),"token")
    g.arrow([(620,640),(590,640),(590,735),(562,735)],dash=True)
    if cloud=='azure':
        # the kubelet identity has AcrPull on the registry; the control plane identity runs the cluster
        g.arrow([(40,912),(10,912),(10,442),(38,442)],"AcrPull",(20,506),dash=True)
    else:
        g.arrow([(300,850),(300,802)],"encrypts",(312,815),dash=True)
        g.arrow([(560,880),(618,880)],dash=True); small((563,890),"encrypts",12)

    # overlay and LLM
    g.box(40,1100,560,1210,"Project overlay",[f"{c['overlay']}: images, identity, secrets"],'gray')
    g.box(620,1100,1100,1210,*c['llm1'],'gray')
    g.box(1140,1100,1760,1210,*c['llm2'],'gray')
    g.arrow([(1100,1155),(1138,1155)])

    g.foot(1278,"Solid arrow: request or data flow  •  Dashed arrow: identity, secret, image, deployment or optional flow  •  Gray boxes: optional or supporting",
           "App pods reach every data service over TLS; credentials come from the cloud secret store through External Secrets, never from the image",
           c['tests'],c['cost'])
    g.key([('gray',c['key_gray']),('blue',"load balancer and PostgreSQL"),
           ('teal',"what runs in the cluster"),('purp',"identity and secrets"),('green',"image registry"),('red',"Redis"),('amber',"Kafka"),('band',"group of related parts")],
          [('solid',"request or data flow"),('dash',c['key_dash'])])
    # the lines beside the panels, in added space on the right
    widen(g,60)
    g.arrow([(1570,722),(1802,722),(1802,1044),(860,1044),(860,1098)],"model calls, only when enabled",(872,1048),dash=True)
    g.arrow([(300,1210),(300,1230),(1830,1230),(1830,442),(1762,442)],"defines the namespace and what runs in it",(600,1236),dash=True)
    g.save(out)

if __name__=='__main__':
    draw(sys.argv[1],sys.argv[2])
