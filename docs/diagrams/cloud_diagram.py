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
  key_dash="identity, secrets, images, encryption keys, network rules, deployment, and model calls when Bedrock is enabled",
  title="AWS deployment: EKS with RDS, ElastiCache and Amazon MSK",
  sub="infra/terraform/aws • VPC across three AZs • per project: a namespace, database, Redis index and Kafka user",
  ingress=("AWS Load Balancer",["public subnets; created by the AWS","Load Balancer Controller"]),
  ops=("Operators and CI",["terraform apply, kubectl","apply -k, docker push to ECR"]),
  egress=("NAT gateway",["egress for private nodes; one","per AZ when high_availability"]),
  cluster="Amazon EKS cluster (private subnets)",
  db=("RDS for PostgreSQL 16",["pgvector; a database and role","per project; TLS forced;","Multi-AZ option, KMS"]),
  redis=("ElastiCache (Redis OSS)",["TLS and AUTH token; a","database index per project;","replica option"]),
  kafka=("Amazon MSK",["3 brokers, one per AZ;","SASL/SCRAM over TLS;","KMS encryption"]),
  ports=("5432 TLS","6379 TLS","9096 SASL_SSL"),
  net="Security groups: only the EKS cluster security group reaches the data services",
  registry=("Amazon ECR",["an API and a web UI repository per","project, immutable tags, scan on push;","sign-in-gateway and sign-in-keycloak"]),
  identity=("IAM OIDC provider and IRSA",["one IAM role per project, trusted for","system:serviceaccount:<ns>:<slug>, and","one for identity:identity-secrets"]),
  secrets=("AWS Secrets Manager",["<prefix>-<env>/<slug>/runtime, the","bootstrap secret, MSK SCRAM secrets,","keycloak/runtime"]),
  other=("AWS KMS",["customer managed key with rotation;","encrypts RDS, MSK and the secrets"]),
  llm1=("VPC interface endpoint",["bedrock-runtime with private DNS"]),
  llm2=("Amazon Bedrock (optional)",["approved model IDs only (enable_bedrock); the","services call OpenAI or Anthropic today"]),
  overlay="k8s/overlays/aws",
  tests="terraform fmt, validate and test pass for this module (5 plan-only test runs); nothing was applied to a real account.",
  cost="Rough dev cost about $723 per month at list price for all fifteen projects, about $418 with two nodes (infra/README.md)."),
'azure':dict(
  key_gray="clients, operators, outbound, network rules, AKS identities, overlay, and the optional LLM path",
  key_dash="identity, secrets, images, network rules, deployment, and model calls when Azure OpenAI is enabled",
  title="Azure deployment: AKS with Flexible Server, Azure Cache and Event Hubs",
  sub="infra/terraform/azure • private networking • per project: a namespace, database, Redis index and Event Hubs namespace",
  ingress=("Azure Load Balancer",["Standard SKU; application routing","add-on (enable_app_routing)"]),
  ops=("Operators and CI",["terraform apply, kubectl with","kubelogin, docker push to ACR"]),
  egress=("AKS outbound",["through the cluster's Standard","load balancer and public IP"]),
  cluster="Azure Kubernetes Service (snet-aks)",
  db=("Flexible Server",["PostgreSQL 16 with VECTOR;","a database per project;","zone-redundant HA option"]),
  redis=("Azure Cache for Redis",["TLS on 6380 only; private","endpoint; a database index","per project"]),
  kafka=("Event Hubs (Kafka)",["one namespace per project;","SASL_SSL on 9093;","private endpoints"]),
  ports=("5432 TLS","6380 TLS","9093 SASL_SSL"),
  net="Private DNS zones and NSGs: only snet-aks reaches Postgres, Redis and Event Hubs",
  registry=("Azure Container Registry",["<acr>.azurecr.io/<slug> and <slug>-ui;","AcrPull for the kubelet identity;","sign-in-gateway and sign-in-keycloak"]),
  identity=("Microsoft Entra Workload ID",["a user-assigned identity and federated","credential per project (AKS OIDC issuer)","and for identity/identity-secrets"]),
  secrets=("Azure Key Vault",["RBAC mode, <slug>-runtime secrets, the","bootstrap secret, network firewall,","keycloak-runtime"]),
  other=("AKS identities",["control plane identity (Network Contributor","on snet-aks) and the kubelet identity"]),
  llm1=("Private endpoint",["privatelink.openai.azure.com"]),
  llm2=("Azure OpenAI (optional)",["Entra ID only (enable_azure_openai); the","services call OpenAI or Anthropic today"]),
  overlay="k8s/overlays/azure",
  tests="terraform fmt, validate and test pass for this module (7 plan-only test runs); nothing was applied to a real subscription.",
  cost="Rough dev cost about $1,080 per month at list price for all fifteen projects, about $730 with two nodes (infra/README.md)."),
'gcp':dict(
  key_gray="clients, operators, NAT, network, optional KMS key, overlay, and the optional LLM path",
  key_dash="identity, secrets, images, optional encryption keys, network rules, deployment, and model calls when Vertex AI is enabled",
  title="GCP deployment: GKE Autopilot with Cloud SQL, Memorystore and Managed Kafka",
  sub="infra/terraform/gcp • private VPC • per project: a namespace, database and role, Redis index, Kafka topics and a service account",
  ingress=("Cloud Load Balancing",["created by GKE Ingress"]),
  ops=("Operators and CI",["terraform apply, kubectl apply -k,","docker push to Artifact Registry"]),
  egress=("Cloud NAT",["egress for private nodes"]),
  cluster="GKE Autopilot cluster (private nodes)",
  db=("Cloud SQL",["PostgreSQL 16, private IP, TLS;","a database and role per","project; regional HA option"]),
  redis=("Memorystore",["Redis 7.2, AUTH and TLS on 6378;","a database index per project;","Standard HA option"]),
  kafka=("Managed Kafka",["Google Managed Service for","Apache Kafka; Private Service","Connect; SASL_SSL on 9092"]),
  ports=("5432 TLS","6378 TLS","9092 SASL_SSL"),
  net="Private services access: a peered, reserved /16 for Cloud SQL and Memorystore",
  registry=("Artifact Registry",["a Docker repository per project for the","API and UI images, immutable tags;","sign-in-gateway and sign-in-keycloak"]),
  identity=("GKE Workload Identity",["a Google service account per project;","workloadIdentityUser for <ns>/<slug>","and for identity/identity-secrets"]),
  secrets=("Secret Manager",["<prefix>-<env>-<slug>-runtime, the","bootstrap secret, keycloak-runtime;","access to its own only"]),
  other=("Cloud KMS (optional)",["kms_key_name for GKE secrets, Cloud SQL,","Memorystore, Kafka, registry, secrets"]),
  llm1=("Private Google Access",["Google APIs from private nodes"]),
  llm2=("Vertex AI (optional)",["roles/aiplatform.user (enable_vertex_ai); the","services call OpenAI or Anthropic today"]),
  overlay="k8s/overlays/gcp",
  tests="terraform fmt, validate and test pass for this module (4 plan-only test runs); nothing was applied to a real project.",
  cost="Rough dev cost about $893 per month at list price for all fifteen projects, about $568 with four (infra/README.md)."),
}

def widen(g,px):
    """Adds white space on the right, for the lines that run beside the panels."""
    im=Image.new('RGB',(g.img.width+px,g.img.height),'white'); im.paste(g.img,(0,0))
    g.img=im; g.d=ImageDraw.Draw(im)

def draw(cloud,out):
    c=CLOUDS[cloud]
    g=D(1800,1653,c['title'],c['sub'])
    def panel(x0,y0,x1,y1,label,i,right=False):
        g.d.rounded_rectangle((x0,y0,x1,y1),radius=12,fill=(249,250,251) if i%2==0 else (243,244,246))
        if label:
            tx=x1-14-g.d.textlength(label,font=_f(18,True)) if right else x0+14
            g.d.text((tx,y0+8),label,font=_f(18,True),fill=q)
    def small(xy,t,s=15): g.d.text(xy,t,font=_f(s),fill=q)
    panel(20,140,1780,300,"Users and ingress",0)
    panel(20,350,580,1170,"Identity, secrets and registry",0)
    panel(600,350,1780,830,c['cluster'],1,right=True)
    panel(600,890,1780,1170,None,1)
    panel(20,1220,1780,1412,"Deployment overlay and LLM endpoint",0)

    Y0,Y1=172,288
    g.box(40,Y0,440,Y1,"Clients and AI assistants",["HTTPS and MCP to each","project's API and web UI"],'gray')
    g.box(470,Y0,870,Y1,*c['ingress'],'blue')
    g.box(900,Y0,1330,Y1,*c['ops'],'gray')
    g.box(1360,Y0,1760,Y1,*c['egress'],'gray')
    g.arrow([(440,230),(468,230)])

    # cluster: the shared sign-in (enable_sign_in), the projects' pods, what gives them their secrets
    g.box(680,382,940,502,"Sign-in gateway",["for order-saga-ai;","sessions in Redis"],'teal')
    g.box(986,382,1240,502,"Keycloak",["namespace identity","(enable_sign_in)"],'teal')
    g.box(620,532,1240,652,"App pods: API, workers and web UI",["Deployments; service account = project slug;","nginx UI pod proxies /api/ to the API"],'teal',w=4)
    g.box(1300,382,1760,652,"Namespace per project",["15 namespaces, one per","project in Terraform, and","identity for the sign-in"],'teal')
    g.box(620,680,920,815,"External Secrets",["one SecretStore per","namespace"],'purp')
    g.box(950,680,1240,815,"Kubernetes Secret",["DATABASE_URL, REDIS_*,","KAFKA_* (envFrom); KC_*","for Keycloak"],'purp')
    g.box(1300,680,1760,815,"db-bootstrap Job",["platform-bootstrap namespace: roles,","grants, CREATE EXTENSION vector"],'teal')
    g.arrow([(650,288),(650,530)],"other projects",(660,316))
    g.arrow([(800,288),(800,380)],"order-saga-ai",(812,334))
    g.arrow([(850,288),(850,322),(1112,322),(1112,380)],"sign-in page",(1124,334))
    g.arrow([(942,442),(984,442)],both=True)
    g.arrow([(800,502),(800,530)],"signed token",(812,506))
    g.arrow([(1318,288),(1318,380)],"kubectl apply -k",(1330,332),dash=True)
    g.arrow([(920,745),(948,745)])
    g.arrow([(1080,680),(1080,654)],"envFrom",(1092,656))
    # outbound traffic of the pods
    g.arrow([(1240,562),(1280,562),(1280,322),(1560,322),(1560,290)],"egress",(1572,304))

    # data
    g.box(620,925,980,1060,*c['db'],'blue',w=4)
    g.box(1000,925,1360,1060,*c['redis'],'red',w=4)
    g.box(1380,925,1760,1060,*c['kafka'],'amber',w=4)
    g.box(620,1080,1760,1150,c['net'],[],'gray')
    # what the network rules guard; on Google Cloud Kafka has endpoints of its own instead of the peering
    for x in (800,1180) if cloud=='gcp' else (800,1180,1570): g.arrow([(x,1080),(x,1061)],dash=True)
    xs=(870,1180,1570)
    g.arrow([(1240,602),(1280,602),(1280,874),(xs[0],874),(xs[0],923)])
    g.arrow([(xs[1],874),(xs[1],923)])
    g.arrow([(1280,874),(xs[2],874),(xs[2],923)])
    for x,p in zip(xs,c['ports']): small((x+12,896),p,17)
    # Keycloak keeps its accounts in a database of its own
    g.arrow([(1240,470),(1260,470),(1260,858),(756,858),(756,923)]); small((768,896),"Keycloak",17)
    # the bootstrap Job runs psql against the database server
    g.arrow([(1420,815),(1420,842),(650,842),(650,923)]); small((662,896),"roles",17)

    # identity column, ordered so each box sits beside what uses it
    g.box(40,382,560,652,*c['registry'],'green')
    g.box(40,680,560,815,*c['identity'],'purp')
    g.box(40,840,560,975,*c['secrets'],'purp')
    g.box(40,1015,560,1135,*c['other'],'gray')
    g.arrow([(618,592),(562,592)],dash=True); small((566,562),"image")
    g.arrow([(620,725),(562,725)],dash=True); small((566,695),"token")
    g.arrow([(620,790),(590,790),(590,900),(562,900)],dash=True)
    if cloud=='azure':
        # the kubelet identity has AcrPull on the registry; the control plane identity runs the cluster
        g.arrow([(40,1070),(10,1070),(10,592),(38,592)],"AcrPull",(20,656),dash=True)
    else:
        g.arrow([(300,1015),(300,977)],"encrypts",(312,986),dash=True)
        g.arrow([(560,1040),(618,1040)],dash=True); small((563,1050),"encrypts",12)

    # overlay and LLM
    g.box(40,1250,560,1360,"Project overlay",[f"{c['overlay']}: images, identity, secrets"],'gray')
    g.box(620,1250,1100,1360,*c['llm1'],'gray')
    g.box(1140,1250,1760,1360,*c['llm2'],'gray')
    g.arrow([(1100,1305),(1138,1305)])

    g.foot(1428,"Solid arrow: request or data flow  •  Dashed arrow: identity, secret, image, network rule, deployment or optional flow  •  Gray boxes: optional or supporting",
           "App pods reach every data service over TLS; credentials come from the cloud secret store through External Secrets, never from the image",
           c['tests'],c['cost'])
    g.key([('gray',c['key_gray']),('blue',"load balancer and PostgreSQL"),
           ('teal',"what runs in the cluster"),('purp',"identity and secrets"),('green',"image registry"),('red',"Redis"),('amber',"Kafka"),('band',"group of related parts")],
          [('solid',"request or data flow"),('both',"sign-in"),('dash',c['key_dash'])])
    # the lines beside the panels, in added space on the right
    widen(g,60)
    g.arrow([(1570,874),(1802,874),(1802,1194),(860,1194),(860,1248)],"model calls, only when enabled",(872,1198),dash=True)
    g.arrow([(300,1360),(300,1380),(1830,1380),(1830,592),(1762,592)],"defines the namespace and what runs in it",(600,1386),dash=True)
    g.save(out)

if __name__=='__main__':
    draw(sys.argv[1],sys.argv[2])
