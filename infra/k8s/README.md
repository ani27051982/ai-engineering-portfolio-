# Kubernetes manifests for the cloud platform

Two kustomize packages that sit between the Terraform in `infra/terraform` and the projects' own manifests.
Both need [External Secrets Operator](https://external-secrets.io) (API `external-secrets.io/v1`) installed
in the cluster:

```bash
helm repo add external-secrets https://charts.external-secrets.io
helm upgrade --install external-secrets external-secrets/external-secrets \
  --namespace external-secrets --create-namespace
```

Each package has a cloud-neutral `base/` and one overlay per cloud. The overlays contain example values
(account `111122223333`, all-zero GUIDs, `example-project`, the `aiport-dev` names); replace them with the
Terraform outputs named in each `kustomization.yaml` before applying. Every overlay renders with
`kubectl kustomize`, which CI checks.

## db-bootstrap

```
db-bootstrap/
  base/         Namespace platform-bootstrap (Pod Security "restricted"), ServiceAccount db-bootstrap,
                ExternalSecret, Job, and bootstrap.sh in a generated ConfigMap
  overlays/aws | azure | gcp
                SecretStore for the cloud's secret service, identity annotation on the service account,
                remote secret name
  test/         bootstrap_test.sh: runs bootstrap.sh against a throwaway PostgreSQL 16 and checks who can open
                which database (the infra-terraform workflow runs it)
```

Terraform writes a bootstrap secret holding the admin connection (`PGHOST`, `PGPORT`, `PGUSER`,
`PGPASSWORD`, `PGDATABASE`, `PGSSLMODE`), one line per project and, with `enable_sign_in`, one for Keycloak
(`PROJECTS`: database, role, password) and
`CREATE_DATABASES`. External Secrets Operator syncs it into the Secret `db-bootstrap`, authenticating as the
`db-bootstrap` service account, which Terraform bound to an identity that can read that one secret. The Job
pod has no cloud identity and no service account token.

For each project the Job, using `psql` from `postgres:16-alpine`:

1. creates the login role if it is missing, and otherwise sets its password to the one in the secret; a role that the
   admin may not change, such as one that the Cloud SQL API made for an earlier version, is left alone with a warning;
2. on RDS (`CREATE_DATABASES=true`), grants the admin membership in the role (PostgreSQL 16 requires it for
   `CREATE DATABASE ... OWNER`) and creates the database owned by the role; on Azure and Google Cloud the
   database already exists because Terraform created it, and a missing database is an error;
3. grants the role all privileges on its database and revokes `CONNECT` and `TEMPORARY` from `PUBLIC`, so
   other projects' roles cannot connect;
4. connects to the database, runs `CREATE EXTENSION IF NOT EXISTS vector` (on managed PostgreSQL this needs
   the admin's `rds_superuser`, `azure_pg_admin` or `cloudsqlsuperuser` membership; on Azure the extension
   must also be allow-listed, which Terraform does) and grants the role `USAGE` and `CREATE` on `public`.

The project roles get no other membership: on Google Cloud they are deliberately not made through the Cloud SQL
API, which would put them into `cloudsqlsuperuser`, the owner of every database.

Every step is idempotent, so the Job is safe to re-run after each `terraform apply`, and it must be re-run
when a project or the sign-in is added or a database password is replaced. The ExternalSecret copies the cloud's secret only once
an hour, so a new Job alone would still see the old `PROJECTS` list; delete the copy with the Job and let `apply`
make both again:

```bash
kubectl -n platform-bootstrap delete externalsecret,secret,job db-bootstrap --ignore-not-found
kubectl apply -k infra/k8s/db-bootstrap/overlays/aws
kubectl -n platform-bootstrap wait --for=condition=complete job/db-bootstrap --timeout=10m
kubectl -n platform-bootstrap logs job/db-bootstrap
```

The SQL was exercised on PostgreSQL 16 with pgvector 0.6 with a non-superuser admin holding `CREATEROLE`
and `CREATEDB` (as on RDS), with databases created beforehand by the admin (as on Azure) or owned by a role the
admin is a member of (as on Google Cloud), twice in a row for idempotency and with a changed password, and with a
missing database, and with a role that the admin may not change; the project roles could then create `vector` columns in their own database and were refused
`CONNECT` to other projects' databases. `test/bootstrap_test.sh` repeats this, except for the missing database:

```bash
PGHOST=localhost PGUSER=postgres PGPASSWORD=... sh infra/k8s/db-bootstrap/test/bootstrap_test.sh
```

### The reader login of text-to-sql-analytics

That project runs generated SQL as a second login, `texttosql_reader`, which may read its warehouse and nothing
else. Neither Terraform nor the Job makes it. After the bootstrap an administrator connects as `platform_admin` to
the project's database (from inside the network, with the values of the bootstrap secret) and runs once:

```sql
CREATE ROLE texttosql_reader LOGIN PASSWORD '<reader password>';   -- ALTER ROLE if it exists
GRANT CONNECT ON DATABASE text_to_sql_analytics TO texttosql_reader;
```

and adds `WAREHOUSE_DATABASE_URL`, the project's `DATABASE_URL` with that user and password, to the project's
operator-managed secret, before the project's `sql-warehouse-load` Job runs. The Job grants the login its `SELECT`
rights. `GRANT CONNECT` is needed because the bootstrap took it from `PUBLIC`.

## external-secrets

```
external-secrets/
  base/         ServiceAccount doc-qa-citations and ExternalSecret docqa-runtime in namespace docqa
  overlays/aws | azure | gcp
                SecretStore, identity annotation, remote secret name
```

A worked example of what each project's `k8s/overlays/<cloud>` contains: the project's service account,
annotated with the identity from `terraform output workloads`, a namespaced SecretStore that reaches the
cloud's secret service through that service account, and an ExternalSecret that extracts the JSON runtime
secret into the Kubernetes Secret the project's Deployments already read with `envFrom` (`docqa-secrets`
here). The resulting Secret carries `DATABASE_URL`, `REDIS_URL` and the `KAFKA_*` settings.

| Cloud | SecretStore provider | Service account annotation |
|---|---|---|
| AWS | `aws` with `service: SecretsManager` and `auth.jwt.serviceAccountRef` (IRSA) | `eks.amazonaws.com/role-arn` |
| Azure | `azurekv` with `authType: WorkloadIdentity` and `serviceAccountRef` | `azure.workload.identity/client-id`, `azure.workload.identity/tenant-id` |
| Google Cloud | `gcpsm` with `auth.workloadIdentity` (cluster name and location) | `iam.gke.io/gcp-service-account` |

Application keys that Terraform does not manage (a project's own API keys, provider API keys) belong in a
second secret created by operators and merged in with a second `dataFrom` entry, as the comment in
`base/externalsecret.yaml` shows.
