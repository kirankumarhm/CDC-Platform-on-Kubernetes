# Step-by-Step Production Guide: Debezium Platform 3.8 on Hardened Kubernetes

> **Specification:** [REQUIREMENTS.md](./REQUIREMENTS.md)  
> **Keycloak IAM Guide:** [KEYCLOAK.md](./KEYCLOAK.md) *(Realms, Clients, Scopes, Roles, Groups, RBAC, PKCE/JWT & HA)*  
> **Reference Docs:** [Debezium Platform 3.8](https://debezium.io/documentation/reference/3.8/operations/debezium-platform.html)  
> **Target Local Cluster:** `<kubernetes-dir>` (`local-k8s`, kubectl context `kind-local-k8s`)  
> **Verified Live:** `cert-manager` CA + automated TLS (`Verify return code: 0`), HashiCorp Vault KV v2 + ESO `v1` (`9/9 SecretSynced`), **Keycloak 26** OIDC + `oauth2-proxy` PKCE `S256` protecting Stage UI & `/api`, `@sha256` image digest pinning, `conductor.otel.enabled: false`, all 15 `cdc-platform` pods + add-ons `Running`, and zero plaintext `.env` credential files on disk. *(Prometheus/Alertmanager/Grafana omitted locally by choice.)*

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Part 1: Bring Up Hardened Kubernetes & Security Foundation](#part-1-bring-up-hardened-kubernetes--security-foundation)
  - [1.1 Cluster Stack & Prerequisites](#11-cluster-stack--prerequisites)
  - [1.2 Namespaces & ServiceAccounts (`base/namespace/namespace.yaml`)](#12-namespaces--serviceaccounts-basenamespacenamespaceyaml)
  - [1.3 Secrets & TLS PKI (`scripts/generate-secrets.sh`)](#13-secrets--tls-pki-scriptsgenerate-secretssh)
  - [1.4 Retrieving Credentials (Kubernetes Secrets Only)](#14-retrieving-credentials-kubernetes-secrets-only)
  - [1.5 Cilium Gateway API (`base/gateway/gateway.yaml`)](#15-cilium-gateway-api-basegatewaygatewayyaml)
  - [1.6 Zero-Trust Network Policies (`base/network-policies/network-policies.yaml`)](#16-zero-trust-network-policies-basenetwork-policiesnetwork-policiesyaml)
- [Part 2: Bring Up the Debezium Ecosystem](#part-2-bring-up-the-debezium-ecosystem)
  - [2.1 Strimzi Operator & KRaft Kafka (`base/kafka/kafka-cluster.yaml`)](#21-strimzi-operator--kraft-kafka-basekafkakafka-clusteryaml)
  - [2.2 Least-Privilege Kafka Users & ACLs (`base/kafka/kafka-users.yaml`)](#22-least-privilege-kafka-users--acls-basekafkakafka-usersyaml)
  - [2.3 Declarative Kafka Topics & DLQs (`base/kafka/kafka-topics.yaml`)](#23-declarative-kafka-topics--dlqs-basekafkakafka-topicsyaml)
  - [2.4 Conductor Metadata Database (`base/platform/platform-postgres.yaml`)](#24-conductor-metadata-database-baseplatformplatform-postgresyaml)
  - [2.5 Debezium Platform 3.8 Helm Values (`base/platform/values.yaml`)](#25-debezium-platform-38-helm-values-baseplatformvaluesyaml)
  - [2.6 Kafbat Kafka UI (`base/kafka-ui/deployment.yaml`)](#26-kafbat-kafka-ui-basekafka-uideploymentyaml)
  - [2.7 Custom Kafka Connect Image (`base/kafka-connect/Dockerfile`)](#27-custom-kafka-connect-image-basekafka-connectdockerfile)
  - [2.8 Strimzi Kafka Connect Cluster (`base/kafka-connect/kafka-connect.yaml`)](#28-strimzi-kafka-connect-cluster-basekafka-connectkafka-connectyaml)
  - [2.9 OpenTelemetry Collector (`base/observability/otel-collector.yaml`)](#29-opentelemetry-collector-baseobservabilityotel-collectoryaml)
  - [2.10 How Security Is Handled Across the Ecosystem](#210-how-security-is-handled-across-the-ecosystem)
  - [2.11 How to Auto-Scale the Debezium Ecosystem (KEDA, Cruise Control, HPA)](#211-how-to-auto-scale-the-debezium-ecosystem-keda-cruise-control-hpa)
- [Part 3: Bring Up the Source (PostgreSQL 17 + DebeziumServer)](#part-3-bring-up-the-source-postgresql-17--debeziumserver)
  - [3.1 Source Schema & Logical Replication Init (`base/postgres/init.sql`)](#31-source-schema--logical-replication-init-basepostgresinitsql)
  - [3.2 Hardened Source PostgreSQL (`base/postgres/postgres.yaml`)](#32-hardened-source-postgresql-basepostgrespostgresyaml)
  - [3.3 CDC Source Pipeline (`base/pipelines/01-pg-source-debezium.yaml`)](#33-cdc-source-pipeline-basepipelines01-pg-source-debeziumyaml)
  - [3.4 Source Security Summary](#34-source-security-summary)
  - [3.5 Can / Should You Scale the Source?](#35-can--should-you-scale-the-source)
- [Part 4: Bring Up the Sinks (MongoDB 8.0 + Elasticsearch 8.17.4)](#part-4-bring-up-the-sinks-mongodb-80--elasticsearch-8174)
  - [4.1 MongoDB 8.0 Replica Set (`base/mongodb/mongodb.yaml`)](#41-mongodb-80-replica-set-basemongodbmongodbyaml)
  - [4.2 Pipeline 1 Sink Connector (`base/pipelines/02-mongo-sink-connector.yaml`)](#42-pipeline-1-sink-connector-basepipelines02-mongo-sink-connectoryaml)
  - [4.3 Elasticsearch 8.17.4 (`base/elasticsearch/elasticsearch.yaml`)](#43-elasticsearch-8174-baseelasticsearchelasticsearchyaml)
  - [4.4 Elasticsearch Index Templates (`index-template-*.json`)](#44-elasticsearch-index-templates-index-template-json)
  - [4.5 Pipeline 2 Sink Connectors & SMTs (`base/pipelines/03-es-sink-connector.yaml`)](#45-pipeline-2-sink-connectors--smts-basepipelines03-es-sink-connectoryaml)
  - [4.6 Sink Security Summary](#46-sink-security-summary)
  - [4.7 Can / Should You Scale the Sinks? (KEDA + Partitioning + DB Scaling)](#47-can--should-you-scale-the-sinks-keda--partitioning--db-scaling)
- [Part 5: Overlays, Scripts Line-by-Line, Verification & Host Access](#part-5-overlays-scripts-line-by-line-verification--host-access)
  - [5.1 Local Kind vs Production Overlays (`overlays/`)](#51-local-kind-vs-production-overlays-overlays)
  - [5.2 Line-by-Line Walkthrough of `scripts/deploy.sh`](#52-line-by-line-walkthrough-of-scriptsdeploysh)
  - [5.3 Line-by-Line Walkthrough of `scripts/generate-secrets.sh`](#53-line-by-line-walkthrough-of-scriptsgenerate-secretssh)
  - [5.4 Line-by-Line Walkthrough of `scripts/test-cdc-events.sh`](#54-line-by-line-walkthrough-of-scriptstest-cdc-eventssh)
  - [5.5 Full Deploy & End-to-End Test Commands](#55-full-deploy--end-to-end-test-commands)
  - [5.6 Host-Machine Access via `kubectl port-forward`](#56-host-machine-access-via-kubectl-port-forward)
  - [5.7 Debezium 3.8 & Strimzi 1.4.0 Gotchas (Verified Live)](#57-debezium-38--strimzi-140-gotchas-verified-live)
  - [5.8 Local Kind vs True Production Readiness Checklist](#58-local-kind-vs-true-production-readiness-checklist)
- [Part 6: Local Production-Hardening Add-Ons (TLS, Vault/ESO, OIDC, Digests)](#part-6-local-production-hardening-add-ons-tls-vaulteso-oidc-digests)
  - [6.1 Automated TLS with `cert-manager` (`base/cert-manager/`)](#61-automated-tls-with-cert-manager-basecert-manager)
  - [6.2 HashiCorp Vault + External Secrets Operator `v1` (`base/vault-eso/`)](#62-hashicorp-vault--external-secrets-operator-v1-basevault-eso)
  - [6.3 OIDC Authentication with Keycloak 26 + `oauth2-proxy` (`base/oidc/`)](#63-oidc-authentication-with-keycloak-26--oauth2-proxy-baseoidc)
  - [6.4 Immutable `@sha256` Digest Pinning & `conductor.otel.enabled: false`](#64-immutable-sha256-digest-pinning--conductorotelenabled-false)
  - [6.5 Restoring Source & Sink Pods](#65-restoring-source--sink-pods)
- [Part 7: Live UI Screenshots](#part-7-live-ui-screenshots)
  - [7.1 Debezium Platform Stage UI (`https://platform.debezium.local`)](#71-debezium-platform-stage-ui-httpsplatformdebeziumlocal)
  - [7.2 Kafbat Kafka UI (`https://kafka-ui.local`)](#72-kafbat-kafka-ui-httpskafka-uilocal)
  - [7.3 Debezium Stage UI — Transforms (`https://platform.debezium.local/transform`)](#73-debezium-stage-ui--transforms-httpsplatformdebeziumlocaltransform)
  - [7.4 Live Kubernetes Topology (`cdc-operators` & `cdc-platform`)](#74-live-kubernetes-topology-cdc-operators--cdc-platform)

---

## Architecture Overview

![Debezium Platform 3.8 CDC Architecture Overview](./docs/images/architecture-overview.jpg)

**Key architectural fact:** There is **only ONE Kafka cluster (`cdc-kafka`)**. Kafka Connect does **not** embed its own broker or topics—both `DebeziumServer` (`pg-source-cdc`) and `KafkaConnect` (`cdc-connect`) share `cdc-kafka`, and Kafka UI is simply a read-only viewer over `cdc-kafka` and `cdc-connect`.

| UI / Endpoint | URL | What It Shows |
| :--- | :--- | :--- |
| **Debezium Platform Stage UI** | `https://platform.debezium.local` | `pg-source-cdc` (`postgres-commerce` → `kafka-cdc-cluster`), live `RUNNING` status, live logs, and full 3.8.0.Final source/sink/transform catalog. |
| **Kafka UI (`kafbat/kafka-ui`)** | `https://kafka-ui.local` | Live Kafka topics (`before`, `after`, `source`, `op` under `cdc.pg.public.*`), DLQs, consumer lag, and all 3 `Kafka Connect` sink connectors. |

---

## Part 1: Bring Up Hardened Kubernetes & Security Foundation

### 1.1 Cluster Stack & Prerequisites

Your local Kind cluster in `<kubernetes-dir>` already enforces these baseline controls:

| Component | Version / Control | Why It Matters Here |
| :--- | :--- | :--- |
| **Cluster Name / Context** | `local-k8s` / `kind-local-k8s` (1 control-plane + 2 workers) | Always pass `local-k8s` as the Kind cluster name (not `kind-local`, which is the Kustomize overlay name). |
| **Kubernetes** | `v1.37.4` (control-plane), nodes `linux/arm64` | Uses modern non-deprecated APIs (`networking.k8s.io/v1`, `gateway.networking.k8s.io/v1`, `policy/v1`). |
| **CNI / Proxy** | **Cilium `1.20.6`** eBPF (`kubeProxyMode: none`) | Enforces both `NetworkPolicy` and `CiliumNetworkPolicy` in eBPF; zero `iptables` dependency. |
| **Ingress / L7** | **Gateway API `v1.6.3`** via Cilium (`hostNetwork` ports `80`/`443`) | **No `ingress-nginx`** (EOL March 2026). All UIs use Gateway API `HTTPRoute`. |
| **API / Kubelet Hardening** | Audit logging, **`aescbc` Secrets encryption at rest**, `readOnlyPort: 0`, `anonymous.enabled: false`, TLS 1.2+ | Kubernetes `Secret`s are encrypted at rest inside etcd. |
| **Storage** | `rancher/local-path-provisioner:v0.0.39` | Provisions `ReadWriteOnce` PVCs locally; swap for replicated CSI storage (EBS/PD/Longhorn) in cloud prod. |

> **Resource Requirement:** Allocate at least **12 GB RAM and 4–6 vCPUs** to your Docker/Kiri VM.

Start and verify the cluster, and add local DNS entries:

```bash
# 1. Start (if not running) and verify hardened cluster
<kubernetes-dir>/start-kubernetes.sh
<kubernetes-dir>/status-kubernetes.sh

# 2. Add host entries to /etc/hosts (once)
127.0.0.1 platform.debezium.local kafka-ui.local
```

---

### 1.2 Namespaces & ServiceAccounts (`base/namespace/namespace.yaml`)

File: [namespace.yaml](./base/namespace/namespace.yaml)

| Lines | Content | Meaning & Security Rationale |
| :--- | :--- | :--- |
| `1–13` | `Namespace/cdc-platform` + `pod-security.kubernetes.io/{enforce,audit,warn}: restricted` | Every pod created in `cdc-platform` is **rejected at admission** unless it sets `runAsNonRoot: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, and `seccompProfile: RuntimeDefault`. |
| `15–21` | `ServiceAccount/default` (`automountServiceAccountToken: false`) | Prevents pods using the default SA from accidentally receiving a mounted Kubernetes API bearer token (blocks lateral movement if a container is compromised). |
| `23–28` | `ServiceAccount/cdc-workload-sa` (`automountServiceAccountToken: false`) | Dedicated SA used by PostgreSQL, Platform DB, MongoDB, Elasticsearch, Kafka UI, and OTel Collector—none of which need to call the Kubernetes API. |
| `30–49` | `Namespace/cdc-operators` + `default` SA (`automountServiceAccountToken: false`) | Separates cluster-wide Strimzi operator control-plane pods from CDC data-plane workloads under the same PSS `restricted` enforcement. |

Apply:
```bash
kubectl apply -k base/namespace
```

---

### 1.3 Secrets & TLS PKI (`scripts/generate-secrets.sh`)

File: [generate-secrets.sh](./scripts/generate-secrets.sh)

| Section | What It Does | Security Rationale |
| :--- | :--- | :--- |
| `set -euo pipefail` | Abort immediately on error, unset variable, or failed pipe. | Prevents half-configured deployments with empty passwords. |
| `SECRETS_DIR` (`chmod 700`) | Stores only `.secrets/certs/` locally (git-ignored by [.gitignore](./.gitignore)). | Blocks other OS users from reading local CA files. |
| Idempotency Guard (`platform-db-secret`) | Skips regeneration if `platform-db-secret` already exists in `cdc-platform` (override only with `--rotate`). | Prevents re-runs from silently rotating passwords underneath initialized database PVCs. |
| `rand_pw()` (`openssl rand -base64 24`) | Generates unique 24-character random alphanumeric passwords per component. | Zero weak/default/shared passwords. |
| Root CA (`rsa:4096`, `sha256`, 365 days) | Creates internal CA `cdc-internal-ca` (`ca.key` + `ca.crt`). | All internal services trust one private CA instead of disabling TLS. |
| `gen_cert()` with SANs | Issues `rsa:2048` certs with `basicConstraints=CA:FALSE`, `extendedKeyUsage=serverAuth,clientAuth`, and explicit `subjectAltName` including **`DNS:localhost,IP:127.0.0.1`** on `gateway`, `source-postgres`, `mongodb`, and `elasticsearch`. | Allows strict TLS verification both in-cluster (`svc.cluster.local`) and over local `kubectl port-forward` (`https://localhost:9200` in DBINE/DBX). |
| `mongodb.pem` (`chmod 600`) | Concatenates cert + key as required by MongoDB `--tlsCertificateKeyFile`. | Satisfies MongoDB PEM formatting while restricting local permissions. |
| `keytool -importcert` (`truststore.p12`) | Builds a password-protected PKCS12 JVM truststore containing `ca.crt`. | Allows Kafka Connect's Elasticsearch Java client to validate our internal CA over HTTPS. |
| `MONGO_KEYFILE="$(mktemp)"` + `trap` | Creates 756-byte MongoDB replica set keyfile in a temp file auto-deleted on script exit. | Zero keyfile left behind on disk after loading into `mongodb-keyfile-secret`. |
| `kubectl create secret ... --dry-run=client -o yaml \| kubectl apply -f -` | Creates/updates all 15 Secrets idempotently directly in Kubernetes (`aescbc`-encrypted in etcd). | **Zero `credentials.env` file is written to disk.** |

Run:
```bash
./scripts/generate-secrets.sh
```

> **Security Note:** On first visit to `https://platform.debezium.local` or `https://kafka-ui.local`, trust `.secrets/certs/ca.crt` in **macOS Keychain Access → System → Always Trust** to eliminate browser self-signed warnings. In cloud production, replace `generate-secrets.sh` with **External Secrets Operator (ESO)** + **Vault/KMS** ([external-secrets.yaml](./overlays/production/external-secrets.yaml)) and **cert-manager**.

---

### 1.4 Retrieving Credentials (Kubernetes Secrets Only)

No plaintext `.env` password files are kept on disk. Whenever you need a username, password, or connection URI for **Kafka UI**, **DBeaver / TablePlus**, **MongoDB Compass**, or **DBINE / DBX**, run the exact command for that service in namespace `cdc-platform`:

| Service / UI | Kubernetes `Secret` | Keys | Copy-Paste Command (Password) |
| :--- | :--- | :--- | :--- |
| **Keycloak Admin Console** (`https://platform.debezium.local/auth/admin/`) | `keycloak-admin-secret` | `username`, `password` | `kubectl -n cdc-platform get secret keycloak-admin-secret -o jsonpath='{.data.password}' \| base64 -d; echo` |
| **Debezium Stage UI (OIDC)** (`https://platform.debezium.local`) | `oidc-admin-credentials` | `email`, `password` | `kubectl -n cdc-platform get secret oidc-admin-credentials -o jsonpath='{.data.password}' \| base64 -d; echo` |
| **Kafka UI** (`https://kafka-ui.local`) | `kafka-ui-auth` | `username`, `password` | `kubectl -n cdc-platform get secret kafka-ui-auth -o jsonpath='{.data.password}' \| base64 -d; echo` |
| **PostgreSQL Source** (Admin / GUIs) | `source-postgres-admin-secret` | `username`, `password` | `kubectl -n cdc-platform get secret source-postgres-admin-secret -o jsonpath='{.data.password}' \| base64 -d; echo` |
| **PostgreSQL Source** (Debezium CDC user) | `source-postgres-cdc-secret` | `username`, `password` | `kubectl -n cdc-platform get secret source-postgres-cdc-secret -o jsonpath='{.data.password}' \| base64 -d; echo` |
| **MongoDB Sink** (Admin) | `mongodb-admin-secret` | `username`, `password` | `kubectl -n cdc-platform get secret mongodb-admin-secret -o jsonpath='{.data.password}' \| base64 -d; echo` |
| **MongoDB Sink** (App / Compass `cdc_audit`) | `mongodb-sink-secret` | `username`, `password`, `connection-uri` | `kubectl -n cdc-platform get secret mongodb-sink-secret -o jsonpath='{.data.password}' \| base64 -d; echo` |
| **Elasticsearch** (Admin / DBINE / DBX) | `elasticsearch-admin-secret` | `username`, `password` | `kubectl -n cdc-platform get secret elasticsearch-admin-secret -o jsonpath='{.data.password}' \| base64 -d; echo` |
| **Elasticsearch** (Sink user) | `elasticsearch-sink-secret` | `username`, `password` | `kubectl -n cdc-platform get secret elasticsearch-sink-secret -o jsonpath='{.data.password}' \| base64 -d; echo` |
| **Debezium Platform DB** | `platform-db-secret` | `username`, `password` | `kubectl -n cdc-platform get secret platform-db-secret -o jsonpath='{.data.password}' \| base64 -d; echo` |

```bash
# Username for any Secret (example: Kafka UI)
kubectl -n cdc-platform get secret kafka-ui-auth -o jsonpath='{.data.username}' | base64 -d; echo

# MongoDB full connection URI
kubectl -n cdc-platform get secret mongodb-sink-secret -o jsonpath='{.data.connection-uri}' | base64 -d; echo
```

*(Debezium Platform Stage UI `https://platform.debezium.local` and `/api` are protected by **Keycloak 26 OIDC (realm `debezium-cdc`) + `oauth2-proxy` PKCE `S256`**. Retrieve the login email with `kubectl -n cdc-platform get secret oidc-admin-credentials -o jsonpath='{.data.email}' | base64 -d; echo`.)*

---

### 1.5 Cilium Gateway API (`base/gateway/gateway.yaml`)

File: [gateway.yaml](./base/gateway/gateway.yaml)

| Lines | Resource / Field | Explanation |
| :--- | :--- | :--- |
| `5–32` | `Gateway/cdc-gateway` (`gatewayClassName: cilium`) | Creates the single L7 Envoy entrypoint via Cilium on ports `80` (HTTP) and `443` (HTTPS TLS termination referencing `Secret/cdc-gateway-tls`). `allowedRoutes.namespaces.from: Same` prevents other namespaces from hijacking your hostnames. |
| `34–59` | `HTTPRoute/debezium-platform-route` | Routes `https://platform.debezium.local/auth` → `svc/keycloak:8080` (Keycloak 26 OIDC IdP & Admin Console) and `/` → `svc/oauth2-proxy:4180` (enforces PKCE `S256` login, then proxies `/api/` → `svc/conductor:8080` and `/` → `svc/stage:3000`). |
| `63–82` | `HTTPRoute/kafka-ui-route` | Routes `https://kafka-ui.local/` → `svc/kafka-ui:8080`. |
| `84–107` | `HTTPRoute/cdc-https-redirect` | Returns HTTP `301` redirect to `https://` for any plaintext HTTP request to either hostname. |

**Security:** PostgreSQL (`5432`), MongoDB (`27017`), Elasticsearch (`9200`/`9300`), and Kafka (`9093`) have **zero** Gateway routes and are unreachable from outside the cluster except via authenticated `kubectl port-forward`.

![Gateway API & UI Routing Flow](./docs/images/gateway-api-routing.jpg)

---

### 1.6 Zero-Trust Network Policies (`base/network-policies/network-policies.yaml`)

File: [network-policies.yaml](./base/network-policies/network-policies.yaml)

![Zero-Trust eBPF NetworkPolicy Matrix](./docs/images/zero-trust-network-matrix.jpg)

Every pod starts with **zero allowed network traffic**; only explicitly listed flows are opened in Cilium eBPF:

| Policy Name | Lines | Applies To | Allowed Traffic (Exact Ports) |
| :--- | :--- | :--- | :--- |
| `default-deny-all` | `5–15` | All pods (`{}`) | Blocks **all** Ingress and Egress by default. |
| `allow-dns-egress` | `17–38` | All pods (`{}`) | Egress UDP/TCP `53` **only** to `kube-system` CoreDNS (`k8s-app: kube-dns`). |
| `allow-gateway-ingress` (`CiliumNetworkPolicy`) | `40–66` | `app.kubernetes.io/name In [oauth2-proxy, keycloak, kafka-ui]` | Ingress from Cilium Envoy (`ingress`, `host`, `remote-node`) on TCP `4180` (`oauth2-proxy`) and `8080` (`keycloak` & `kafka-ui`) **only**. Direct external access to `stage:3000` and `conductor:8080` is blocked. |
| `allow-postgres-ingress` | `68–94` | `postgres` | Ingress TCP `5432` **only** from `debezium-server`, `conductor`, and `platform-postgres`. |
| `allow-platform-postgres-ingress` | `96–114` | `platform-postgres` | Ingress TCP `5432` **only** from `conductor`. |
| `allow-kafka-traffic` | `116–169` | `strimzi.io/cluster: cdc-kafka` | Ingress/egress inter-broker `9090`/`9091`/`9093`; client ingress `9093` from `debezium-server`, `KafkaConnect`, `kafka-ui`, and `cdc-operators`; metrics `9404` from `monitoring`. |
| `allow-debezium-server-egress` | `171–212` | `debezium-server` | Ingress `8080` from `monitoring`; egress `5432` → `postgres`, `9093` → `cdc-kafka`, `4317`/`4318` → `otel-collector`. |
| `allow-kafka-connect-traffic` | `214–279` | `strimzi.io/kind: KafkaConnect` | Ingress `8083` from `kafka-ui` & `cdc-operators`, `9404` from `monitoring`; egress `9093` → `cdc-kafka`, `27017` → `mongodb`, `9200` → `elasticsearch`, `8083` → peer Connect workers. |
| `allow-debezium-operator-kube-api` (`CiliumNetworkPolicy`) | `281–300` | `debezium-operator` | Egress `443`/`6443` → `kube-apiserver` (reconciling `DebeziumServer` CRs). |
| `allow-kafka-kube-api` (`CiliumNetworkPolicy`) | `302–321` | `strimzi.io/cluster: cdc-kafka` | Egress `443`/`6443` → `kube-apiserver` (Strimzi `KubernetesSecretConfigProvider` reading `cdc-kafka-trustbundle`). |
| `allow-kafka-connect-kube-api` (`CiliumNetworkPolicy`) | `323–342` | `strimzi.io/kind: KafkaConnect` | Egress `443`/`6443` → `kube-apiserver` (`KubernetesSecretConfigProvider` reading sink Secrets). |
| `allow-mongodb-traffic` | `344–373` | `mongodb` | Ingress/egress TCP `27017` **only** from `KafkaConnect` and peer `mongodb` pods. |
| `allow-elasticsearch-traffic` | `375–408` | `elasticsearch` | Ingress `9200`/`9300` from `KafkaConnect` and peer ES nodes; egress `9300` → peer ES nodes. |
| `allow-kafka-ui-egress` | `410–433` | `kafka-ui` | Egress **only** to `cdc-kafka:9093` and `KafkaConnect:8083` (cannot touch DBs directly). |
| `allow-platform-conductor-traffic` | `435–463` | `conductor` | Ingress `8080` from `stage`; egress `5432` → `platform-postgres`. |
| `allow-conductor-kube-api` (`CiliumNetworkPolicy`) | `465–492` | `conductor` | Egress `443`/`6443` → `kube-apiserver`, plus TCP `443` → `world` to pull `debezium/debezium-descriptors:3.8.0` from `quay.io` *(remove for air-gapped prod and mount descriptors offline)*. |
| `allow-platform-stage-egress` | `494–512` | `stage` | Egress `8080` → `conductor` only. |
| `allow-otel-traffic` | `514–542` | `otel-collector` | Ingress `4317`/`4318` from `debezium-server`; scrape `8889` from `monitoring`. |

---

## Part 2: Bring Up the Debezium Ecosystem

> **Why Strimzi?** Debezium does **not** ship an Apache Kafka cluster operator. `debezium-operator` manages `DebeziumServer` CRs, while **Strimzi (`1.4.0`)** manages Apache Kafka (`KRaft`), `KafkaUser`s, ACLs, `KafkaTopic`s, and `KafkaConnect`.

### 2.1 Strimzi Operator & KRaft Kafka (`base/kafka/kafka-cluster.yaml`)

Install Strimzi `1.4.0` watching **only** `cdc-platform` (least-privilege scope):

```bash
helm repo add strimzi https://strimzi.io/charts/
helm repo update strimzi
helm upgrade --install strimzi-operator strimzi/strimzi-kafka-operator \
  --namespace cdc-operators \
  --set watchNamespaces="{cdc-platform}" \
  --wait
```

File: [kafka-cluster.yaml](./base/kafka/kafka-cluster.yaml)

| Lines | Field / Block | Explanation |
| :--- | :--- | :--- |
| `7–41` | `KafkaNodePool/controllers` | Dedicated 3-node KRaft controller quorum (`roles: [controller]`, `kraftMetadata: shared`, 10Gi PVC, `deleteClaim: false` so deletes never wipe data). `overlays/kind-local` patches this to 1 dual-role `["controller", "broker"]` node. |
| `43–76` | `KafkaNodePool/brokers` | Dedicated 3-node broker pool (`roles: [broker]`, 20Gi PVC, 1Gi–2Gi RAM). Deleted in `overlays/kind-local`. |
| `78–86` | `Kafka/cdc-kafka` annotations | `strimzi.io/node-pools: "enabled"` and `strimzi.io/kraft: "enabled"` — ZooKeeper-less native KRaft mode. |
| `88–89` | `spec.kafka.version: 4.4.0` | Matches Strimzi `1.4.0` supported range (`4.3.0`–`4.4.0`). `metadataVersion` is omitted so Strimzi picks the exact valid version (`4.4-IV2`). |
| `90–96` | `listeners` (`tls`, port `9093`) | **Only one listener**: internal TLS + `scram-sha-512`. No plaintext `9092` anonymous access exists anywhere. |
| `97–100` | `authorization.type: simple` | Enforces Kafka ACLs on every topic, group, and cluster action. Only `debezium-admin` is superuser. |
| `101–110` | `config` | Production durability: RF=`3`, `min.insync.replicas=2` (overridden to `1` in `kind-local`), `auto.create.topics.enable: false` (prevents rogue/typo topics), `TLSv1.3,TLSv1.2`, `lz4` compression, 7-day retention (`168h`). |
| `111–123` | `metricsConfig` + `kafkaContainer.securityContext` | Exposes JMX Prometheus metrics on `:9404` using `ConfigMap/kafka-metrics-config`; drops ALL Linux capabilities and blocks privilege escalation. |
| `124–158` | `entityOperator` | Runs Strimzi `topicOperator` and `userOperator` (both non-root, `drop: ALL`, `RuntimeDefault` seccomp) reconciling `KafkaTopic` and `KafkaUser` CRs automatically. |
| `160–183` | `ConfigMap/kafka-metrics-config` | Translates Kafka JMX MBeans into Prometheus metrics (`kafka_server_*`, `kafka_controller_*`). |

---

### 2.2 Least-Privilege Kafka Users & ACLs (`base/kafka/kafka-users.yaml`)

File: [kafka-users.yaml](./base/kafka/kafka-users.yaml)

Strimzi's `UserOperator` creates SCRAM-SHA-512 credentials inside Kafka **and** writes matching Kubernetes `Secret`s containing `password` and `sasl.jaas.config`:

| `KafkaUser` | Used By | Exact Allowed ACLs |
| :--- | :--- | :--- |
| `debezium-source` | `pg-source-cdc` (`DebeziumServer`) | `Write/Describe/Create` on `cdc.pg.*`; `Read/Write/Describe/Create` on `debezium.*`; `Write/Describe` on `__debezium-heartbeat.*`; `Read` on consumer group `debezium-source-*`. |
| `connect-worker` | `cdc-connect` (`KafkaConnect`) | `Read/Write/Describe/Create` on `connect-cluster-*`; `Read` on group `connect-cluster`; `Read/Describe` on `cdc.pg.*`; `Write/Describe/Create` on `dlq.*`; `Read` on groups `connect-*`. |
| `kafka-ui-readonly` | `kafka-ui` | **Strict read-only:** `Read/Describe/DescribeConfigs` on topics `*`, `Describe` on groups `*`, `Describe/DescribeConfigs` on cluster. Cannot produce, delete, or alter any topic/record. |

---

### 2.3 Declarative Kafka Topics & DLQs (`base/kafka/kafka-topics.yaml`)

File: [kafka-topics.yaml](./base/kafka/kafka-topics.yaml)

Because `auto.create.topics.enable: false` is enforced on the broker, every topic is explicitly declared (base uses `replicas: 3`, `min.insync.replicas: 2`; `kind-local` patches both to `1`):

| Topic Name | Partitions | Cleanup / Retention | Purpose |
| :--- | :--- | :--- | :--- |
| `cdc.pg.public.customers` | `3` | `delete` / 7 days | Full Debezium CDC envelopes for `public.customers` (up to 3 parallel sink tasks). |
| `cdc.pg.public.orders` | `3` | `delete` / 7 days | Full Debezium CDC envelopes for `public.orders`. |
| `cdc.pg.public.order_items` | `3` | `delete` / 7 days | Full Debezium CDC envelopes for `public.order_items`. |
| `cdc.pg.public.debezium_heartbeat` | `1` | `compact` | Table-change heartbeat events from `heartbeat.action.query`. |
| `debezium.pg.offsets` | `1` | `compact` | Optional Kafka offset backing topic (if switching from `FileOffsetBackingStore`). |
| `debezium.pg.heartbeat` | `1` | `compact` | Reserved heartbeat topic. |
| `__debezium-heartbeat.cdc.pg` | `1` | `compact` | **Required:** Debezium's automatic internal heartbeat topic emitted when `heartbeat.interval.ms > 0`. |
| `dlq.mongo-sink` | `3` | `delete` / **30 days** | Dead Letter Queue for MongoDB sink failures (forensics without halting pipeline). |
| `dlq.elasticsearch-sink` | `3` | `delete` / **30 days** | Dead Letter Queue for Elasticsearch sink failures. |
| `connect-cluster-{configs,offsets,status}` | `1 / 25 / 5` | `compact` | Internal Kafka Connect distributed storage topics. |

---

### 2.4 Conductor Metadata Database (`base/platform/platform-postgres.yaml`)

File: [platform-postgres.yaml](./base/platform/platform-postgres.yaml)

| Lines | Field | Explanation |
| :--- | :--- | :--- |
| `1–34` | `StatefulSet/platform-postgres` | Dedicated persistent PostgreSQL 17.4 database for Debezium Platform Conductor (replaces the Helm chart's ephemeral test DB). Runs non-root UID `999`, `automountServiceAccountToken: false`, `RuntimeDefault` seccomp. |
| `35–50` | `args` | Enables **`wal_level=logical`, `max_replication_slots=5`, `max_wal_senders=5`** (required by Conductor's internal Debezium outbox watcher on `public.events`!) plus mandatory **TLS 1.2+** (`ssl=on`, `platform-postgres-tls`). |
| `55–68` | `env` | Injects credentials exclusively via `secretKeyRef` to `platform-db-secret`. |
| `69–75` | `securityContext` | `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`. |
| `84–116` | Probes & Volumes | `pg_isready` liveness/readiness probes; writable `emptyDir`s only for `/var/run/postgresql` (`16Mi`) and `/tmp` (`64Mi`); read-only TLS secret (`0400`); 5Gi PVC for `/var/lib/postgresql/data`. |
| `124–136` | `Service/platform-postgres` | Internal `ClusterIP` on port `5432` only. |

---

### 2.5 Debezium Platform 3.8 Helm Values (`base/platform/values.yaml`)

File: [values.yaml](./base/platform/values.yaml)

| Lines | Key | Explanation |
| :--- | :--- | :--- |
| `12–14` | `domain.name: platform.debezium.local`, `domain.scheme: https` | **`scheme: https` is critical** when `ingress.enabled: false` and TLS terminates at Cilium Gateway—otherwise Stage UI writes `http://` into `env-config.js` and browsers block API calls as mixed content. |
| `16–17` | `ingress.enabled: false` | Disables classic `Ingress` because we route via Cilium Gateway API (`base/gateway/gateway.yaml`). |
| `19–24` | `database.*` | Disables bundled DB (`enabled: false`), points Conductor to `platform-postgres`, credentials from `existingSecret: platform-db-secret`. |
| `26–41` | `stage.image`, `conductor.image`, `server.image`, `descriptors` | Pins `:3.8.0` container images (**no `.Final`** suffix; Maven JARs use `.Final`). Enables official `debezium/debezium-descriptors:3.8.0` so Stage UI renders all 7 source connectors, 23 server sinks, 3 sink connectors, and 190 transforms. |
| `43–44` | `debezium-operator.enabled: true` | Installs the Debezium Operator (`debezium.io/v1alpha1` `DebeziumServer` controller). |
| `46–51` | `monitoring.*` | Disabled in base until Prometheus/OTel Operator CRDs are installed on the cluster. |

**Important Helm Hardening Step (in `scripts/deploy.sh`):** Upstream `debezium-platform:3.8.0` does not set PSS `restricted` `securityContext` fields on `debezium-operator`, `conductor`, and `stage`—and the `stage` image uses non-numeric `USER node`. `scripts/deploy.sh` immediately patches all three deployments (`runAsNonRoot: true`, `allowPrivilegeEscalation: false`, `drop: ["ALL"]`, `seccompProfile: RuntimeDefault`, plus `runAsUser: 1000` on `stage`).

**Apple Silicon (`arm64`) Note:** Upstream `platform-conductor:3.8.0` and `platform-stage:3.8.0` publish `linux/amd64` manifests only (unlike `operator:3.8.0` and `server:3.8.0`, which are multi-arch). `scripts/deploy.sh` pre-pulls those two via `docker pull --platform linux/amd64` and runs `kind load docker-image` into `local-k8s`.

---

### 2.6 Kafbat Kafka UI (`base/kafka-ui/deployment.yaml`)

File: [deployment.yaml](./base/kafka-ui/deployment.yaml)

| Lines | Field | Explanation |
| :--- | :--- | :--- |
| `1–35` | `Deployment/kafka-ui` | Uses maintained fork `ghcr.io/kafbat/kafka-ui:v1.3.0` (not abandoned legacy `provectuslabs/kafka-ui`). Runs UID `100` / GID `101`, `automountServiceAccountToken: false`, `RuntimeDefault` seccomp. |
| `45–58` | Auth & Immutability | `DYNAMIC_CONFIG_ENABLED="false"` blocks UI config tampering; `AUTH_TYPE="LOGIN_FORM"` enforces login using `Secret/kafka-ui-auth`. |
| `59–76` | Kafka Connection | `KAFKA_CLUSTERS_0_READONLY="true"` prevents deleting topics/producing messages; connects over `SASL_SSL` (`SCRAM-SHA-512`) using `kafka-ui-readonly`'s `sasl.jaas.config` and PEM CA cert at `/etc/kafka-certs/ca.crt`. |
| `77–80` | Kafka Connect Integration | Wires UI to `http://cdc-connect-connect-api.cdc-platform.svc.cluster.local:8083` so all 3 sink connectors & task traces appear live under **Kafka Connect**. |
| `81–84` | `JAVA_OPTS` | Caps JVM heap `-Xmx512m` inside a `768Mi` container limit (~66%) to avoid OOMKills. |
| `85–114` | Hardening & Probes | `readOnlyRootFilesystem: true` (bounded `128Mi` `emptyDir` at `/tmp`), `drop: ALL`, `startup/readiness/liveness` probes on `/actuator/health`. |

---

### 2.7 Custom Kafka Connect Image (`base/kafka-connect/Dockerfile`)

File: [Dockerfile](./base/kafka-connect/Dockerfile)

| Lines | Instruction | Explanation |
| :--- | :--- | :--- |
| `7` | `FROM quay.io/strimzi/kafka:1.4.0-kafka-4.4.0` | Matches Strimzi `1.4.0` and Kafka `4.4.0` exactly. |
| `9–10` | `ARG DEBEZIUM_VERSION=3.8.0.Final` | Maven Central plugin artifacts use `.Final`. |
| `14–29` | Download + **SHA-1 verify** + extract | Downloads both `debezium-connector-mongodb` and `debezium-connector-elasticsearch` `-plugin.tar.gz` bundles, verifies every archive against Maven Central `.sha1` via `sha1sum -c -`, extracts into `/opt/kafka/plugins/`, removes temp tarballs, and sets ownership `1001:0`. |
| `31` | `USER 1001` | Drops back to non-root runtime user before exiting build. |

---

### 2.8 Strimzi Kafka Connect Cluster (`base/kafka-connect/kafka-connect.yaml`)

File: [kafka-connect.yaml](./base/kafka-connect/kafka-connect.yaml)

| Lines | Block | Explanation |
| :--- | :--- | :--- |
| `7–32` | `Role/connect-secret-reader` + `RoleBinding` | **Minimal RBAC:** grants `ServiceAccount/cdc-connect-connect` `get` **only** on `resourceNames: [mongodb-sink-secret, elasticsearch-sink-secret]`—cannot list or read any other Secret in the namespace! |
| `34–52` | `KafkaConnect/cdc-connect` | Annotation `strimzi.io/use-connector-resources: "true"` lets Strimzi reconcile `KafkaConnector` CRs. Strimzi `1.4.0` (`v1`) requires `groupId`, `offsetStorageTopic`, `configStorageTopic`, and `statusStorageTopic` at top-level `spec.*`. |
| `53–66` | TLS & Auth | Trusts Kafka, Elasticsearch, and MongoDB CA certs; authenticates to Kafka with `SCRAM-SHA-512` principal `connect-worker`. |
| `67–80` | Converters & Secret Provider | Sets `key`, `value`, **and `header.converter`** to `JsonConverter` with `schemas.enable: true` (required so Debezium `3.8` sink connectors decode `__debezium.context.*` headers cleanly). Enables **`io.strimzi.kafka.KubernetesSecretConfigProvider`** so `${secrets:cdc-platform/...}` resolves at runtime without ever putting plaintext credentials in CRs or Kafka UI. |
| `81–96` | Metrics & JVM | Exports JMX Prometheus metrics on `:9404`. Pins `-Xms512m -Xmx1024m` inside `1536Mi` container limit. |
| `98–112` | Truststore Env & Mount | **`ES_TRUSTSTORE_PASSWORD` is intentionally ordered BEFORE `KAFKA_OPTS`** so Kubernetes expands `$(ES_TRUSTSTORE_PASSWORD)` before launching the JVM. Mounts `truststore.p12` under **`/mnt/cdc-es-trust`** (Strimzi `1.4.0` requires additional volume mounts under `/mnt/`). |
| `113–126` | `securityContext` | Non-root UID `1001`, `drop: ALL`, `allowPrivilegeEscalation: false`, `RuntimeDefault` seccomp. |

---

### 2.9 OpenTelemetry Collector (`base/observability/otel-collector.yaml`)

File: [otel-collector.yaml](./base/observability/otel-collector.yaml)

Receives OTLP metrics from `DebeziumServer` on gRPC `:4317` / HTTP `:4318`, protects memory with `memory_limiter` (`limit_mib: 192`), batches (`5s` / `512`), and exposes Prometheus metrics on `:8889` under namespace `debezium_platform`. Runs non-root UID `10001`, `readOnlyRootFilesystem: true`, `drop: ALL`, `automountServiceAccountToken: false`.

---

### 2.10 How Security Is Handled Across the Ecosystem

1. **Zero plaintext credentials** in Git, manifests, Kafka UI, or local `.env` files.
2. **Encryption everywhere:** etcd (`aescbc`), Gateway HTTPS (`TLS 1.2+`), Kafka (`SASL_SSL` `SCRAM-SHA-512`), PostgreSQL (`ssl=on`), MongoDB (`requireTLS`), Elasticsearch (`xpack.security` HTTPS + transport TLS).
3. **Defense-in-depth authz:** Kubernetes RBAC (`connect-secret-reader` scoped to 2 secret names) + Kafka ACLs (`debezium-source`, `connect-worker`, `kafka-ui-readonly`) + least-privilege DB/ES roles + `KAFKA_CLUSTERS_0_READONLY=true` + `LOGIN_FORM` on Kafka UI.
4. **Network isolation:** Default-deny `NetworkPolicy` + Cilium eBPF `CiliumNetworkPolicy` + zero exposed DB/Kafka ports.
5. **Supply-chain integrity:** Explicit pinned version tags (zero `:latest`), SHA-1 verified Maven plugins in `Dockerfile`, non-root + `drop: ALL` + `RuntimeDefault` seccomp under PSS `restricted`.

---

### 2.11 How to Auto-Scale the Debezium Ecosystem (KEDA, Cruise Control, HPA)

![Debezium Ecosystem, Operators & Auto-Scaling](./docs/images/debezium-ecosystem-scaling.jpg)

| Component | Recommended Production Scaling | Why |
| :--- | :--- | :--- |
| **Kafka Brokers (`cdc-kafka`)** | **Manual/planned `KafkaNodePool` replica scale + Strimzi Cruise Control** (NOT KEDA/HPA) | Kafka brokers are stateful—scaling down breaks ISR/replication and scaling up does not move partitions until Cruise Control rebalances them. |
| **Kafka Connect (`cdc-connect`)** | **YES — KEDA `ScaledObject` on Kafka consumer lag** (or HPA on CPU) | Connect workers are stateless across pods and rebalance tasks automatically. |
| **Stage UI, Conductor, Kafka UI, OTel Collector** | Standard **Kubernetes HPA** on CPU/memory (e.g., min `2`, max `5` in HA prod) | Stateless HTTP/telemetry services. *(Note: keep Conductor at `1` active outbox watcher leader if using `wal_level=logical` replication slot unless leader election is configured.)* |

**Production KEDA `ScaledObject` example for `cdc-connect`** (requires KEDA installed; ensure `KafkaConnect` has `spec.replicas` managed by KEDA, not overwritten by GitOps, and increase `tasksMax` up to topic partition count):

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: cdc-connect-scaler
  namespace: cdc-platform
spec:
  scaleTargetRef:
    apiVersion: kafka.strimzi.io/v1
    kind: KafkaConnect
    name: cdc-connect
  minReplicaCount: 2
  maxReplicaCount: 6
  cooldownPeriod: 300
  pollingInterval: 30
  triggers:
    - type: kafka
      metadata:
        bootstrapServers: cdc-kafka-kafka-bootstrap.cdc-platform.svc.cluster.local:9093
        consumerGroup: connect-elasticsearch-sink-customers
        topic: cdc.pg.public.customers
        lagThreshold: "5000"
      authenticationRef:
        name: keda-kafka-scram-auth   # TriggerAuthentication referencing connect-worker SCRAM + CA cert
```

---

## Part 3: Bring Up the Source (PostgreSQL 17 + DebeziumServer)

### 3.1 Source Schema & Logical Replication Init (`base/postgres/init.sql`)

File: [init.sql](./base/postgres/init.sql)

| Lines | SQL | Why It Is Required |
| :--- | :--- | :--- |
| `5–34` | `customers`, `orders`, `order_items` | Domain tables with PKs, FK `ON DELETE CASCADE`, `CHECK` constraints, `TIMESTAMPTZ` timestamps, and `NUMERIC(12,2)` money columns. `customers.internal_notes` intentionally exists to prove Pipeline 2 strips internal fields. |
| `36–43` | `debezium_heartbeat` | Updated periodically by Debezium so PostgreSQL advances the replication slot LSN even during idle periods—prevents WAL disk exhaustion. |
| `45–49` | **`ALTER TABLE ... REPLICA IDENTITY FULL;`** | **Mandatory for full `"before"` payloads:** without this, PostgreSQL only emits the primary key in `"before"` on `UPDATE` (`op: "u"`) and `DELETE` (`op: "d"`). |
| `51–62` | `CREATE PUBLICATION cdc_publication FOR TABLE ...` | Restricts logical decoding strictly to those 4 tables—untracked tables are never leaked into Kafka. |

---

### 3.2 Hardened Source PostgreSQL (`base/postgres/postgres.yaml`)

File: [postgres.yaml](./base/postgres/postgres.yaml)

| Lines | Field | Explanation |
| :--- | :--- | :--- |
| `26–36` | Pod `securityContext` | Non-root UID/GID `999`, `automountServiceAccountToken: false`, `RuntimeDefault` seccomp. |
| `39–57` | `args` | `wal_level=logical` (enables Debezium), `max_replication_slots=10`, `max_wal_senders=10`, `wal_sender_timeout=120s`, **`max_slot_wal_keep_size=2GB`** (safety cap so a stalled consumer can never fill the DB disk and crash Postgres!), plus mandatory **TLS 1.2+**. |
| `62–82` | `env` | `POSTGRES_DB=commerce`; admin and CDC passwords injected from separate Kubernetes `Secret`s (`source-postgres-admin-secret`, `source-postgres-cdc-secret`). |
| `83–89` | Container `securityContext` | `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `drop: ["ALL"]`. |
| `118–128` | `projected` volume `/docker-entrypoint-initdb.d` | Combines `01-init.sql` (`postgres-init-sql`) and executable `02-create-cdc-role.sh` (`mode: 0555` from `postgres-init-role`). |
| `171–186` | `02-create-cdc-role.sh` | Creates least-privilege role **`debezium_cdc`** (`LOGIN REPLICATION`, no superuser, no DDL, no write on business tables): `SELECT` on the 4 tracked tables and **`INSERT, UPDATE` on `debezium_heartbeat` only**. |

---

### 3.3 CDC Source Pipeline (`base/pipelines/01-pg-source-debezium.yaml`)

File: [01-pg-source-debezium.yaml](./base/pipelines/01-pg-source-debezium.yaml)

| Lines | Field | Explanation |
| :--- | :--- | :--- |
| `11–19` | `DebeziumServer/pg-source-cdc` + `debezium.io/conductor-id: "1"` | Custom Resource managed by `debezium-operator`. Label **`debezium.io/conductor-id: "1"`** tells Conductor's `OperatorPipelineStatusWatcher` to mirror live `RUNNING` status and pod logs into **Stage UI** (`https://platform.debezium.local/pipeline`). |
| `21–30` | `image: quay.io/debezium/server:3.8.0`, `format` | Multi-arch (`amd64`/`arm64`) Debezium Server `3.8.0`. Emits JSON keys & values with **`schemas.enable: true`** so sink connectors preserve exact types. |
| `31–57` | `source.config` | `PostgresConnector` via `pgoutput`, `database.password: "${PG_CDC_password}"` (MicroProfile Config env expansion—**no `env:` prefix!**), `database.sslmode: require`, `publication.autocreate.mode: disabled` (enforces least privilege), **`decimal.handling.mode: string`** (exact money precision), **`tombstones.on.delete: true`** (required for downstream deletes), 60s heartbeat query, and **persistent PVC-backed `FileOffsetBackingStore`** (`/debezium/data/offsets.dat`, `5s` flush). **No `ExtractNewRecordState` here**—Kafka retains the full `before`, `after`, `source`, and `op` envelope! |
| `58–71` | `sink` (`type: kafka`) | Publishes to `cdc-kafka:9093` over `SASL_SSL` (`SCRAM-SHA-512`) using `${KAFKA_password}` and `/debezium/external/kafka-ca/ca.crt`. Production durability: **`acks: all`**, **`enable.idempotence: true`**, `lz4`, max retries. |
| `72–76` | `quarkus.config` | Structured JSON console logs; exports OTLP metrics to `otel-collector:4317`. |
| `78–89` | `runtime.environment` | Sets **`OTEL_INSTRUMENTATION_KAFKA_ENABLED="false"`** (prevents OTel Java agent from injecting plain-text W3C `traceparent` headers that break `JsonConverter` header decoding!). Loads `PG_CDC_` and `KAFKA_` prefixed env vars from `Secret`s. |
| `90–100` | `runtime.storage` | `data.type: persistent` (backs `/debezium/data/offsets.dat` on a 1Gi PVC); `external` mounts `cdc-kafka-cluster-ca-cert` at `/debezium/external/kafka-ca/ca.crt`. |
| `101–126` | `runtime.templates` | PVC claim (`1Gi`), non-root UID `1001`, `fsGroup: 1001`, `RuntimeDefault` seccomp, `allowPrivilegeEscalation: false`, `drop: ["ALL"]`, CPU/RAM requests & limits. |

---

### 3.4 Source Security Summary

- **No superuser CDC:** `debezium_cdc` cannot write, drop, or read untracked tables.
- **No plaintext secrets:** injected via `runtime.environment.from` referencing Kubernetes `Secret`s.
- **TLS 1.2+ both directions:** `sslmode=require` to PostgreSQL and `SASL_SSL` (`SCRAM-SHA-512`) to Kafka.
- **Network fenced:** `postgres` only accepts `5432` from `debezium-server`, `conductor`, and `platform-postgres`.
- **Disk exhaustion guard:** `max_slot_wal_keep_size=2GB` + heartbeat table.

---

### 3.5 Can / Should You Scale the Source?

![Source Pipeline: PostgreSQL 17 -> DebeziumServer -> Kafka](./docs/images/source-pipeline.jpg)

- **`DebeziumServer` (`pg-source-cdc`) — DO NOT horizontally autoscale (`replicas: 1`).** PostgreSQL logical replication slots allow **only ONE active consumer** at a time. Adding replicas via HPA/KEDA would cause slot lock contention and crash loops.
  - *How production scales a high-throughput source:*
    1. **Vertical scaling:** Increase CPU/RAM, `max.batch.size`, `max.queue.size`, and `poll.interval.ms`.
    2. **Horizontal sharding by table group:** Split large tables across **separate `DebeziumServer` CRs**, each with its own `slot.name`, `publication.name`, and `table.include.list`.
- **PostgreSQL Source — DO NOT use HPA/KEDA.** For production HA and read offloading, use **CloudNativePG / Patroni** with synchronous/async standby replicas (for failover), connection pooling (**PgBouncer**), and scale storage/compute vertically (or use managed RDS/Aurora/Cloud SQL).

---

## Part 4: Bring Up the Sinks (MongoDB 8.0 + Elasticsearch 8.17.4)

### 4.1 MongoDB 8.0 Replica Set (`base/mongodb/mongodb.yaml`)

File: [mongodb.yaml](./base/mongodb/mongodb.yaml)

| Lines | Field / Block | Explanation |
| :--- | :--- | :--- |
| `16–36` | `StatefulSet/mongodb` | Base deploys `replicas: 3` (`rs0`); `kind-local` patches to `1`. Non-root UID/GID `999`, `fsGroup: 999`, `automountServiceAccountToken: false`. |
| `40–49` | `args` | `--replSet=rs0`, `--auth`, `--keyFile=/etc/mongo-keyfile/keyfile`, `--tlsMode=requireTLS`, **`--tlsAllowConnectionsWithoutCertificates`** (enables SCRAM-over-TLS without requiring client mTLS certs), `--wiredTigerCacheSizeGB=0.5` (prevents WiredTiger from exhausting container RAM). |
| `65–71` | `securityContext` | `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `drop: ["ALL"]`. |
| `77–94` | Probes | `readinessProbe`: `mongosh --tls --tlsCAFile ... --tlsAllowInvalidHostnames --eval "db.adminCommand('ping').ok"` with **`timeoutSeconds: 5`** (default `1s` times out on arm64). `livenessProbe`: `tcpSocket: 27017`. |
| `105–130` | `initContainers: fix-keyfile-perms` | Unprivileged (`drop: ALL`, `readOnlyRootFilesystem: true`) initContainer copies `keyfile` from the Secret volume (which kubelet mounts `0440` under `fsGroup`) into an `emptyDir` with **`chmod 400`** owned by UID `999`, satisfying MongoDB's strict keyfile check under PSS `restricted`. |
| `154–188` | Services | `mongodb-headless` (peer replica discovery, `publishNotReadyAddresses: true`) and `mongodb` (`ClusterIP: 27017`). |

Bootstrap (automated in `scripts/deploy.sh`): initiates `rs0`, waits until `db.hello().isWritablePrimary === true`, and creates least-privilege user **`debezium_mongo_sink`** with `readWrite` **only** on database `cdc_audit`.

---

### 4.2 Pipeline 1 Sink Connector (`base/pipelines/02-mongo-sink-connector.yaml`)

File: [02-mongo-sink-connector.yaml](./base/pipelines/02-mongo-sink-connector.yaml)

| Lines | Property | Explanation |
| :--- | :--- | :--- |
| `17–18` | `class` / `tasksMax` | Debezium `3.8.0.Final` class: **`io.debezium.connector.mongodb.MongoDbSinkConnector`** (no `.sink.`). `tasksMax: 1` (raise up to `3` to match the 3 topic partitions). |
| `20` | `topics` | Consumes `cdc.pg.public.customers`, `cdc.pg.public.orders`, and `cdc.pg.public.order_items`. |
| `22` | `mongodb.connection.string` | **`${secrets:cdc-platform/mongodb-sink-secret:connection-uri}`** — resolved at runtime by `KubernetesSecretConfigProvider` (zero plaintext credentials in CR or Kafka UI!). |
| `23–24` | `sink.database` / `collection.name.format` | Required `sink.database: "cdc_audit"`; maps each topic to a collection (`cdc_pg_public_customers`, `cdc_pg_public_orders`, etc.). |
| `26` | **`delete.enabled: "true"`** | Overrides Debezium 3.8's `false` default so PostgreSQL `DELETE`s remove the matching `_id` document in MongoDB. |
| `28–31` | Converters | `JsonConverter` with `schemas.enable: true` (matches `pg-source-cdc`). |
| `33–38` | Dead Letter Queue | `errors.tolerance: "all"` + `dlq.mongo-sink` (with headers & message logging) so one malformed event never stops the pipeline. *(Full `before`/`after`/`source`/`op` envelope remains in Kafka UI.)* |

---

### 4.3 Elasticsearch 8.17.4 (`base/elasticsearch/elasticsearch.yaml`)

File: [elasticsearch.yaml](./base/elasticsearch/elasticsearch.yaml)

| Lines | Field | Explanation |
| :--- | :--- | :--- |
| `16–36` | `StatefulSet/elasticsearch` | Base uses `replicas: 3` (`discovery.seed_hosts`, `cluster.initial_master_nodes`); `kind-local` patches to `replicas: 1` + **`discovery.type: single-node`** (bypasses `vm.max_map_count` bootstrap check on macOS VMs). Runs UID `1000`, `automountServiceAccountToken: false`. |
| `54–78` | Security & TLS | `xpack.security.enabled=true` (never disabled!), HTTPS TLS on `9200`, transport TLS (`verification_mode: certificate`) on `9300`, password from `Secret/elasticsearch-admin-secret`. |
| `79–83` | `ES_JAVA_OPTS` | `-Xms512m -Xmx512m` inside `1536Mi` container limit. |
| `91–102` | Probes | Uses `tcpSocket: 9200` so unauthenticated HTTP `401` responses never fail probes. |
| `130–165` | Services | `elasticsearch-headless` (`9200`/`9300`) and `elasticsearch` (`ClusterIP: 9200`). |

Bootstrap (automated in `scripts/deploy.sh`): registers both strict-SAN index templates (`priority: 10`), creates least-privilege role **`debezium_es_sink_role`** (`cluster: ["monitor"]`, `indices: search-*` with `create_index`/`write`/`delete`/`view_index_metadata`), and creates user **`debezium_es_sink`**.

---

### 4.4 Elasticsearch Index Templates (`index-template-*.json`)

Files: [index-template-customers.json](./base/elasticsearch/index-template-customers.json) & [index-template-orders.json](./base/elasticsearch/index-template-orders.json)

| Field | Value | Explanation |
| :--- | :--- | :--- |
| `index_patterns` | `["search-customers-*"]` / `["search-orders-*"]` | Matches `RegexRouter` output (`search-customers-v1`, `search-orders-v1`). |
| **`priority: 10`** | `10` | Ensures our managed templates take precedence cleanly without colliding with Debezium's `priority: 0` defaults. |
| `number_of_shards` / `replicas` | `1` / `0` | Sized for local Kind (`replicas: 1+` in multi-node prod). |
| Key mappings | `long`, `text`+`keyword`, `keyword`, `date`, `scaled_float` (`scaling_factor: 100`) | Accurate sorting/filtering for IDs, timestamps, tiers, `order_status`, and exact decimal amounts. |
| CDC metadata fields | `__op`, `__table`, `__source_ts_ms` (`date`), `__deleted`, `ingested_by`, `environment` | Indexed audit & lineage fields added by the SMT chain. |

---

### 4.5 Pipeline 2 Sink Connectors & SMTs (`base/pipelines/03-es-sink-connector.yaml`)

File: [03-es-sink-connector.yaml](./base/pipelines/03-es-sink-connector.yaml)

Both `elasticsearch-sink-customers` and `elasticsearch-sink-orders` use Debezium `3.8`'s native **`io.debezium.connector.elasticsearch.ElasticsearchSinkConnector`** (*incubating in 3.8*, ES 8.x/9.x only, not OpenSearch) with:
- **`connection.url`**: `https://elasticsearch.cdc-platform.svc.cluster.local:9200` (TLS verified via `truststore.p12`).
- **`connection.username` / `password`**: resolved from `${secrets:cdc-platform/elasticsearch-sink-secret:...}`.
- **`mapping.mode: "none"`**: prevents Debezium from issuing `PUT /_mapping` (`text_with_keyword` vs our template's `keyword`).
- **DLQ**: `dlq.elasticsearch-sink` (`errors.tolerance: "all"`).

**In-flight SMT Transformation Chain:**

| Step | SMT Name & Class | Customers Effect | Orders Effect |
| :--- | :--- | :--- | :--- |
| `1` | `unwrap` (`ExtractNewRecordState`) | Flattens `after`, keeps tombstones (`drop.tombstones: "false"`), rewrites deletes (`delete.tombstone.handling.mode: "rewrite"`), injects `__op`, `__table`, `__source_ts_ms`, `__deleted`. | Same. |
| `2` | `maskPii` (`MaskField$Value`) | Redacts `email` and `phone` → **`"***REDACTED***"`** before indexing! | *(not needed)* |
| `3` | `sanitize` / `renameStatus` (`ReplaceField$Value`) | Drops **`internal_notes`** completely so secrets never reach search. | Renames **`status` → `order_status`**. |
| `4` | `addSource` (`InsertField$Value`) | Stamps `ingested_by: "debezium-3.8"`. | Same. |
| `5` | `addEnv` (`InsertField$Value`) | Stamps `environment: "production"`. | Same. |
| `6` | `route` (`RegexRouter`) | `cdc.pg.public.customers` → **`search-customers-v1`**. | `cdc.pg.public.orders` → **`search-orders-v1`**. |

![CDC Event Envelope Lifecycle: INSERT -> UPDATE -> DELETE](./docs/images/cdc-event-envelope-lifecycle.jpg)

---

### 4.6 Sink Security Summary

- **No plaintext sink passwords:** Strimzi `KubernetesSecretConfigProvider` + scoped `Role` (2 secret names only).
- **Least-privilege sink accounts:** `debezium_mongo_sink` only has `readWrite` on `cdc_audit`; `debezium_es_sink` only has `monitor` + `search-*` privileges (cannot delete other indices or change cluster security).
- **PII protection before storage:** `MaskField` redacts `email` & `phone` and `ReplaceField` drops `internal_notes` *before* leaving Kafka Connect.
- **Network fenced:** MongoDB (`27017`) and Elasticsearch (`9200`) accept ingress **only** from `KafkaConnect` and peer nodes.

---

### 4.7 Can / Should You Scale the Sinks? (KEDA + Partitioning + DB Scaling)

![Sinks & SMT Transformations: Kafka -> Connect -> MongoDB & Elasticsearch](./docs/images/sinks-smt-pipeline.jpg)

| Component | Recommended Scaling | Key Rule |
| :--- | :--- | :--- |
| **Sink Connectors (`mongodb-sink-*`, `elasticsearch-sink-*`)** | **YES — increase `tasksMax` (up to topic partition count) + KEDA `ScaledObject` on `cdc-connect` consumer lag** | With `partitions: 3`, max useful `tasksMax` is **`3`**. Beyond that, extra tasks stay idle. (Kafka Connect scales workers horizontally via KEDA as shown in [Section 2.11](#211-how-to-auto-scale-the-debezium-ecosystem-keda-cruise-control-hpa).) |
| **MongoDB (`rs0`)** | **Replica set (`3`/`5` nodes) + Sharding for heavy writes** (NOT HPA/KEDA) | Stateful DB: never shrink/grow blindly via HPA. Add read replicas or shard `cdc_audit` by hashed `_id`. |
| **Elasticsearch** | **Dedicated data/master node pools + ILM hot/warm/cold tiers** (NOT HPA/KEDA) | Aggressive pod autoscaling triggers expensive shard rebalancing. Plan shard count (`10–50 GB` per shard) and expand data nodes deliberately. |

---

## Part 5: Overlays, Scripts Line-by-Line, Verification & Host Access

### 5.1 Local Kind vs Production Overlays (`overlays/`)

| Setting | `overlays/kind-local` ([kustomization.yaml](./overlays/kind-local/kustomization.yaml)) | `overlays/production` ([kustomization.yaml](./overlays/production/kustomization.yaml)) |
| :--- | :--- | :--- |
| **Kafka KRaft** | `1` dual-role node, RF=`1`, `min.insync.replicas=1`, 5Gi | `3` controllers + `3` brokers, RF=`3`, `min.insync.replicas=2` + `PodDisruptionBudget` |
| **Kafka Connect & DLQ** | `1` replica, RF=`1` | `2` replicas, RF=`3` + `PodDisruptionBudget` |
| **MongoDB** | `1` node (`rs0`) | `3` nodes (`rs0`) + `PodDisruptionBudget` (`minAvailable: 2`) |
| **Elasticsearch** | `1` node (`discovery.type: single-node`) | `3` nodes + `PodDisruptionBudget` (`minAvailable: 2`) |
| **Secrets** | `scripts/generate-secrets.sh` (direct K8s Secrets) | [external-secrets.yaml](./overlays/production/external-secrets.yaml) (ESO / Vault templates) |

Validate both overlays anytime:
```bash
kubectl kustomize overlays/kind-local > /dev/null
kubectl kustomize overlays/production > /dev/null
```

### 5.2 Line-by-Line Walkthrough of `scripts/deploy.sh`

File: [deploy.sh](./scripts/deploy.sh) (136 lines). Each block below explains **every line**, whether you can **omit/customize** it, and the exact **standalone CLI command** if you want to run it manually.

#### Preamble & Arguments (`lines 1–16`)

| Lines | Code | Explanation | Can Omit / Customize? |
| :--- | :--- | :--- | :--- |
| `1–6` | `#!/usr/bin/env bash` + comments | Shebang and usage docstring: `./scripts/deploy.sh [overlay] [kind-cluster-name]`. | Keep as-is. |
| `7` | `set -euo pipefail` | Exit immediately on any command failure (`-e`), unset variable (`-u`), or failed pipe (`-o pipefail`). | **Do not omit** in production scripts. |
| `9` | `OVERLAY="${1:-kind-local}"` | Selects `overlays/kind-local` or `overlays/production` (defaults to `kind-local`). | Change default if adding a staging overlay (e.g., `overlays/staging`). |
| `10` | `ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"` | Resolves repo root regardless of which directory you run the script from. | Keep as-is. |
| `11–12` | `NAMESPACE="cdc-platform"`, `OPS_NAMESPACE="cdc-operators"` | Target namespaces for data plane and Strimzi operator. | Change only if renaming namespaces in every YAML too. |
| `13` | `KIND_CLUSTER="${2:-${KIND_CLUSTER_NAME:-local-k8s}}"` | Kind cluster name used by `kind load docker-image` (arg 2 → env var → `local-k8s`). | Unused when `OVERLAY != kind-local`. |
| `15` | `echo "==> Using Kustomize overlay: ..."` | Logs chosen overlay, Kind cluster name, and active `kubectl` context before mutating anything. | Safe sanity check; keep. |

#### Step `[1/7]` — Namespaces (`lines 17–18`)
```bash
kubectl apply -k ./base/namespace
```
- Creates `cdc-platform` and `cdc-operators` with **PSS `restricted`**, plus `default` and `cdc-workload-sa` ServiceAccounts (`automountServiceAccountToken: false`).
- **Omit if:** namespaces already exist and are managed by Terraform/Argo CD.

#### Step `[2/7]` — Local TLS Certs & Secrets (`lines 20–23`)
```bash
if [[ "${OVERLAY}" == "kind-local" ]]; then
  ./scripts/generate-secrets.sh
fi
```
- Runs `generate-secrets.sh` **only** for `kind-local` (idempotent: skips if `platform-db-secret` already exists; pass `--rotate` to force). Stores all 15 Secrets directly in Kubernetes (zero `.env` file on disk).
- **Omit / replace in prod:** Already skipped automatically when `OVERLAY=production`, where ESO/Vault (`overlays/production/external-secrets.yaml`) and `cert-manager` create those Secrets instead.

#### Step `[3/7]` — Strimzi Kafka Operator (`lines 25–31`)
```bash
helm repo add strimzi https://strimzi.io/charts/ >/dev/null 2>&1 || true
helm repo update strimzi >/dev/null 2>&1 || true
helm upgrade --install strimzi-operator strimzi/strimzi-kafka-operator \
  --namespace cdc-operators \
  --set watchNamespaces="{cdc-platform}" \
  --wait
```
- `line 26–27`: Adds/refreshes the Strimzi Helm repo (`|| true` tolerates offline/already-added setups).
- `line 28–31`: Installs Strimzi `1.4.0` scoped **strictly** to watch `cdc-platform` (`watchNamespaces="{cdc-platform}"`) and blocks until the operator pod is Ready (`--wait`).
- **Omit / customize:** Omit if Strimzi is already installed cluster-wide (or pin `--version 1.4.0` for repeatable CI/CD).

#### Step `[4/7]` — Pre-load Platform & Custom Connect Images (`lines 33–43`)
```bash
for img in quay.io/debezium/platform-conductor:3.8.0 quay.io/debezium/platform-stage:3.8.0; do
  docker pull --platform linux/amd64 "${img}"
  kind load docker-image "${img}" --name local-k8s
done
docker build -t local/cdc-kafka-connect:3.8.0 ./base/kafka-connect
kind load docker-image local/cdc-kafka-connect:3.8.0 --name local-k8s
```
- `lines 37–40`: **Apple Silicon workaround.** Upstream `platform-conductor:3.8.0` and `platform-stage:3.8.0` publish `linux/amd64` manifests only; pulling with `--platform linux/amd64` and loading into Kind enables emulation on `arm64` Kind nodes.
- `lines 41–42`: Builds `local/cdc-kafka-connect:3.8.0` (bundling SHA-1 verified Debezium `3.8.0.Final` MongoDB + Elasticsearch plugins) and loads it into all 3 Kind nodes.
- **Omit / customize:**
  - On **`amd64` Linux** nodes, omit the `for img` loop (kubelet pulls natively).
  - In **cloud production**, replace lines 41–42 with `docker buildx build --push -t <your-registry>/cdc-kafka-connect:3.8.0 ...` and update `image:` in `base/kafka-connect/kafka-connect.yaml`.
  - To add another sink plugin (e.g., JDBC or Iceberg), add its Maven tarball + SHA-1 check to `base/kafka-connect/Dockerfile` and rebuild here.

#### Step `[5/7]` — Platform Metadata PostgreSQL (`lines 45–53`)
```bash
kubectl apply -k ./base/platform
kubectl -n cdc-platform rollout status statefulset/platform-postgres --timeout=180s

# Only if a prior Helm install got stuck in pending-install:
if helm status debezium-platform -n cdc-platform 2>/dev/null | grep -q "STATUS: pending-install"; then
  helm uninstall debezium-platform -n cdc-platform --ignore-not-found || true
fi
```
- `lines 46–47`: Deploys `platform-postgres` **before** installing Debezium Platform Helm chart so Conductor connects immediately instead of crash-looping!
- `lines 50–53`: Self-healing cleanup if a previous aborted install left Helm stuck in `pending-install`.
- **Omit if:** Conductor uses an external managed PostgreSQL database (`base/platform/values.yaml` → `database.host`).

#### Step `[6/7]` — Debezium Platform 3.8 + PSS Hardening + Full Overlay (`lines 55–68`)
```bash
# Install Debezium Platform 3.8 (Conductor + Stage + Debezium Operator)
helm upgrade --install debezium-platform oci://quay.io/debezium-charts/debezium-platform \
  --version 3.8.0 \
  --namespace cdc-platform \
  -f ./base/platform/values.yaml \
  --wait --timeout 5m

# Patch upstream Helm deployments to comply with PSS 'restricted' (stage needs runAsUser: 1000)
kubectl -n cdc-platform patch deployment debezium-operator --type=strategic -p '{"spec":{"template":{"spec":{"securityContext":{"runAsNonRoot":true,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[{"name":"debezium-operator","securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}}]}}}}'
kubectl -n cdc-platform patch deployment conductor --type=strategic -p '{"spec":{"template":{"spec":{"securityContext":{"runAsNonRoot":true,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[{"name":"conductor","securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}}]}}}}'
kubectl -n cdc-platform patch deployment stage --type=strategic -p '{"spec":{"template":{"spec":{"securityContext":{"runAsNonRoot":true,"runAsUser":1000,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[{"name":"stage","securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}}]}}}}'

# Apply all Kustomize resources (Gateway, NetworkPolicies, Kafka, UI, Connect, DBs, Pipelines, OTel)
kubectl apply -k ./overlays/kind-local
```
- `lines 56–60`: Installs Debezium Platform `3.8.0` from Quay OCI using `base/platform/values.yaml`.
- `lines 64–66`: Patches `debezium-operator`, `conductor`, and `stage` to enforce PSS `restricted` (`runAsNonRoot: true`, `allowPrivilegeEscalation: false`, `drop: ["ALL"]`, `RuntimeDefault`, plus explicit `runAsUser: 1000` for `stage`'s `USER node`).
- `line 68`: Applies the chosen Kustomize overlay (`overlays/kind-local` or `overlays/production`).
- **Omit / customize:**
  - If you **don't need Stage UI / Conductor** (pure Strimzi Kafka Connect mode), replace lines 56–66 with only the standalone `debezium-operator` chart.
  - Once upstream Helm adds native `securityContext` support, lines 64–66 can move into `values.yaml`.

#### Step `[7/7]` — Wait for Readiness (`lines 70–75`)
```bash
kubectl -n cdc-platform rollout status statefulset/postgres --timeout=180s
kubectl -n cdc-platform rollout status statefulset/mongodb --timeout=180s
kubectl -n cdc-platform rollout status statefulset/elasticsearch --timeout=240s
kubectl -n cdc-platform wait kafka/cdc-kafka --for=condition=Ready --timeout=300s
kubectl -n cdc-platform wait kafkaconnect/cdc-connect --for=condition=Ready --timeout=300s
```
- Blocks until every stateful DB, Kafka broker, and Kafka Connect worker is `Ready` before running the bootstrap step.
- **Customize:** Remove the `mongodb` or `elasticsearch` line if you removed that sink from your overlay.

#### Helper & MongoDB Bootstrap (`lines 77–101`)
```bash
k8s_secret() {
  kubectl -n cdc-platform get secret "$1" -o jsonpath="{.data.$2}" | base64 -d
}
MONGO_ADMIN_USER="$(k8s_secret mongodb-admin-secret username)"
MONGO_ADMIN_PW="$(k8s_secret mongodb-admin-secret password)"
MONGO_SINK_USER="$(k8s_secret mongodb-sink-secret username)"
MONGO_SINK_PW="$(k8s_secret mongodb-sink-secret password)"

kubectl -n cdc-platform exec -i mongodb-0 -- mongosh \
  --tls --tlsCAFile=/etc/mongo-tls/ca.crt --tlsAllowInvalidHostnames \
  --username "${MONGO_ADMIN_USER}" --password "${MONGO_ADMIN_PW}" \
  --authenticationDatabase admin --quiet <<EOF
try { rs.status(); } catch (e) { rs.initiate({_id:"rs0", members:[{_id:0, host:"mongodb-0.mongodb-headless.cdc-platform.svc.cluster.local:27017"}]}); }
for (let i = 0; i < 30 && !db.hello().isWritablePrimary; i++) { sleep(1000); }
const dbAudit = db.getSiblingDB("cdc_audit");
if (!dbAudit.getUser("${MONGO_SINK_USER}")) {
  dbAudit.createUser({ user: "${MONGO_SINK_USER}", pwd: "${MONGO_SINK_PW}", roles: [{ role: "readWrite", db: "cdc_audit" }] });
}
EOF
```
- `lines 78–87`: Helper function reads every credential **directly from Kubernetes `Secret`s in memory** (zero plaintext `.env` file).
- `lines 90–101`: Idempotently initiates MongoDB replica set `rs0`, polls up to 30s until `PRIMARY` is elected (avoids `NotWritablePrimary`), and creates least-privilege `debezium_mongo_sink` (`readWrite` on `cdc_audit` only).
- **Customize for 3-node prod:** Include all 3 members (`mongodb-0`, `mongodb-1`, `mongodb-2`) in `rs.initiate({ _id: "rs0", members: [...] })`, or omit if using MongoDB Atlas / Community Operator.

#### Elasticsearch Bootstrap (`lines 103–130`)
```bash
ES_ADMIN_PW="$(k8s_secret elasticsearch-admin-secret password)"
ES_SINK_USER="$(k8s_secret elasticsearch-sink-secret username)"
ES_SINK_PW="$(k8s_secret elasticsearch-sink-secret password)"

# 1. Customers index template (priority: 10)
kubectl -n cdc-platform exec -i elasticsearch-0 -- curl -fsS \
  --cacert /usr/share/elasticsearch/config/certs/ca.crt --resolve elasticsearch:9200:127.0.0.1 \
  -u "elastic:${ES_ADMIN_PW}" -X PUT "https://elasticsearch:9200/_index_template/search-customers" \
  -H "Content-Type: application/json" --data-binary @- < ./base/elasticsearch/index-template-customers.json

# 2. Orders index template (priority: 10)
kubectl -n cdc-platform exec -i elasticsearch-0 -- curl -fsS \
  --cacert /usr/share/elasticsearch/config/certs/ca.crt --resolve elasticsearch:9200:127.0.0.1 \
  -u "elastic:${ES_ADMIN_PW}" -X PUT "https://elasticsearch:9200/_index_template/search-orders" \
  -H "Content-Type: application/json" --data-binary @- < ./base/elasticsearch/index-template-orders.json

# 3. Least-privilege sink role (cluster: monitor; write/delete on search-* only)
kubectl -n cdc-platform exec -i elasticsearch-0 -- curl -fsS \
  --cacert /usr/share/elasticsearch/config/certs/ca.crt --resolve elasticsearch:9200:127.0.0.1 \
  -u "elastic:${ES_ADMIN_PW}" -X PUT "https://elasticsearch:9200/_security/role/debezium_es_sink_role" \
  -H "Content-Type: application/json" -d '{"cluster":["monitor"],"indices":[{"names":["search-*"],"privileges":["create_index","write","delete","view_index_metadata"]}]}'

# 4. Sink user bound to that role
kubectl -n cdc-platform exec -i elasticsearch-0 -- curl -fsS \
  --cacert /usr/share/elasticsearch/config/certs/ca.crt --resolve elasticsearch:9200:127.0.0.1 \
  -u "elastic:${ES_ADMIN_PW}" -X PUT "https://elasticsearch:9200/_security/user/${ES_SINK_USER}" \
  -H "Content-Type: application/json" -d "{\"password\":\"${ES_SINK_PW}\",\"roles\":[\"debezium_es_sink_role\"]}"
```
- Registers both `priority: 10` index templates, creates `debezium_es_sink_role` (strictly `cluster: ["monitor"]` + `search-*` indices—no `manage_index_templates` needed because `mapping.mode: "none"` is set), and binds `debezium_es_sink`. Uses `--resolve elasticsearch:9200:127.0.0.1` for strict TLS verification against `ca.crt`.
- **Omit / customize:** Skip if replacing Elasticsearch with another sink (e.g., Iceberg/MinIO → DuckDB), or duplicate the template call when adding a new index (e.g., `search-order-items`).

#### Final Summary Output (`lines 132–136`)
Prints UI URLs and the `kubectl get secret kafka-ui-auth ...` reminder—purely informational, safe to modify.

---

### 5.3 Line-by-Line Walkthrough of `scripts/generate-secrets.sh`

File: [generate-secrets.sh](./scripts/generate-secrets.sh) (154 lines). Every line is explained below, with customization/omission notes and standalone CLI equivalents.

#### Preamble & Idempotency Guard (`lines 1–22`)

| Lines | Code | Explanation | Can Omit / Customize? |
| :--- | :--- | :--- | :--- |
| `1–5` | Shebang + `set -euo pipefail` | Stops immediately on any error, unset variable, or failed pipe. | **Do not omit.** |
| `7–9` | `NAMESPACE`, `ROOT_DIR`, `SECRETS_DIR` | Defaults to `cdc-platform` (overridable via `CDC_NAMESPACE`), resolves repo root, sets `.secrets`. | Change only if renaming namespace or cert directory. |
| `11–12` | `mkdir -p "${SECRETS_DIR}/certs"` + `chmod 700` | Creates owner-only local directory for TLS certs (git-ignored by `.gitignore`). | Keep `700`. |
| `14–18` | `if [[ "${1:-}" != "--rotate" ]] && kubectl -n "${NAMESPACE}" get secret platform-db-secret` | **Idempotency guard:** skips regeneration if `platform-db-secret` already exists in Kubernetes, preventing accidental password mismatch against initialized PVCs. Pass `--rotate` to force regeneration. | Keep; rotate only with matching DB password/PVC reset. |
| `20–22` | `rand_pw()` | Generates 24-character random alphanumeric passwords (`openssl rand -base64 24 \| tr -d '/+=' \| cut -c1-24`). | Increase length if corporate policy requires (e.g., `32`). |

#### Internal Root CA & Service Certificates (`lines 24–59`)
```bash
# Root CA (lines 25–30) — created only if ca.key does not exist
openssl req -x509 -newkey rsa:4096 -sha256 -days 365 -nodes \
  -keyout .secrets/certs/ca.key -out .secrets/certs/ca.crt \
  -subj "/CN=cdc-internal-ca"
```
- `lines 32–50` (`gen_cert` helper): Generates a `2048`-bit RSA private key + CSR, attaches an X.509 v3 extension file (`basicConstraints=CA:FALSE`, `keyUsage=digitalSignature,keyEncipherment`, `extendedKeyUsage=serverAuth,clientAuth`, `subjectAltName=${san}`), signs with `ca.crt`/`ca.key` (`365` days, SHA-256), and deletes temporary `.csr`/`.ext` files.
- `lines 52–56`: Issues 5 service certificates with explicit SANs:
  - `gateway`: `DNS:platform.debezium.local,DNS:kafka-ui.local,DNS:localhost,IP:127.0.0.1`
  - `platform-postgres`: `DNS:platform-postgres,DNS:platform-postgres.cdc-platform.svc.cluster.local`
  - `source-postgres`: `DNS:postgres,DNS:postgres.cdc-platform.svc.cluster.local,DNS:localhost,IP:127.0.0.1`
  - `mongodb`: `DNS:mongodb,DNS:*.mongodb-headless.cdc-platform.svc.cluster.local,DNS:mongodb.cdc-platform.svc.cluster.local,DNS:localhost,IP:127.0.0.1`
  - `elasticsearch`: `DNS:elasticsearch,DNS:*.elasticsearch-headless.cdc-platform.svc.cluster.local,DNS:elasticsearch.cdc-platform.svc.cluster.local,DNS:localhost,IP:127.0.0.1`
- `lines 58–59`: Builds `mongodb.pem` (cert + key concatenated, required by MongoDB) and enforces `chmod 600` on all `.key` files and `mongodb.pem`.
- **Omit / customize:** Add your production hostname(s) to `gateway` SANs—or **skip lines 24–59 entirely** in production when using `cert-manager` (`Certificate` CRs). Notice `DNS:localhost,IP:127.0.0.1` is included so `kubectl port-forward` passes strict TLS verification in DBINE/DBX/Compass.

#### JVM PKCS12 Truststore (`lines 61–68`)
```bash
TRUST_PW="$(rand_pw)"
rm -f .secrets/certs/truststore.p12
keytool -importcert -noprompt -alias cdc-internal-ca \
  -file .secrets/certs/ca.crt \
  -keystore .secrets/certs/truststore.p12 \
  -storetype PKCS12 -storepass "${TRUST_PW}"
```
- Creates a PKCS12 truststore holding `ca.crt` so Kafka Connect's Elasticsearch Java client verifies our internal CA over HTTPS.
- **Omit if:** Elasticsearch uses a publicly trusted CA (Let's Encrypt / DigiCert) already in the JVM's default `cacerts`.

#### Random Credentials & Ephemeral Keyfile (`lines 70–82`)
- `lines 71–78`: Calls `rand_pw` for 8 distinct passwords (`PG_ADMIN_PW`, `PG_CDC_PW`, `PLATFORM_DB_PW`, `MONGO_ADMIN_PW`, `MONGO_SINK_PW`, `ES_ADMIN_PW`, `ES_SINK_PW`, `KAFKA_UI_PW`).
- `lines 79–82`: Creates the 756-byte MongoDB replica-set keyfile in `mktemp` with `chmod 600` and registers `trap 'rm -f "${MONGO_KEYFILE}"' EXIT` so it is **automatically deleted** when the script finishes.
- **Zero `.env` file:** Passwords stay solely in shell memory until applied to Kubernetes Secrets below.

#### Applying All 15 Kubernetes Secrets (`lines 84–154`)
- `line 85`: Ensures `cdc-platform` namespace exists idempotently (`--dry-run=client -o yaml | kubectl apply -f -`).
- `lines 87–152`: Applies **6 TLS/truststore Secrets** (`cdc-gateway-tls`, `platform-postgres-tls`, `source-postgres-tls`, `mongodb-tls`, `elasticsearch-tls`, `cdc-jvm-truststore`) and **9 credential/keyfile Secrets** (`platform-db-secret`, `source-postgres-admin-secret`, `source-postgres-cdc-secret`, `mongodb-admin-secret`, `mongodb-keyfile-secret`, `mongodb-sink-secret` including full `connection-uri`, `elasticsearch-admin-secret`, `elasticsearch-sink-secret`, `kafka-ui-auth`).
- **Standalone example** (rotating just one Secret manually, e.g., Kafka UI password):
  ```bash
  kubectl -n cdc-platform create secret generic kafka-ui-auth \
    --from-literal=username=cdc-viewer \
    --from-literal=password="$(openssl rand -base64 24 | tr -d '/+=' | cut -c1-24)" \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n cdc-platform rollout restart deploy/kafka-ui
  ```
- **Omit in prod:** Replace lines 84–152 with External Secrets Operator (`overlays/production/external-secrets.yaml`) backed by HashiCorp Vault / AWS Secrets Manager / GCP Secret Manager.

---

### 5.4 Line-by-Line Walkthrough of `scripts/test-cdc-events.sh`

File: [test-cdc-events.sh](./scripts/test-cdc-events.sh) (120 lines). Executes a live `INSERT → UPDATE → INSERT order → DELETE` cycle and verifies Kafka envelopes, MongoDB sync, and transformed/PII-masked Elasticsearch indices.

#### Preamble & In-Memory Secret Loading (`lines 1–22`)

| Lines | Code | Explanation | Can Omit / Customize? |
| :--- | :--- | :--- | :--- |
| `1–7` | Shebang + `set -euo pipefail` | Strict bash error handling. | Keep as-is. |
| `9–10` | `ROOT_DIR`, `NAMESPACE="${CDC_NAMESPACE:-cdc-platform}"` | Sets namespace (overridable via env var). | Change if targeting another namespace. |
| `11–18` | `k8s_secret()` + 5 vars | Reads `source-postgres-admin-secret`, `mongodb-sink-secret`, and `elasticsearch-admin-secret` **directly from Kubernetes `Secret`s** into memory (no `.env` file needed). | Keep. |
| `20–22` | `RUN_ID="$(date +%s)"`, `TEST_EMAIL`, `TEST_NAME` | Timestamped unique email so every test run produces distinct, unmistakable CDC events without colliding with prior runs. | Customize pattern if desired. |

#### Step `[1/4]` — PostgreSQL `INSERT → UPDATE → ORDER → DELETE` (`lines 24–46`)
```bash
PG_ADMIN_USER="$(kubectl -n cdc-platform get secret source-postgres-admin-secret -o jsonpath='{.data.username}' | base64 -d)"
PG_ADMIN_PW="$(kubectl -n cdc-platform get secret source-postgres-admin-secret -o jsonpath='{.data.password}' | base64 -d)"
kubectl -n cdc-platform exec -i postgres-0 -- env PGPASSWORD="${PG_ADMIN_PW}" \
  psql -v ON_ERROR_STOP=1 -U "${PG_ADMIN_USER}" -d commerce <<'SQL'
INSERT INTO public.customers (full_name, email, phone, tier, internal_notes)
VALUES ('Manual Test', 'manual.test@example.com', '+1-555-0142', 'GOLD', 'SECRET_INTERNAL_DO_NOT_INDEX');
UPDATE public.customers SET tier = 'PLATINUM', updated_at = NOW() WHERE email = 'manual.test@example.com';
INSERT INTO public.orders (customer_id, status, total_amount, currency, shipping_city)
SELECT customer_id, 'PAID', 249.95, 'USD', 'Seattle' FROM public.customers WHERE email = 'manual.test@example.com';
DELETE FROM public.customers WHERE email = 'manual.test@example.com';
SQL
```
- `lines 27–29`: Triggers `op: "c"` (`before: null`, `after.tier: "GOLD"`).
- `lines 31–34`: Triggers `op: "u"` (`before.tier: "GOLD"`, `after.tier: "PLATINUM"` — proves `REPLICA IDENTITY FULL` works).
- `lines 36–39`: Inserts a child order with `status = 'PAID'` (Pipeline 2 renames `status` → `order_status`).
- `lines 41–42`: Triggers `op: "d"` (`before.tier: "PLATINUM"`, `after: null` + Kafka tombstone) **and** cascades delete to the child order via `ON DELETE CASCADE`.
- `lines 45–46`: Waits `10s` for `pg-source-cdc` and both Kafka Connect sinks to propagate.
- **Customize:** Comment out step 4 (`DELETE`) if you want the test customer and order to **stay** in PostgreSQL, MongoDB, and Elasticsearch for manual browsing!

#### Step `[2/4]` — Kafka Envelope Assertion (`lines 48–95`)
- `lines 49–51`: Copies `cdc-kafka-cluster-ca-cert` (`ca.crt`) to `/tmp/kafka-ca.crt` inside `cdc-kafka-controllers-0` and reads `kafka-ui-readonly`'s `sasl.jaas.config` from Kubernetes.
- `lines 54–65`: Loops across partitions `0`, `1`, `2` using `kafka-console-consumer.sh --partition "${part}" --offset earliest --timeout-ms 3000` (no consumer group created, so it works with **strict read-only Kafka ACLs**!).
- `lines 65–95`: Embedded Python script filters messages matching `TEST_EMAIL`, prints compact JSON showing `op`, `before_tier`, `after_tier`, and `source` (`db`, `schema`, `table`, `txId`, `lsn`), and **asserts all three operations `("c", "u", "d")` are present** (exits non-zero on failure!).
- **Customize:** If you change `partitions` on `cdc.pg.public.customers` (e.g., to `6`), update `for part in 0 1 2` to match (e.g., `0 1 2 3 4 5`).

#### Step `[3/4]` — MongoDB Verification (`lines 97–108`)
- Connects to `mongodb-0` with least-privilege `debezium_mongo_sink` over TLS (`--tlsCAFile`, `--tlsAllowInvalidHostnames`), prints collection names, document counts for `cdc_pg_public_customers` and `cdc_pg_public_orders`, and displays the latest order document.
- **Omit if:** MongoDB sink is disabled.

#### Step `[4/4]` — Elasticsearch Verification (`lines 110–120`)
- Queries `search-customers-v1` and `search-orders-v1` over strict TLS (`--cacert`, `--resolve elasticsearch:9200:127.0.0.1`), sorted newest-first (`size=5`), so you can confirm `email` / `phone` = `"***REDACTED***"`, `internal_notes` is stripped, `order_status` is renamed, and `__op` / `__table` / `__deleted` / `ingested_by` / `environment` are stamped.
- **Omit if:** Elasticsearch sink is disabled (or swap for a DuckDB/Iceberg query check if using the lakehouse alternative).

---

### 5.5 Full Deploy & End-to-End Test Commands

![End-to-End Deployment Sequence](./docs/images/deploy-order-lifecycle.jpg)

```bash
# 1. Deploy core CDC stack + OIDC (Keycloak 26 + oauth2-proxy) + auto-register Conductor UI catalog
#    (defaults: overlay=kind-local, kind-cluster-name=local-k8s)
./scripts/deploy.sh kind-local local-k8s

# 2. Optional local production-hardening add-ons (see Sections 6.1 & 6.2)
#    Install cert-manager -> apply base/cert-manager -> append Root CA to cdc-jvm-truststore -> restart StatefulSets & Connect
#    Install Vault + ESO 3.0 (--timeout 10m) -> configure KV v2 + K8s JWT auth -> apply base/vault-eso + ExternalSecrets

# 3. Run INSERT -> UPDATE -> DELETE test across PostgreSQL, Kafka, MongoDB, and Elasticsearch
./scripts/test-cdc-events.sh

# Deadlock-free clean teardown (clears orphaned Strimzi topic finalizers automatically)
./scripts/teardown.sh kind-local
```

> **Note:** [deploy.sh](./scripts/deploy.sh) now automatically invokes [setup-oidc-secrets.sh](./scripts/setup-oidc-secrets.sh), deploys `base/oidc`, and runs [register-conductor-ui.sh](./scripts/register-conductor-ui.sh) so **`https://platform.debezium.local/pipeline`** shows `pg-source-cdc` (`RUNNING`), `postgres-commerce`, `kafka-cdc-cluster`, and `cdc-secrets` right after deploy. You can also run `./scripts/register-conductor-ui.sh` standalone anytime (idempotent; reads credentials strictly from Kubernetes Secrets).

### 5.6 Host-Machine Access via `kubectl port-forward`

```bash
# PostgreSQL (Source) — host=127.0.0.1 port=5432 db=commerce sslmode=require
kubectl -n cdc-platform port-forward svc/postgres 5432:5432

# MongoDB (Sink 1) — add directConnection=true, tls=true, CA=.secrets/certs/ca.crt, Allow Invalid Hostnames
kubectl -n cdc-platform port-forward svc/mongodb 27017:27017

# Elasticsearch (Sink 2) — https://localhost:9200, user=elastic, CA=.secrets/certs/ca.crt
kubectl -n cdc-platform port-forward svc/elasticsearch 9200:9200
```

Quick `curl` check for transformed & PII-masked Elasticsearch docs:
```bash
ES_ADMIN_PW="$(kubectl -n cdc-platform get secret elasticsearch-admin-secret -o jsonpath='{.data.password}' | base64 -d)"
curl --cacert .secrets/certs/ca.crt -u "elastic:${ES_ADMIN_PW}" \
  "https://localhost:9200/search-customers-v1/_search?size=20&sort=customer_id:desc&pretty"
```

### 5.7 Debezium 3.8 & Strimzi 1.4.0 Gotchas (Verified Live)

| Topic | Verified Fix in This Repo |
| :--- | :--- |
| **Apple Silicon (`arm64`)** | `platform-conductor:3.8.0` and `platform-stage:3.8.0` are `linux/amd64`-only; `deploy.sh` pre-pulls with `--platform linux/amd64` and loads via `kind load`. |
| **Image vs. Plugin Tags** | Container images use `:3.8.0`; Maven JARs in `Dockerfile` use `3.8.0.Final`. |
| **Strimzi `1.4.0` / Kafka `4.4.0`** | Top-level `groupId` / `*StorageTopic`, additional mounts under `/mnt/`, auto `metadataVersion`. |
| **OTel Header Conflict** | `OTEL_INSTRUMENTATION_KAFKA_ENABLED=false` prevents plain-text `traceparent` headers from breaking `header.converter=JsonConverter` (`schemas.enable=true`). |
| **Truststore Env Order** | `ES_TRUSTSTORE_PASSWORD` must appear **before** `KAFKA_OPTS` for `$(VAR)` expansion. |
| **Heartbeat Topic & Role** | Declare `__debezium-heartbeat.cdc.pg`, grant ACL prefix `__debezium-heartbeat.`, and grant `INSERT, UPDATE` on `public.debezium_heartbeat`. |
| **MongoDB Keyfile & Sink 3.8** | `fix-keyfile-perms` initContainer (`chmod 400`), `--tlsAllowConnectionsWithoutCertificates`, `timeoutSeconds: 5` probe, class `io.debezium.connector.mongodb.MongoDbSinkConnector`, `sink.database: "cdc_audit"`, `delete.enabled: "true"`. |
| **Elasticsearch Sink 3.8** | `mapping.mode: "none"` + `priority: 10` index templates prevents `keyword` vs `text_with_keyword` collision. |
| **Fresh-Cluster Bootstrap Races** | `deploy.sh` retries `base/namespace` (for `serviceaccounts/default` creation race right after cluster boot) and runs `strimzi.io/restart-task="0"` on all 3 sink connectors after MongoDB/ES users are bootstrapped (avoids `401` handshake failures). |
| **MongoDB Combined PEM Key** | `generate-secrets.sh` writes both `mongodb.pem` and `tls-combined.pem` into `mongodb-tls` so `mongodb-0` starts cleanly both before and after `cert-manager` (`CombinedPEM`) is installed. |
| **Dual-CA JVM Truststore** | When installing `cert-manager` *after* `deploy.sh`, append `cdc-root-ca-secret`'s `ca.crt` into `cdc-jvm-truststore` (`truststore.p12`) so Kafka Connect continues trusting `elasticsearch-tls` after rotation (see Section 6.1). |
| **Conductor UI Linking & Auto-Registration** | [register-conductor-ui.sh](./scripts/register-conductor-ui.sh) registers `cdc-secrets`, `postgres-commerce`, `kafka-cdc-cluster`, and `pg-source-cdc` directly against `conductor:8080` (works behind OIDC), labels `debezium.io/conductor-id: "1"`, and clears the one-time SSA `409 Conflict` against `kubectl-client-side-apply` so Stage UI shows **`RUNNING`**. `platform-postgres` enables `wal_level=logical`. |
| **`oauth2-proxy` `/api/` Trailing Slash** | `--upstream=http://conductor.cdc-platform.svc.cluster.local:8080/api/` **must** include the trailing slash; without it, `/api/pipelines` falls through to `stage:3000` (`index.html`) and Stage shows *"Failed to load Pipelines"*. |
| **Strimzi Teardown Finalizer Deadlock** | [teardown.sh](./scripts/teardown.sh) deletes non-blockingly (`--wait=false`), uninstalls Helm releases, and clears orphaned `strimzi.io/topic-operator` finalizers so `cdc-platform` never hangs in `Terminating`. |
| **Minimum Local VM Sizing** | Running the full stack + add-ons together requires **at least 4 vCPUs and 12 GB RAM** in your Docker/Kiri VM (`~/.kiri/vm.json`); 2 vCPUs / 8 GB causes control-plane & probe timeouts. |

### 5.8 Local Kind vs True Production Readiness Checklist

![Local Kind vs. Cloud Production Blueprint](./docs/images/local-vs-prod-blueprint.jpg)

| Area | Status in Local Kind | Remaining Delta for Cloud Prod |
| :--- | :--- | :--- |
| **Automated TLS PKI** | **Implemented & verified** (`cert-manager v1.22.0`, ECDSA Root CA + 6 `Certificate`s) | Swap `cdc-ca-issuer` for Let's Encrypt ACME / Vault PKI; remove `tlsAllowInvalidHostnames` on MongoDB probes. |
| **Secrets Management** | **Implemented & verified** (HashiCorp Vault `2.2.2` KV v2 + ESO `3.0.0` `v1` + K8s JWT auth w/ `audience=vault`, `9/9 SecretSynced`) | Replace single-node Vault dev mode (`inmem`) with Vault HA Raft + TLS + KMS auto-unseal (or cloud Secrets Manager). |
| **OIDC Authentication** | **Implemented & verified** (**Keycloak `26.5.0`** realm `debezium-cdc` + `oauth2-proxy v7.15.6` PKCE `S256` protecting Stage UI & `/api`) | Back Keycloak `start` with HA PostgreSQL + TLS (or point `oauth2-proxy` straight at Okta / Microsoft Entra ID / corporate IdP). |
| **Digest Pinning** | **Implemented** (`@sha256` digests pinned in [kustomization.yaml](./overlays/production/kustomization.yaml)) | Add Trivy vulnerability scanning & Cosign signature verification in CI/CD; publish `cdc-kafka-connect` to a private registry. |
| **Conductor OTel Noise** | **Applied live** (`conductor.otel.enabled: false` in [values.yaml](./base/platform/values.yaml)) | — |
| **Air-Gapped Catalog** | Open `world:443` rule on `conductor` for official descriptors | Mount `debezium-descriptors:3.8.0` offline or restrict with Cilium `toFQDNs`. |
| **Prometheus / Alertmanager / Grafana** | *Intentionally omitted in local Kind* | Deploy `kube-prometheus-stack`, flip `monitoring.prometheus.serviceMonitor.enabled: true`, scrape `otel-collector:8889` & JMX `:9404`, and alert on WAL lag / `MilliSecondsBehindSource` / `FAILED` tasks / DLQ `> 0`. |
| **Analytics Alternative** | Optional | See Section 4 of [REQUIREMENTS.md](./REQUIREMENTS.md) for **Apache Iceberg / Parquet on MinIO → DuckDB**. |

---

## Part 6: Local Production-Hardening Add-Ons (TLS, Vault/ESO, OIDC, Digests)

The add-ons below close the local `overlays/production` gaps without requiring Prometheus/Alertmanager/Grafana. All manifests are modular and live under `base/cert-manager/`, `base/vault-eso/`, `base/oidc/`, and `overlays/production/`.

### 6.1 Automated TLS with `cert-manager` (`base/cert-manager/`)

File: [issuers.yaml](./base/cert-manager/issuers.yaml)

**Why we need `cert-manager` + local CA `ClusterIssuer`:**
- **Eliminates manual OpenSSL scripts & outages:** Hand-generated certs from `scripts/generate-secrets.sh` never renew automatically—an expired TLS cert silently breaks Gateway HTTPS, PostgreSQL replication, MongoDB, and Elasticsearch.
- **Short-lived rotating keys:** `cdc-gateway-tls` expires every `30d` (auto-renews `10d` before expiry) and DB certs expire every `90d` (`15d` renewal window), limiting blast radius if a private key leaks.
- **Drop-in cloud parity:** Switching from local Kind to production requires changing **one line** (`issuerRef` from `cdc-ca-issuer` to a Let's Encrypt ACME or Vault PKI `ClusterIssuer`)—every `Certificate` and workload stays identical.
- **Automatic format handling:** `additionalOutputFormats: [{type: CombinedPEM}]` generates `tls-combined.pem` natively for MongoDB without custom concat scripts.

![cert-manager Automated TLS & Local CA Chain](./docs/images/cert-manager-tls-flow.jpg)

```bash
helm repo add jetstack https://charts.jetstack.io --force-update
helm upgrade --install cert-manager jetstack/cert-manager \
  --namespace cert-manager --create-namespace \
  --set crds.enabled=true \
  --set resources.requests.cpu=20m --set resources.requests.memory=64Mi --set resources.limits.memory=192Mi \
  --set webhook.resources.requests.cpu=10m --set webhook.resources.requests.memory=32Mi --set webhook.resources.limits.memory=96Mi \
  --set cainjector.resources.requests.cpu=20m --set cainjector.resources.requests.memory=64Mi --set cainjector.resources.limits.memory=192Mi \
  --wait --timeout 5m

kubectl apply -k base/cert-manager

# Append cert-manager Root CA to cdc-jvm-truststore so Kafka Connect trusts rotated ES certs too
TMP_DIR="$(mktemp -d)" && trap 'rm -rf "${TMP_DIR}"' EXIT
TRUST_PW="$(kubectl -n cdc-platform get secret cdc-jvm-truststore -o jsonpath='{.data.password}' | base64 -d)"
kubectl -n cdc-platform get secret cdc-jvm-truststore -o jsonpath='{.data.truststore\.p12}' | base64 -d > "${TMP_DIR}/truststore.p12"
kubectl -n cert-manager get secret cdc-root-ca-secret -o jsonpath='{.data.ca\.crt}' | base64 -d > "${TMP_DIR}/cm-ca.crt"
keytool -delete -alias cdc-cert-manager-ca -keystore "${TMP_DIR}/truststore.p12" -storetype PKCS12 -storepass "${TRUST_PW}" >/dev/null 2>&1 || true
keytool -importcert -noprompt -alias cdc-cert-manager-ca -file "${TMP_DIR}/cm-ca.crt" -keystore "${TMP_DIR}/truststore.p12" -storetype PKCS12 -storepass "${TRUST_PW}" >/dev/null
kubectl -n cdc-platform create secret generic cdc-jvm-truststore \
  --from-file=truststore.p12="${TMP_DIR}/truststore.p12" \
  --from-literal=password="${TRUST_PW}" \
  --dry-run=client -o yaml | kubectl apply -f -

# Restart StatefulSets & Connect so running processes load the newly issued cert-manager leaf certs
# (without this, mounted ca.crt updates before mongod reloads its in-memory cert -> self-signed chain error)
kubectl -n cdc-platform rollout restart statefulset/mongodb statefulset/elasticsearch statefulset/postgres statefulset/platform-postgres
kubectl -n cdc-platform delete pod cdc-connect-connect-0
```

- Bootstraps an internal ECDSA P-256 Root CA (`ClusterIssuer/selfsigned-bootstrap-issuer` → `Certificate/cdc-root-ca` → `ClusterIssuer/cdc-ca-issuer`).
- Automatically issues and rotates **5 leaf `Certificate`s** in `cdc-platform`: `cdc-gateway-tls` (30d), `platform-postgres-tls` (90d), `source-postgres-tls` (90d), `elasticsearch-tls` (90d), and `mongodb-tls` (90d, with `additionalOutputFormats: [{type: CombinedPEM}]` generating `tls-combined.pem` used by [mongodb.yaml](./base/mongodb/mongodb.yaml)).
- Export the CA cert anytime for `curl --cacert` or macOS Keychain:
  ```bash
  kubectl -n cdc-platform get secret cdc-gateway-tls -o jsonpath='{.data.ca\.crt}' | base64 -d > cdc-cm-ca.crt
  ```

### 6.2 HashiCorp Vault + External Secrets Operator `v1` (`base/vault-eso/`)

Files: [cluster-secret-store.yaml](./base/vault-eso/cluster-secret-store.yaml), [external-secrets.yaml](./overlays/production/external-secrets.yaml)

**Why we need External Secrets Operator (ESO) + Vault wired to the 9 `ExternalSecret`s:**
- **Single source of truth (never Git, never `.env`):** Passwords, connection URIs, and the MongoDB replica-set keyfile live in Vault KV v2 (`secret/cdc/*`), never on laptops or in Git commits.
- **Zero static Vault tokens in Kubernetes:** ESO authenticates via `ServiceAccount/external-secrets-sa` using a projected K8s JWT bound to **`audience: vault`** and least-privilege policy `cdc-eso-read` (`read` only on `secret/data/cdc/*`).
- **Automated sync & rotation:** All **9 `ExternalSecret`s** reconcile on a schedule (`1h` for DB/UI credentials, `24h` for the MongoDB keyfile)—updating a secret in Vault automatically propagates into `cdc-platform`'s `aescbc`-encrypted etcd Secrets without re-running scripts.
- **Auditability & revocation:** Vault provides an audit log of *which* workload read *which* secret and lets you revoke access instantly in an incident.
- **Same contract locally and in cloud:** Swapping Vault dev mode for Vault HA Raft + KMS auto-unseal (or AWS Secrets Manager / GCP Secret Manager) leaves all **9 `ExternalSecret` manifests** and every pod unchanged.

![HashiCorp Vault + External Secrets Operator (v1) Flow](./docs/images/vault-eso-secrets-flow.jpg)

```bash
helm repo add hashicorp https://helm.releases.hashicorp.com --force-update
helm repo add external-secrets https://charts.external-secrets.io --force-update
helm upgrade --install vault hashicorp/vault --version 0.35.0 \
  --namespace vault --create-namespace \
  --set server.dev.enabled=true \
  --set server.resources.requests.cpu=25m --set server.resources.requests.memory=64Mi --set server.resources.limits.memory=256Mi \
  --set injector.enabled=false --set csi.enabled=false --wait

helm upgrade --install external-secrets external-secrets/external-secrets --version 3.0.0 \
  --namespace external-secrets --create-namespace \
  --set installCRDs=true \
  --set resources.requests.cpu=20m --set resources.requests.memory=64Mi --set resources.limits.memory=192Mi \
  --set webhook.resources.requests.cpu=10m --set webhook.resources.requests.memory=32Mi --set webhook.resources.limits.memory=96Mi \
  --set certController.resources.requests.cpu=10m --set certController.resources.requests.memory=32Mi --set certController.resources.limits.memory=96Mi \
  --wait --timeout 10m

# Apply ServiceAccount + ClusterSecretStore + all 9 ExternalSecrets (after enabling Vault KV v2 + K8s auth)
kubectl apply -k base/vault-eso
kubectl wait --for=condition=Ready clustersecretstore/cluster-vault-store --timeout=60s
kubectl apply -f overlays/production/external-secrets.yaml
```

- **Important ESO `3.0.0` note:** Uses **`external-secrets.io/v1`** (legacy `v1beta1` was removed in ESO v3).
- **Zero static Vault tokens in ESO:** `ClusterSecretStore/cluster-vault-store` authenticates using `ServiceAccount/external-secrets-sa` JWT with bound claim **`audience: vault`** and least-privilege policy `cdc-eso-read` (`read` only on `secret/data/cdc/*`).
- All **9 `ExternalSecret`s** sync from Vault KV v2 path `secret/cdc/*` (`SecretSynced | True`).
- *(Caution: Vault dev mode uses in-memory storage and resets on pod restart — strictly for local Kind testing. In cloud production, deploy Vault HA Raft + TLS + KMS auto-unseal and pass your own root/init workflow.)*

### 6.3 OIDC Authentication with Keycloak 26 + `oauth2-proxy` (`base/oidc/`)

> **Deep-Dive Guide:** See **[KEYCLOAK.md](./KEYCLOAK.md)** for full hand-drawn diagrams explaining Realms, Clients, Client Scopes, Roles, Groups/RBAC, PKCE `S256` & JWT anatomy, Kafka UI SSO, and Production HA.

Files: [keycloak.yaml](./base/oidc/keycloak.yaml), [oauth2-proxy.yaml](./base/oidc/oauth2-proxy.yaml), [setup-oidc-secrets.sh](./scripts/setup-oidc-secrets.sh)

**What Keycloak protects today:**

| System | Protected by Keycloak? | Auth Mechanism Used Right Now |
| :--- | :--- | :--- |
| **Debezium Stage UI & Conductor `/api/`** | **Yes** | Keycloak `debezium-cdc` realm + `oauth2-proxy` (`PKCE S256`) |
| **Kafka UI (`https://kafka-ui.local`)** | Not yet *(optional SSO in [KEYCLOAK.md](./KEYCLOAK.md#6-adding-a-second-app-eg-kafka-ui-sso))* | Built-in `LOGIN_FORM` (`Secret/kafka-ui-auth`) |
| **Kubernetes (`kubectl`)** | No *(keep break-glass admin!)* | Kind admin client-cert kubeconfig (`kind-local-k8s`) |
| **PostgreSQL / MongoDB / ES / Kafka brokers** | No *(service-to-service)* | Vault + ESO DB secrets & Strimzi `KafkaUser` (`SCRAM-SHA-512` + TLS) |

**Why we need OIDC in front of Debezium Platform Stage UI & `/api`:**
- **Closes anonymous admin access:** Out of the box, Stage UI (`https://platform.debezium.local`) and Conductor's control-plane API (`/api/*`) accept **unauthenticated** requests—anyone reaching the Gateway could create, modify, or delete CDC pipelines.
- **Defense in depth with PKCE `S256`:** `oauth2-proxy` enforces login before forwarding *any* request to `stage:3000` or `conductor:8080`, uses PKCE `S256` to prevent auth-code interception, and issues an `HttpOnly`, `Secure`, `SameSite=Lax` session cookie (`_debezium_oidc`, `8h`).
- **Gateway + eBPF enforcement:** `allow-gateway-ingress` removes direct Envoy access to `stage:3000` and `conductor:8080`, so traffic **cannot bypass** OIDC even inside the cluster.

**Why Keycloak 26 (Industry #1 Self-Hosted IdP) vs. Dex vs. Cloud SaaS IdP?**

| Criteria | **Keycloak 26** *(Active Here)* | Dex | Okta / Microsoft Entra ID |
| :--- | :--- | :--- | :--- |
| **Industry Standard** | **#1 self-hosted IAM** (CNCF Incubating) | Lightweight K8s OIDC broker | Most common in cloud enterprises |
| **Admin UI / MFA / RBAC** | **Full Admin Console**, roles (`cdc-admin`, `cdc-viewer`), MFA, LDAP/SAML | YAML config only (no UI/MFA) | Managed SaaS |
| **Memory Footprint** | ~400–700 MiB (fits easily on `4 vCPU / 12 GiB`) | ~40 MiB | 0 (external) |
| **Database** | H2 (`start-dev` local) / **PostgreSQL HA** (prod) | Stateless / CRDs | Managed |

![OIDC Login Flow: Keycloak + oauth2-proxy (PKCE S256)](./docs/images/oidc-keycloak-oauth2-proxy-flow.jpg)

```bash
chmod +x scripts/setup-oidc-secrets.sh
./scripts/setup-oidc-secrets.sh
kubectl apply -k base/oidc
kubectl apply -f base/gateway/gateway.yaml
kubectl apply -f base/network-policies/network-policies.yaml
```

- **Zero hardcoded credentials in Git:** [setup-oidc-secrets.sh](./scripts/setup-oidc-secrets.sh) generates random passwords and client secrets directly into Kubernetes Secrets (`oidc-admin-credentials`, `keycloak-admin-secret`, `oidc-client-secret`, `keycloak-realm-config`).
- **Served on the existing hostname:** IdP runs at `https://platform.debezium.local/auth` (realm `debezium-cdc`), and Admin Console is at `https://platform.debezium.local/auth/admin/` — zero extra `/etc/hosts` entries needed.
- **No hairpinning:** `oauth2-proxy` uses `--skip-oidc-discovery=true`, public `--login-url=https://platform.debezium.local/auth/realms/debezium-cdc/protocol/openid-connect/auth`, internal `--redeem-url` / `--oidc-jwks-url` (`http://keycloak.cdc-platform.svc.cluster.local:8080/auth/realms/debezium-cdc/protocol/openid-connect/...`), `--upstream=http://conductor.cdc-platform.svc.cluster.local:8080/api/` (trailing slash required!), and **PKCE `S256`**.
- **Zero-Trust NetworkPolicy:** `allow-gateway-ingress` removes direct external access to `stage:3000` and `conductor:8080`; Envoy can reach **only** `oauth2-proxy:4180`, `keycloak:8080`, and `kafka-ui:8080`.
- Unauthenticated `GET /` redirects `302` → Keycloak login; unauthenticated `GET /api/pipelines` returns `401`.

### 6.4 Immutable `@sha256` Digest Pinning & `conductor.otel.enabled: false`

**Why we need `@sha256` image digest pinning (0 MiB overhead):**
- **Tags are mutable:** A tag like `mongo:8.0.6` or `postgres:17.4-alpine` can be silently overwritten upstream (or tampered with in a registry compromise). Two nodes or environments pulling the same tag at different times can run **different binaries**.
- **Deterministic, reproducible rollouts & rollbacks:** Pinning `@sha256:<manifest-digest>` guarantees bit-for-bit identical containers across dev, staging, and prod—and ensures a rollback runs the exact previously tested image.
- **Supply-chain readiness:** Vulnerability scanners (**Trivy**) and cryptographic image signers (**Cosign**) bind attestations to the immutable `@sha256` digest, not a floating tag.

**Why we need `conductor.otel.enabled: false`:**
- **Eliminates noisy false-positive errors:** By default, Debezium Conductor (`values.yaml`) tries to push OpenTelemetry gRPC traces to `localhost:4317` every 60s. Because there is no OTel sidecar in the Conductor pod (and Prometheus/Alertmanager/Grafana are intentionally omitted locally), it logs harmless `Connection refused` spam on every interval.
- **Higher-signal logs:** Turning it off keeps Conductor's Quarkus logs clean so *real* errors (DB loss, descriptor failures, CRD reconciliation issues) stand out immediately.
- **Zero cost to re-enable later:** Once Prometheus + an OTel endpoint/sidecar are deployed, flip `conductor.otel.enabled: true` and point the OTLP endpoint at `otel-collector.cdc-platform.svc.cluster.local:4317`.

![Immutable @sha256 Digest Pinning & Conductor OTel Fix](./docs/images/digest-pinning-otel-fix.jpg)

[kustomization.yaml](./overlays/production/kustomization.yaml) pins verified upstream manifest digests via Kustomize `images:` for `postgres`, `mongo`, `elasticsearch`, `kafka-ui`, `otel-collector`, `keycloak`, and `oauth2-proxy` (leaving `local/cdc-kafka-connect:3.8.0` for your signed private registry image digest in CI/CD).

Verify rendering anytime:
```bash
kubectl kustomize overlays/production | grep -E "image:.*@sha256" | sort -u
```

### 6.5 Restoring Source & Sink Pods

Source (`postgres-0`, `pg-source-cdc`) and sinks (`mongodb-0`, `elasticsearch-0`) were cleanly scaled to `0` while keeping all 6 PVCs `Bound` and connectors `STOPPED`. To bring them back (when Docker VM RAM is increased to 12–16 GiB):

```bash
kubectl -n cdc-platform scale statefulset/postgres statefulset/mongodb statefulset/elasticsearch --replicas=1
kubectl apply -f base/pipelines/01-pg-source-debezium.yaml
kubectl -n cdc-platform label debeziumserver pg-source-cdc debezium.io/conductor-id="1" --overwrite
for c in mongodb-sink-audit-envelope elasticsearch-sink-customers elasticsearch-sink-orders; do
  kubectl -n cdc-platform patch kafkaconnector "$c" --type=merge -p '{"spec":{"state":"running"}}'
done
```

---

## Part 7: Live UI Screenshots

Captured live from the running hardened Kind cluster (`local-k8s`, `4 vCPUs / 12 GiB RAM`) behind Cilium Gateway API TLS and Dex OIDC (`PKCE S256`).

### 7.1 Debezium Platform Stage UI (`https://platform.debezium.local`)

**Pipelines** — `pg-source-cdc` (`postgres-commerce` → `kafka-cdc-cluster`) synced to **`Running`**:

![Stage UI Pipelines List](./docs/images/screenshots/stage-pipelines.png)

**Pipeline Overview** — composition graph, PostgreSQL source config (`${file:/debezium/external/cdc-secrets/pg_cdc_password}` secret ref, zero plaintext password), and Kafka destination (`SASL_SSL`, `SCRAM-SHA-512`, `lz4`, `enable.idempotence: true`):

![Stage UI Pipeline Details](./docs/images/screenshots/stage-pipelines-details.png)

**Sources List** — `postgres-commerce` (`PostgreSQL Connector`, active in 1 pipeline):

![Stage UI Sources List](./docs/images/screenshots/stage-source.png)

**Source Details** — Debezium `3.8.0.Final` schema-driven form (`pgoutput`, `debezium_pg_cdc_slot`, `cdc_publication`):

![Stage UI Source Details](./docs/images/screenshots/stage-source-details.png)

**Destinations List** — `kafka-cdc-cluster` (`Kafka Server Sink`, active in 1 pipeline):

![Stage UI Destinations List](./docs/images/screenshots/stage-destination.png)

**Destination Details** — Kafka producer configuration (`SASL_SSL`, `SCRAM-SHA-512`, `acks=all`, `lz4`):

![Stage UI Destination Details](./docs/images/screenshots/stage-destination-details.png)

### 7.2 Kafbat Kafka UI (`https://kafka-ui.local`)

**Topics** — declarative CDC topics (`cdc.pg.public.*`), heartbeat topics, Kafka Connect internal topics, and DLQs (`dlq.elasticsearch-sink`, `dlq.mongo-sink`) with `0` out-of-sync replicas:

![Kafka UI Topics](./docs/images/screenshots/kafka-topics.png)

**CDC Message Envelope** — live `cdc.pg.public.customers` event showing full `payload.before` (`tier: "GOLD"`) and `payload.after` (`op`, `source` in envelope):

![Kafka UI CDC Message Envelope](./docs/images/screenshots/kafka-message.png)

**Consumers** — all 3 Kafka Connect sink consumer groups **`STABLE`**:

![Kafka UI Consumers](./docs/images/screenshots/kafka-consumers.png)

**Kafka Connect** — **`3` Connectors**, **`0` Failed Connectors**, **`0` Failed Tasks**, all 3 sink connectors **`RUNNING` (`1 of 1`)**:

![Kafka UI Kafka Connect Connectors](./docs/images/screenshots/kafka-connect.png)

### 7.3 Debezium Stage UI — Transforms (`https://platform.debezium.local/transform`)

**Transforms List** — all 6 Debezium / Kafka `3.8.0.Final` SMTs registered in Conductor (mirrors the active ES Sink chain in [03-es-sink-connector.yaml](./base/pipelines/03-es-sink-connector.yaml); intentionally unattached to `pg-source-cdc` so Kafka keeps raw `before`/`after`/`source`/`op` envelopes):

![Stage UI Transforms List](./docs/images/screenshots/stage-transfermations.png)

**`mask-customer-pii` (`MaskField$Value`)** — redacts `email` and `phone` to `***REDACTED***`:

![Transform mask-customer-pii](./docs/images/screenshots/mask-customer-pii.png)

**`drop-internal-notes` (`ReplaceField$Value`)** — excludes `internal_notes` from search indexing:

![Transform drop-internal-notes](./docs/images/screenshots/stage-transfermation-drop-field.png)

**`rename-order-status` (`ReplaceField$Value`)** — renames `status` → `order_status`:

![Transform rename-order-status](./docs/images/screenshots/stage-transformation-replace-field.png)

**`stamp-lineage-source` (`InsertField$Value`)** — stamps `ingested_by: debezium-3.8`:

![Transform stamp-lineage-source](./docs/images/screenshots/stage-transformation-insert-field.png)

### 7.4 Live Kubernetes Topology (`cdc-operators` & `cdc-platform`)

**Strimzi Operator, Gateway, HTTPRoutes & Dex OIDC:**

![Kubernetes Topology Gateway and Dex](./docs/images/screenshots/cdc-platform-1.png)

**`oauth2-proxy` → `kafka-ui` (with `NetworkPolicy` & Secrets):**

![Kubernetes Topology oauth2-proxy and Kafka UI](./docs/images/screenshots/kafka-ui.png)

**Source PostgreSQL (`postgres` StatefulSet, `allow-postgres-ingress`, TLS & Secret):**

![Kubernetes Topology PostgreSQL](./docs/images/screenshots/postgres.png)

**Sink 1 MongoDB (`mongodb` StatefulSet, `allow-mongodb-traffic`, Keyfile & TLS):**

![Kubernetes Topology MongoDB](./docs/images/screenshots/mongo.png)

**Sink 2 Elasticsearch (`elasticsearch` StatefulSet, `allow-elasticsearch-traffic`, TLS & Admin Secret):**

![Kubernetes Topology Elasticsearch](./docs/images/screenshots/elasticsearch.png)
