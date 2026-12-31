# Technical Requirements Specification: Production-Grade Debezium Platform 3.8 on Hardened Kubernetes

> **Status:** Draft v1.0 (Ready for Review & Architecture Sign-Off)  
> **Reference Architecture:** [Debezium Platform 3.8 Documentation](https://debezium.io/documentation/reference/3.8/operations/debezium-platform.html)  
> **Target Workspace:** `.`  
> **Target Cluster:** Hardened 3-Node Kind Cluster (`<kubernetes-dir>`)

---

## 1. Purpose & Scope

Design and deliver a **production-grade, security-hardened Change Data Capture (CDC) platform** running on Kubernetes, built around **Debezium Platform 3.8** (`Conductor` + `Stage` + `Debezium Operator`), **Apache Kafka (KRaft via Strimzi)**, **Kafka Connect**, and **Kafka UI**.

The solution must implement **two end-to-end CDC pipelines**:

1. **Pipeline 1 (Audit & Full-Envelope Sync):** **PostgreSQL → Kafka → MongoDB**, preserving the complete Debezium CDC envelope (`before`, `after`, `source`, `op`) end-to-end so it is inspectable in **Kafka UI** and persisted cleanly into MongoDB.
2. **Pipeline 2 (Real-Time Transformed Sink):** **PostgreSQL → Kafka → Elasticsearch (8.x/9.x)** (with an alternative lakehouse architecture option: **Apache Iceberg / Parquet on MinIO → DuckDB**), demonstrating production-grade **Single Message Transformations (SMTs)** such as envelope unwrapping, PII masking, field filtering, routing, and timestamp normalization prior to indexing.

---

## 2. Target Kubernetes Environment Constraints

All manifests, Helm values, and scripts must conform to the existing hardened local cluster defined in `<kubernetes-dir>`:

| Layer | Existing Cluster Configuration | Design Implication |
| :--- | :--- | :--- |
| **Kubernetes** | `v1.37.4` (1 control-plane + 2 workers) | Use modern, non-deprecated APIs only (`networking.k8s.io/v1`, `gateway.networking.k8s.io/v1`, `apps/v1`, `policy/v1`). |
| **CNI / Proxy** | **Cilium `v1.20.6`** eBPF (`kubeProxyReplacement=true`, `kubeProxyMode: none`) | Use standard `NetworkPolicy` + `CiliumNetworkPolicy` for L3/L4/L7 isolation; never depend on `iptables`/`kube-proxy`. |
| **North-South Traffic** | **Gateway API `v1.6.3`** via Cilium (`hostNetwork` on ports `80`/`443`) | **Do not deploy `ingress-nginx`** (EOL March 2026). Disable classic Ingress in Helm charts and expose UIs/APIs via Gateway API `HTTPRoute` resources. |
| **Storage** | `rancher/local-path-provisioner:v0.0.39` | Explicitly size PVCs with appropriate `StorageClass` and document CSI/replicated storage replacement for multi-node cloud prod. |
| **Pod Security** | PSS **`restricted`** enforced in `production` (audit/warn in `default`) | All workloads must run non-root, drop `ALL` Linux capabilities, set `allowPrivilegeEscalation: false`, `seccompProfile: RuntimeDefault`, and avoid `hostPath`/`privileged`. |
| **API / Kubelet Hardening** | `aescbc` etcd secrets encryption, audit logging, `anonymous.enabled: false`, TLS 1.2+ | Keep `automountServiceAccountToken: false` on every ServiceAccount unless operator/watcher explicitly requires Kubernetes API access. |

---

## 3. High-Level Architecture

```mermaid
flowchart LR
    subgraph Control["Control Plane (Debezium Platform 3.8)"]
        Stage["Stage UI<br/>(React SPA)"]
        Conductor["Conductor API<br/>+ Watcher"]
        CDB["Platform Metadata DB<br/>(Externalized PostgreSQL)"]
        Operator["Debezium Operator<br/>(DebeziumServer CRD)"]
        Stage --> Conductor
        Conductor --> CDB
        Conductor --> Operator
    end

    subgraph Sources["Source Systems"]
        PG["PostgreSQL 17+<br/>(wal_level=logical,<br/>REPLICA IDENTITY FULL)"]
    end

    subgraph Streaming["Streaming & Connect (Strimzi KRaft)"]
        DZ1["DebeziumServer CR<br/>(PG → Kafka Raw Envelope)"]
        Kafka["Apache Kafka (KRaft)<br/>TLS + SASL/SCRAM-SHA-512"]
        KC["Kafka Connect Cluster<br/>(Strimzi + Secret Provider)"]
        KUI["Kafka UI<br/>(kafbat/kafka-ui)"]
        DLQ["Dead Letter Queue Topics<br/>(dlq.*)"]
    end

    subgraph Sinks["Sink Targets"]
        Mongo["MongoDB Replica Set<br/>(Full Envelope: before/after/source/op)"]
        ES["Elasticsearch 8.x/9.x<br/>(Transformed / PII-Masked Docs)"]
    end

    subgraph Obs["Observability"]
        OTel["OpenTelemetry Collector"]
        Prom["Prometheus / ServiceMonitors"]
    end

    Operator --> DZ1
    PG -->|pgoutput| DZ1
    DZ1 -->|JSON/Schema Envelope| Kafka
    Kafka --- KUI
    Kafka --> KC
    KC -->|"Pipeline 1: MongoDB Sink<br/>(Envelope Preserved)"| Mongo
    KC -->|"Pipeline 2: ES Sink<br/>(SMTs + PII Masking)"| ES
    KC -.->|Failed Records| DLQ
    DZ1 --> OTel
    KC --> Prom
    Kafka --> Prom
```

### Key Architectural Rationale
- **Why combine Debezium Platform (`DebeziumServer`) + Strimzi Kafka Connect?**
  - **Debezium Platform** (`Conductor` + `Stage` + `Debezium Operator`) provides the declarative 3.8 control plane for **Sources**, **Transformations**, **Sinks**, and **Pipelines** (creating `DebeziumServer` CRs that stream PostgreSQL → Kafka).
  - Routing through **Apache Kafka** is *mandatory* to satisfy the **Kafka UI** requirement so engineers can visually inspect `before`, `after`, `source`, and `op` payloads, headers, keys, offsets, and consumer lag.
  - **Kafka Connect** (managed declaratively via Strimzi `KafkaConnect` + `KafkaConnector` CRDs) executes the downstream **MongoDB Sink** and **Elasticsearch Sink** connectors with built-in DLQ handling, retries, and SMT chains.

---

## 4. Functional Requirements

### FR-01: Debezium Platform 3.8 Deployment
- Deploy Debezium Platform using the official OCI Helm chart `oci://quay.io/debezium-charts/debezium-platform` (pinned to the `3.8.x` series—no `:latest` tags).
- Components included: **Conductor** (API server + Watcher), **Stage** (web UI), **Debezium Operator**, and **official descriptors**.
- Disable the bundled ephemeral test database (`database.enabled=false`) for production mode and point Conductor to a dedicated, persistent PostgreSQL database with credentials injected from a Kubernetes `Secret` (`existingSecret`).
- Disable classic `Ingress` in the chart and expose `Stage` UI and `Conductor` API via **Cilium Gateway API `HTTPRoute`** resources (e.g., `platform.debezium.local` / path routing on `localhost`).

### FR-02: Apache Kafka (KRaft) & Kafka UI
- Deploy Apache Kafka in **KRaft mode** (ZooKeeper-less) via **Strimzi Operator** with explicit resource profiles:
  - *Local Kind profile:* 1 combined controller/broker node (configurable replicas).
  - *Production overlay:* 3 dedicated controllers + 3 brokers, `min.insync.replicas=2`, `default.replication.factor=3`, rack awareness, and `PodDisruptionBudget`.
- Deploy **Kafka UI** using the actively maintained **`kafbat/kafka-ui`** image (pinned version, not unmaintained legacy `provectuslabs/kafka-ui`).
- Kafka UI must allow inspecting:
  - Topic names, partition counts, retention, and replication state.
  - Message keys, headers, timestamps, and full JSON **value** payloads (`before`, `after`, `source`, `op`).
  - Kafka Connect connector/task health, status, and restarts (wired to Strimzi Connect REST endpoint with RBAC/read-only controls where required).
  - Consumer group lag for both Sink connectors.
- Enable **authentication** (basic/OIDC) and optional **read-only mode** (`DYNAMIC_CONFIG_ENABLED=false`) on Kafka UI so production users cannot accidentally delete topics or produce poison pills.

### FR-03: Pipeline 1 — PostgreSQL → Kafka → MongoDB (Full CDC Envelope)
- **Source Database (PostgreSQL):**
  - Configure `wal_level=logical`, `max_replication_slots`, `max_wal_senders`, and a dedicated replication publication (`FOR TABLE ...`).
  - Provide idempotent initialization SQL creating realistic domain tables (e.g., `orders`, `customers`, `order_items`) plus a heartbeat table (`debezium_heartbeat`) to prevent WAL bloat on idle databases.
  - **Mandatory:** Execute `ALTER TABLE ... REPLICA IDENTITY FULL;` on all tracked tables so PostgreSQL emits full row images in `"before"` on both **`UPDATE` (`op: "u"`)** and **`DELETE` (`op: "d"`)** events (not just primary keys).
- **CDC Ingestion (`DebeziumServer` CR managed via Debezium Platform):**
  - Use `io.debezium.connector.postgresql.PostgresConnector` with `plugin.name=pgoutput`.
  - **Do not apply `ExtractNewRecordState`** on the source pipeline so the Kafka topic retains the **full Debezium envelope**:
    - `before`: Previous row state (`null` on insert/snapshot)
    - `after`: New row state (`null` on delete)
    - `source`: Metadata (`version`, `connector`, `name`, `ts_ms`, `snapshot`, `db`, `schema`, `table`, `txId`, `lsn`, `xmin`)
    - `op`: Operation code (`"r"` = snapshot read, `"c"` = insert, `"u"` = update, `"d"` = delete, `"t"` = truncate)
    - `ts_ms` / `transaction` metadata
  - Configure `tombstones.on.delete=true` (configurable) and `decimal.handling.mode=string` (or `double` where explicitly required) to prevent silent floating-point precision loss.
  - Configure **JSON converter with schemas enabled** (`schemas.enable=true`) for compatibility with Debezium Sink connectors (or document an Avro/Apicurio Registry production overlay).
  - Store Debezium offsets and schema history durably (Kafka-backed or persistent volume — never ephemeral `emptyDir`).
  - Configure idempotent Kafka producer settings (`acks=all`, `enable.idempotence=true`, `retries`, `compression.type=lz4` or `snappy`).
- **Sink Target (MongoDB Replica Set):**
  - Deploy MongoDB as a **replica set** (`rs0`) with SCRAM authentication and keyfile (enabling transactions, oplog, and optional downstream MongoDB CDC).
  - Use the **official Debezium 3.x MongoDB Sink Connector** (`io.debezium.connector.mongodb.sink.MongoDbSinkConnector`) — packaged cleanly into a custom Strimzi `KafkaConnect` image (via `spec.build` or pre-built Dockerfile with pinned plugin version and checksum verification).
  - Document the two sink storage modes clearly:
    1. **Audit Envelope Mode (Default for FR-03):** Preserve `before`, `after`, `source`, `op`, and `ts_ms` in an append-only audit/event collection (so every mutation history is queryable in MongoDB *and* visible in Kafka UI).
    2. **Materialized Upsert Mode (Optional config toggle):** Maintain latest entity state keyed by source primary key (`_id`) with delete handling.
- **Verification Harness:**
  - Include a reproducible verification script executing `INSERT`, `UPDATE`, and `DELETE` on PostgreSQL and asserting:
    1. Messages with `op: "c"`, `"u"`, `"d"`, populated `before`/`after`/`source` appear in Kafka UI / Kafka CLI consumer.
    2. Corresponding documents land in MongoDB collections accurately.

### FR-04: Pipeline 2 — Second Production Example with Sink-Side Transformations
**Primary Recommended Choice: PostgreSQL → Kafka → Elasticsearch (8.x / 9.x)**
- **Why Elasticsearch?**
  - **Debezium 3.8** introduces the **native Elasticsearch Sink Connector** (`io.debezium.connector.elasticsearch.ElasticsearchSinkConnector`, *incubating* in 3.8, targeting Elasticsearch 8.x/9.x — not OpenSearch).
  - Represents one of the most common enterprise CDC patterns (**CQRS / Search Index Sync**).
  - Demonstrates **high-value real-time transformations (SMTs)** cleanly without custom microservices.
  - *Production Stability Note:* Support selecting between Debezium 3.8's **native incubating sink** (to test 3.8 features & rich logical types: decimals, ISO-8601 temporals, JSON, GeoJSON, vectors) and a **GA alternative** (or clearly mark the incubating disclaimer and pin the exact version).
- **Mandatory Transformation Chain (SMT Pipeline) applied before Elasticsearch Sink:**
  1. **`ExtractNewRecordState` (Unwrap Envelope):** Flatten `after` to top-level document fields, rewrite deletes as tombstones (or keep soft-delete flags), and enrich documents with CDC metadata headers/fields: `__op`, `__source_table`, `__source_ts_ms`, `__deleted`.
  2. **`MaskField$Value` (PII Redaction):** Redact sensitive fields (e.g., `email`, `ssn`, `phone`, `credit_card_last4`) before indexing into search storage.
  3. **`ReplaceField$Value` (Schema Hygiene / Allow-or-Drop List):** Strip internal/volatile fields (e.g., `password_hash`, `internal_notes`) and rename fields to match Elasticsearch index naming conventions (`snake_case` → canonical search schema).
  4. **`TimestampConverter$Value`:** Normalize epoch/microsecond timestamps into ISO-8601 strings for clean Elasticsearch `date` mapping and Kibana/Discover sorting.
  5. **`InsertField$Value`:** Inject operational lineage metadata (e.g., `ingested_by: "debezium-3.8"`, `env: "production"`).
  6. **`RegexRouter`:** Transform raw topic names (e.g., `cdc.pg.public.customers`) into clean versioned Elasticsearch index names (e.g., `search-customers-v1`).
  7. **`Filter` (Optional):** Drop internal heartbeat records and unwanted operations (e.g., truncate events) so they never pollute search indices.
- **Elasticsearch Target:**
  - Single-node profile for local Kind (with TLS + security enabled — no `xpack.security.enabled=false`!), multi-node production overlay documented.
  - Pre-defined **Index Template** with explicit field mappings (avoid relying solely on dynamic mapping in production), ILM policy for audit indices, and least-privilege sink user/API key.
- **Alternative Unique Pipeline Option (For Decision During Review):**
  - **Lakehouse Zero-ETL Pattern:** **PostgreSQL → Debezium Server → Apache Iceberg / Parquet on MinIO (S3) → DuckDB**, where SQL-based DuckDB queries live CDC Parquet/Iceberg snapshots and performs analytical transformations. (Documented as an optional Phase 2 / swap-in if analytics is preferred over search.)

### FR-05: Sample Data Generator & End-to-End Verification
- Provide a clean, deterministic SQL seed + mutation script (`INSERT` → `UPDATE` → `DELETE`) to generate realistic events across both pipelines.
- Provide a smoke-test script verifying:
  - Pod readiness across all namespaces.
  - Gateway API `HTTPRoute` reachability for Stage UI, Conductor API, and Kafka UI.
  - Presence of `before`, `after`, `source`, `op` in Kafka topic payloads.
  - Accurate persistence in MongoDB (Pipeline 1) and transformed/PII-masked documents in Elasticsearch (Pipeline 2).

---

## 5. Non-Functional & Production Security Requirements

### NFR-01: Zero-Trust Network Segmentation
- Deploy dedicated namespace(s) (e.g., `cdc-platform` / `data-platform`) with **PSS `restricted`** labels enforced.
- Apply **default-deny `NetworkPolicy`** (ingress + egress) with explicit allow rules only:
  - `DebeziumServer` → PostgreSQL (`5432`), Kafka (`9093` TLS), OTel Collector (`4317`/`4318`), DNS (`53`).
  - `KafkaConnect` → Kafka (`9093`), MongoDB (`27017`), Elasticsearch (`9200`), DNS (`53`).
  - `Kafka UI` → Kafka (`9093`), Kafka Connect REST (`8083`), DNS (`53`).
  - `Conductor` → Platform DB (`5432`), Kubernetes API (scoped watcher RBAC only).
  - `Gateway API` (`expose: gateway` label + `CiliumNetworkPolicy`) → Stage UI, Conductor API, Kafka UI only. **Databases (PostgreSQL, MongoDB), Kafka brokers, and Elasticsearch must never be exposed via Gateway API.**

### NFR-02: Pod & Container Security Hardening
- Every container must declare:
  - `securityContext.runAsNonRoot: true`
  - `allowPrivilegeEscalation: false`
  - `capabilities: { drop: ["ALL"] }`
  - `seccompProfile: { type: "RuntimeDefault" }`
  - `readOnlyRootFilesystem: true` (using size-bounded `emptyDir` mounts for `/tmp`, JVM heap/logs, or plugin cache where required).
- Pin all container images to **explicit version tags** (and document SHA-256 digest pinning for CI/CD supply-chain integrity). **No `:latest` tags.**
- Provide **Trivy / vulnerability scan instructions** consistent with `<kubernetes-dir>/.trivyignore`.

### NFR-03: Authentication, Authorization & Encryption in Transit/Rest
- **Zero Hardcoded Secrets:** Never commit passwords, API keys, TLS keys, or connection strings with embedded credentials.
  - Local Kind: Generate secrets dynamically via setup script into git-ignored files / Kubernetes `Secret`s (encrypted at rest by Kind's `aescbc` encryption provider).
  - Production overlay: Document integration with **External Secrets Operator (ESO)** / Vault / cloud KMS.
- **TLS Everywhere:**
  - Use **cert-manager** (self-signed internal CA for Kind; corporate/ACME CA for prod) or Strimzi's internal Cluster CA.
  - **Kafka:** TLS listener (`9093`) + **SASL/SCRAM-SHA-512** authentication + Kafka ACLs scoped per user/topic (separate principals for `debezium-source`, `connect-mongo-sink`, `connect-es-sink`, `kafka-ui-readonly`).
  - **PostgreSQL:** `ssl=on` (TLS 1.2+), dedicated least-privilege `debezium_cdc` user with `REPLICATION` + `SELECT` only on published tables.
  - **MongoDB:** SCRAM-SHA-256 + TLS + replica set keyfile; sink user restricted to `readWrite` on target database only.
  - **Elasticsearch:** `xpack.security.enabled=true`, HTTPS (`9200`), dedicated `debezium_es_sink` role limited to `create_index`/`write`/`delete` on target index prefix only.
  - **Debezium Server & Connect Secret Providers:** Use `${secrets:...}` (Debezium Server) and Strimzi `KubernetesSecretConfigProvider` (`${secrets:namespace/secret:key}`) so secrets never appear in plain text inside Connector JSON/CR specs or Kafka UI!
- **Kubernetes RBAC:** Minimal `Role`/`RoleBinding` (namespace-scoped where possible) for Debezium Operator & Conductor Watcher; `automountServiceAccountToken: false` on all data-plane pods (Postgres, Mongo, ES, Kafka UI).

### NFR-04: Reliability, Fault Tolerance & Data Integrity
- **At-Least-Once Delivery + Idempotency:** Sink connectors must handle duplicate delivery safely via deterministic document keys (`_id` / ES document ID).
- **Dead Letter Queue (DLQ):** Configure `errors.tolerance=all`, `errors.deadletterqueue.topic.name`, `errors.deadletterqueue.topic.replication.factor`, `errors.deadletterqueue.context.headers.enable=true`, and `errors.log.enable=true` on sink connectors so a single malformed record cannot stall the pipeline.
- **Schema Evolution & Validation:** Document handling of DDL changes (`ALTER TABLE ADD/DROP COLUMN`) and optional **Apicurio Schema Registry** upgrade path (Avro/Protobuf) for high-throughput production.
- **Graceful Lifecycle:** Explicit `startupProbe`, `readinessProbe`, and `livenessProbe`, `terminationGracePeriodSeconds`, and `PodDisruptionBudget` (`minAvailable`) for stateless/clustered components.

### NFR-05: Observability & Operations
- Expose **OpenTelemetry** metrics from Debezium Server and **Prometheus `ServiceMonitor`/JMX Exporter** metrics from Kafka, Kafka Connect, MongoDB, and Elasticsearch.
- Track golden CDC signals:
  - Replication lag / WAL slot retained bytes (`pg_replication_slots`) — alert before disk exhaustion!
  - `MilliSecondsBehindSource` (Debezium lag)
  - Connect task state (`FAILED` / `PAUSED` / `RUNNING`)
  - Consumer group lag per sink
  - DLQ message rate (> 0 triggers alert)
- Structured JSON logging with correlation/connector context where supported.

### NFR-06: Resource Sizing & Local Kind Feasibility
- Every Pod/Container must declare explicit CPU/memory `requests` and `limits` (no unbounded containers, explicit JVM `-Xms`/`-Xmx` tuned to ~60–70% of container memory limit to avoid OOMKills).
- Provide two **Kustomize overlays / Helm value files**:
  - `overlays/kind-local`: Memory-tuned single-node Kafka/Mongo/ES (~10–12 GB RAM total budget suitable for macOS Kind).
  - `overlays/production`: HA multi-replica sizing, externalized DBs, TLS CA issuer, ESO secrets, PDBs, strict resource guarantees.

### NFR-07: Compliance & Repository Hygiene
- Follow the repository enterprise production standards:
  - **Zero prohibited corporate/personal email addresses** anywhere in code, manifests, scripts, comments, or git history.
  - Clean modular directory layout (no flat junk-drawer manifests).
  - Complete `README.md` with architecture diagrams, env var documentation, deploy/verify/teardown commands, and troubleshooting guide.

---

## 6. Proposed Repository Structure

```text
./
├── REQUIREMENTS.md                      # This requirements document
├── README.md                            # Architecture, prerequisites, quick-start, runbook
├── Makefile                             # Or deploy.sh / verify.sh / teardown.sh automation
├── base/
│   ├── namespace/                       # PSS-restricted namespace + default-deny NetworkPolicy
│   ├── cert-manager/                    # ClusterIssuer / internal CA certs (optional toggle)
│   ├── secrets/                         # Secret generation script (git-ignored rendered output)
│   ├── gateway/                         # Cilium Gateway API HTTPRoutes (Stage, Conductor, Kafka UI)
│   ├── network-policies/                # Explicit least-privilege NetworkPolicy & CiliumNetworkPolicy
│   ├── platform/                        # Debezium Platform 3.8 Helm values (Conductor, Stage, Operator)
│   ├── kafka/                           # Strimzi Kafka (KRaft) + KafkaUsers (SCRAM+ACLs) + Topics
│   ├── kafka-ui/                        # kafbat/kafka-ui hardened deployment + auth
│   ├── kafka-connect/                   # Strimzi KafkaConnect + custom Dockerfile (MongoDB & ES sinks)
│   ├── postgres/                        # Source PG + init SQL (REPLICA IDENTITY FULL, heartbeat, roles)
│   ├── mongodb/                         # Target MongoDB ReplicaSet + SCRAM init + NetworkPolicy
│   ├── elasticsearch/                   # Target ES 8.x/9.x + TLS + index templates + minimal role
│   ├── pipelines/
│   │   ├── 01-pg-source-debezium.yaml   # DebeziumServer CR: PG -> Kafka (full envelope)
│   │   ├── 02-mongo-sink-connector.yaml # KafkaConnector CR: Kafka -> MongoDB (envelope preserved)
│   │   └── 03-es-sink-connector.yaml    # KafkaConnector CR: Kafka -> ES (SMTs + PII masking)
│   └── observability/                   # OTel Collector, Prometheus ServiceMonitors, alert rules
├── overlays/
│   ├── kind-local/                      # Sized for local hardened 3-node Kind cluster
│   └── production/                      # HA, PDBs, external DB/ESO secret references
└── scripts/
    ├── generate-secrets.sh              # Generates local random secrets (chmod 600, git-ignored)
    ├── deploy.sh                        # Ordered idempotent deployment
    ├── test-cdc-events.sh               # Runs INSERT/UPDATE/DELETE and verifies Kafka + Mongo + ES
    └── teardown.sh                      # Safe cleanup
```

---

## 7. Acceptance Criteria

1. **Cluster Hygiene:** All namespaces pass PSS `restricted` enforcement with zero admission warnings or errors.
2. **UI Accessibility:** `Stage UI`, `Conductor API`, and `Kafka UI` are accessible exclusively through **Cilium Gateway API (`HTTPRoute`)** on `localhost` with authentication enabled; zero database/broker ports are publicly exposed.
3. **Envelope Visibility (Pipeline 1):** After running `INSERT`, `UPDATE`, and `DELETE` on PostgreSQL, **Kafka UI** displays messages containing populated `"before"`, `"after"`, `"source"`, and `"op"` (`"c"`, `"u"`, `"d"`), and **MongoDB** persists those events accurately.
4. **Transformed Sink (Pipeline 2):** After running the same mutations, **Elasticsearch** holds flattened, PII-masked documents containing CDC audit metadata (`__op`, `__source_ts_ms`, `__deleted`), with dropped internal fields absent and ISO-8601 timestamps indexed as `date`.
5. **Security Verification:**
   - Zero plaintext passwords in Git, CR manifests, or Kafka UI connector configs.
   - `NetworkPolicy` blocks unauthorized pod-to-pod traffic (e.g., Kafka UI cannot connect directly to PostgreSQL or MongoDB).
   - Unauthenticated access to Kafka, PostgreSQL, MongoDB, Elasticsearch, and Kafka UI is rejected.
6. **Resilience:** Injecting a poison-pill message into a topic routes it to the configured **DLQ topic** without crashing or stalling either sink task.
7. **Operational Readiness:** Replication lag, task state, and DLQ metrics are scraped cleanly; `teardown.sh` cleanly removes all created resources without orphaned PVCs or finalizers.

---

## 8. Open Decisions to Confirm Before Implementation

1. **Pipeline 2 Target:** Confirm **Elasticsearch 8.x/9.x** (using Debezium 3.8's new native incubating sink connector + SMT chain) *vs.* **Apache Iceberg/Parquet + MinIO + DuckDB** lakehouse pipeline (or include both as selectable overlays).
2. **MongoDB Sink Mode:** Confirm **Audit Envelope Mode** (store full `before`/`after`/`source`/`op` document history) *vs.* **Upsert State Mode** (latest row per `_id`, while keeping full envelope in Kafka UI).
3. **Serialization Format:** Confirm **JSON with schemas (`schemas.enable=true`)** for immediate readability in Kafka UI *vs.* **Avro + Apicurio Registry** (with Kafka UI schema decoding).
4. **Host / Domain Routing:** Confirm routing via `http://localhost` paths (`/platform`, `/kafka-ui`) *vs.* local `/etc/hosts` virtual hosts (`platform.debezium.local`, `kafka-ui.local`) with self-signed TLS.
5. **Cluster Resource Budget:** Confirm available RAM/CPU for Kind VM (recommended minimum: **12 GB RAM, 4–6 vCPUs** to run Platform + Kafka + Connect + Postgres + MongoDB + Elasticsearch + Kafka UI simultaneously).
