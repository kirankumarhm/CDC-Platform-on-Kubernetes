# Complete Keycloak 26 Guide — Realms, Clients, Roles, Groups, Flows & Production HA

> **Parent Guide:** [README.md](./README.md)  
> **Live Manifests:** [keycloak.yaml](./base/oidc/keycloak.yaml) · [oauth2-proxy.yaml](./base/oidc/oauth2-proxy.yaml) · [setup-oidc-secrets.sh](./scripts/setup-oidc-secrets.sh)  
> **Admin Console:** `https://platform.debezium.local/auth/admin/`  
> **OIDC Discovery:** `https://platform.debezium.local/auth/realms/debezium-cdc/.well-known/openid-configuration`

This guide explains **every core Keycloak concept** in plain English, how all pieces connect together inside our Debezium Platform 3.8 CDC stack, how to configure it in production, and how `oauth2-proxy` validates Keycloak tokens safely without hairpinning.

---

## Table of Contents

1. [Why Keycloak + `oauth2-proxy`?](#1-why-keycloak--oauth2-proxy)
2. [Core Concepts & How Everything Connects](#2-core-concepts--how-everything-connects)
   - [2.1 Realms (`master` vs `debezium-cdc`)](#21-realms-master-vs-debezium-cdc)
   - [2.2 Clients (`oauth2-proxy` & Redirect URIs)](#22-clients-oauth2-proxy--redirect-uris)
   - [2.3 Client Scopes & Protocol Mappers](#23-client-scopes--protocol-mappers)
   - [2.4 Roles (Realm vs Client vs Composite)](#24-roles-realm-vs-client-vs-composite)
   - [2.5 Groups & Production RBAC Pattern](#25-groups--production-rbac-pattern)
   - [2.6 Users, Credentials & Sessions](#26-users-credentials--sessions)
3. [OIDC Authorization Code + PKCE (`S256`) & JWT Token Anatomy](#3-oidc-authorization-code--pkce-s256--jwt-token-anatomy)
4. [Accessing Keycloak Admin Console & Credentials](#4-accessing-keycloak-admin-console--credentials)
5. [Walkthrough of Our Manifests & Secrets Script](#5-walkthrough-of-our-manifests--secrets-script)
6. [Adding a Second App (e.g., Kafka UI SSO)](#6-adding-a-second-app-eg-kafka-ui-sso)
7. [Hardening Checklist: Local Kind vs Production HA](#7-hardening-checklist-local-kind-vs-production-ha)
8. [Common Gotchas & Troubleshooting](#8-common-gotchas--troubleshooting)

---

## 1. Why Keycloak + `oauth2-proxy`?

Keycloak and `oauth2-proxy` solve **two different jobs**:

| Component | Job | Question It Answers |
| :--- | :--- | :--- |
| **Keycloak 26** *(IdP — CNCF Incubating)* | Stores users, groups, roles, MFA, sessions, and signs JWT tokens | *"Who are you, and what roles do you hold?"* |
| **`oauth2-proxy`** *(Relying Party / Gatekeeper)* | Intercepts HTTP requests to Debezium Stage UI & Conductor `/api/`, enforces login, verifies JWT signature | *"Do you have a valid session before I forward this request?"* |

![OIDC Login Flow: Keycloak + oauth2-proxy (PKCE S256)](./docs/images/oidc-keycloak-oauth2-proxy-flow.jpg)

---

## 2. Core Concepts & How Everything Connects

![Keycloak Core Concepts & How Everything Connects](./docs/images/keycloak-core-concepts-map.jpg)

### 2.1 Realms (`master` vs `debezium-cdc`)

A **Realm** is a completely isolated identity tenant (its own users, roles, groups, clients, keys, themes, sessions, and password policies).

| Realm | Purpose in This Repo | Rule of Thumb |
| :--- | :--- | :--- |
| **`master`** | Built-in super-admin realm (`kcadmin`) for managing Keycloak itself | **NEVER** register application users or app clients here. Restrict `/auth/admin/` to VPN/internal IPs in production. |
| **`debezium-cdc`** | Dedicated realm for the Debezium CDC Platform (`admin@debezium.local`, `oauth2-proxy` client, `cdc-admin` / `cdc-viewer` roles) | Use **1 realm per environment or tenant** (e.g., `debezium-dev`, `debezium-prod`). |

### 2.2 Clients (`oauth2-proxy` & Redirect URIs)

A **Client** is any application or proxy allowed to request login and tokens from a realm.

Our client **`oauth2-proxy`** (created by [setup-oidc-secrets.sh](./scripts/setup-oidc-secrets.sh)):

| Setting | Value | Why It Matters |
| :--- | :--- | :--- |
| `clientId` | `oauth2-proxy` | Identifies the app in auth requests and the JWT `azp` claim. |
| `publicClient` | `false` *(Confidential)* | Requires a random `client_secret` (stored only in `Secret/oidc-client-secret`) during token exchange. |
| `standardFlowEnabled` | `true` | Enables OIDC **Authorization Code Flow** (safe browser login). |
| `directAccessGrantsEnabled` | `false` | Disables legacy password grant (prevents apps from collecting raw user passwords). |
| `pkce.code.challenge.method` | `S256` | Forces **PKCE** so intercepted auth codes cannot be replayed. |
| `redirectUris` | `["https://platform.debezium.local/oauth2/callback"]` | Exact allow-list — **never use `*` wildcards** in production (prevents open-redirect attacks). |
| `webOrigins` | `["https://platform.debezium.local"]` | Strict CORS allow-list. |

> **Rule:** Never set `redirectUris: ["*"]` or `webOrigins: ["*"]` outside throwaway debugging.

### 2.3 Client Scopes & Protocol Mappers

**Client Scopes** control *which claims* are placed inside issued tokens (`ID Token` / `Access Token`), and **Protocol Mappers** actually translate Keycloak data (a user's email, groups, or roles) into JSON fields inside the JWT.

Default scopes enabled on `oauth2-proxy`:
- `openid` — required for OIDC (adds `sub`, issues an `id_token`)
- `email` — adds `email` and `email_verified`
- `profile` — adds `name`, `given_name`, `family_name`, `preferred_username`
- `roles` — maps realm and client roles into `realm_access.roles` / `resource_access.<client>.roles`
- `acr` / `web-origins` — authentication context class & CORS origins

*(Tip: To put **Groups** inside the JWT for downstream apps like Grafana or Kafka UI, add a `Group Membership` protocol mapper named `groups` with claim name `groups` and **"Full group path"** off.)*

### 2.4 Roles (Realm vs Client vs Composite)

| Role Type | Scope | Example | When to Use |
| :--- | :--- | :--- | :--- |
| **Realm Role** | Shared across the whole realm | **`cdc-admin`**, **`cdc-viewer`** | Cross-app platform permissions (admin vs read-only). |
| **Client Role** | Scoped to one specific client | `kafka-ui:write`, `grafana:editor` | App-specific permissions that shouldn't leak to other apps. |
| **Composite Role** | Bundles multiple roles together | `cdc-admin` includes `cdc-viewer` | Avoids assigning 5 separate roles to every team/user. |

### 2.5 Groups & Production RBAC Pattern

![Production RBAC Pattern: Users -> Groups -> Roles -> Apps](./docs/images/keycloak-rbac-groups-roles.jpg)

**Best Practice (ALWAYS do this in production):**
1. Define permissions as **Roles** (`cdc-admin`, `cdc-viewer`).
2. Create **Groups** matching your org teams (e.g., `cdc-platform-admins`, `cdc-oncall-viewers`).
3. Assign **Roles → Groups** (not directly to individual users).
4. Add **Users → Groups** (or better yet, auto-sync groups from **LDAP / Active Directory / Okta / Microsoft Entra ID**).

That way, onboarding or offboarding an engineer is a **single group change** — and the next token issued automatically reflects their exact permissions.

> **Anti-pattern:** Assigning roles directly to 200 individual users makes access audits and revocations error-prone.

### 2.6 Users, Credentials & Sessions

- **Users** belong to one realm (`admin` / `admin@debezium.local` in `debezium-cdc`).
- **Required Actions** (e.g., `Update Password`, `Configure OTP`, `Verify Email`) enforce onboarding security automatically.
- **Sessions** are visible live under **Realm → Sessions** — you can kick out a single user or **Logout all sessions** immediately during an incident.
- **Events / Audit Logs** (Realm Settings → Events → Enable **Login Events** & **Admin Events**) record every login, failed attempt, token refresh, and admin config change.

---

## 3. OIDC Authorization Code + PKCE (`S256`) & JWT Token Anatomy

![OIDC Auth Code + PKCE (S256) & JWT Token Anatomy](./docs/images/keycloak-token-claims-flow.jpg)

Why our `oauth2-proxy` configuration avoids **hairpinning**:
- **Public browser URL** (`--login-url`): `https://platform.debezium.local/auth/realms/debezium-cdc/protocol/openid-connect/auth` (goes through Cilium Gateway TLS).
- **Internal pod-to-pod URLs** (`--redeem-url`, `--oidc-jwks-url`): `http://keycloak.cdc-platform.svc.cluster.local:8080/auth/realms/debezium-cdc/protocol/openid-connect/token` & `.../certs`.
  - Pods never have to resolve `platform.debezium.local` or loop back out through Envoy.
- **Every request is checked cleanly:**
  - Unauthenticated `GET /` → `302` redirect to Keycloak login (`PKCE S256`).
  - Unauthenticated `GET /api/*` → **`401 Unauthorized`** (so API callers don't receive HTML redirects).
  - Cookie `_debezium_oidc`: `Secure`, `HttpOnly`, `SameSite=Lax`, `8h` lifetime.

---

## 4. Accessing Keycloak Admin Console & Credentials

Open **`https://platform.debezium.local/auth/admin/`** (or trust the `cert-manager` CA first to remove browser warnings).

```bash
# 1. Keycloak Admin Console login (realm: 'master')
kubectl -n cdc-platform get secret keycloak-admin-secret -o jsonpath='{.data.username}' | base64 -d; echo
kubectl -n cdc-platform get secret keycloak-admin-secret -o jsonpath='{.data.password}' | base64 -d; echo

# 2. Debezium Stage UI login (realm: 'debezium-cdc', role: 'cdc-admin')
kubectl -n cdc-platform get secret oidc-admin-credentials -o jsonpath='{.data.email}' | base64 -d; echo
kubectl -n cdc-platform get secret oidc-admin-credentials -o jsonpath='{.data.password}' | base64 -d; echo

# 3. Export cert-manager CA (optional, for warning-free HTTPS)
kubectl -n cdc-platform get secret cdc-gateway-tls -o jsonpath='{.data.ca\.crt}' | base64 -d > cdc-cm-ca.crt
```

**Quick tour after logging in to `/auth/admin/`:**
1. Top-left realm dropdown → switch **`master` → `debezium-cdc`**.
2. **Clients → `oauth2-proxy`** → inspect redirect URIs, PKCE `S256`, and scopes.
3. **Realm roles** → `cdc-admin`, `cdc-viewer`.
4. **Users → `admin`** → Role mapping tab shows `cdc-admin`.
5. **Sessions** → view or revoke live browser sessions.

---

## 5. Walkthrough of Our Manifests & Secrets Script

| File | Key Settings Explained |
| :--- | :--- |
| [keycloak.yaml](./base/oidc/keycloak.yaml) | Runs `quay.io/keycloak/keycloak:26.5.0` with `start-dev --import-realm`, `KC_HTTP_RELATIVE_PATH=/auth` (shares `platform.debezium.local`, zero extra `/etc/hosts`!), `KC_PROXY_HEADERS=xforwarded`, `KC_HOSTNAME=https://platform.debezium.local/auth`, health probes on management port **`9000`** (`/auth/health/{started,ready,live}`), PSS `restricted` (`runAsNonRoot: true`, `runAsUser: 1000`, `drop: ["ALL"]`), `strategy: Recreate`. |
| [oauth2-proxy.yaml](./base/oidc/oauth2-proxy.yaml) | Runs `quay.io/oauth2-proxy/oauth2-proxy:v7.15.6` with `--skip-oidc-discovery=true`, `--code-challenge-method=S256`, `--approval-prompt=auto`, `--api-route=^/api/`, and **critical trailing slash** on `--upstream=http://conductor.cdc-platform.svc.cluster.local:8080/api/`. |
| [setup-oidc-secrets.sh](./scripts/setup-oidc-secrets.sh) | Idempotently generates random passwords & client secret directly into 4 Kubernetes Secrets (`oidc-admin-credentials`, `keycloak-admin-secret`, `oidc-client-secret`, `keycloak-realm-config`). Zero plaintext secrets on disk or in Git. |
| [gateway.yaml](./base/gateway/gateway.yaml) | Routes `/auth` → `svc/keycloak:8080` and `/` → `svc/oauth2-proxy:4180`. |
| [network-policies.yaml](./base/network-policies/network-policies.yaml) | `allow-gateway-ingress` permits Envoy **only** to `oauth2-proxy:4180`, `keycloak:8080`, `kafka-ui:8080` (blocking direct Envoy → `stage:3000` / `conductor:8080`). `allow-oidc-proxy-egress` & `allow-keycloak-ingress` lock internal token/JWKS traffic to `oauth2-proxy → keycloak:8080`. |

---

## 6. Adding a Second App (e.g., Kafka UI SSO)

To protect **`https://kafka-ui.local/`** with the same Keycloak realm (`Single Sign-On`):
1. In Keycloak (`debezium-cdc` realm) → **Clients → Create client**:
   - Client ID: `kafka-ui` (Confidential, Standard Flow, PKCE `S256`)
   - Redirect URI: `https://kafka-ui.local/login/oauth2/code/keycloak`
2. Create Client Roles on `kafka-ui` (e.g., `read-only`, `read-write`) or map Groups (`cdc-platform-admins`, `cdc-oncall-viewers`).
3. Update `base/kafka-ui/deployment.yaml` env vars (`AUTH_TYPE=OAUTH2`, `AUTH_OAUTH2_CLIENT_KEYCLOAK_...`, reading client secret from Kubernetes Secret) and allow `kafka-ui → keycloak:8080` in `network-policies.yaml`.

Now signing in **once** at Stage UI signs you right into Kafka UI too (true SSO).

---

## 7. Hardening Checklist: Local Kind vs Production HA

![Keycloak Deployment: Local Kind vs. Production HA](./docs/images/keycloak-prod-ha-architecture.jpg)

| Area | Local Kind (Current) | Cloud Production (Required) |
| :--- | :--- | :--- |
| **Start Mode** | `start-dev --import-realm` | **`start --optimized`** *(never run `start-dev` in prod)* |
| **Database** | Ephemeral H2 (resets on pod restart) | **PostgreSQL HA** with TLS, automated backups & PITR |
| **Replicas & Cache** | `1` replica | **`2–3` replicas** with **Infinispan** distributed session cache + `PodDisruptionBudget` (`minAvailable: 1`) |
| **TLS** | Terminated at Gateway (`cert-manager` local CA) | End-to-end TLS via **ACME / Vault PKI** + internal mTLS |
| **Secrets** | `setup-oidc-secrets.sh` → K8s Secrets | **Vault HA + External Secrets Operator** (rotate `client_secret` & DB creds) |
| **Admin Exposure** | `/auth/admin/` open on localhost | Restrict `/auth/admin/` via Cilium/Gateway IP allow-list or VPN; separate `hostname-admin` |
| **Account Security** | Password only (`debezium-cdc`) | **MFA / WebAuthn**, **Brute-Force Detection ON**, short Access Token TTL (`5m`), Login & Admin **Audit Events ON** |
| **Enterprise Users** | Seeded `admin` user | **Identity Brokering** to **Okta / Microsoft Entra ID / LDAP / AD / SAML 2.0** |
| **Observability** | Health probes on `:9000` | `KC_METRICS_ENABLED=true` → scrape `/auth/metrics` in Prometheus + alert on failed logins & 5xx |

---

## 8. Common Gotchas & Troubleshooting

| Symptom | Root Cause | Fix |
| :--- | :--- | :--- |
| **Stage UI shows *"Failed to load Pipelines"*** | Missing trailing `/` on `oauth2-proxy`'s `--upstream=http://conductor...:8080/api/` | Keep the trailing `/` so `/api/*` proxies to Conductor instead of falling through to `stage:3000` (`index.html`). |
| **`/auth/health/ready` returns `404` or `connection refused`** | Keycloak 26 moved health endpoints to **port `9000`** with `KC_HTTP_RELATIVE_PATH` prefix | Probe `http://:9000/auth/health/{started,ready,live}`. |
| **Changes made in Admin Console vanish after restart** | Local Kind uses `start-dev` (ephemeral H2 DB) | Expected in local dev; export realm JSON or back Keycloak with PostgreSQL HA in production. |
| **Browser shows *"Invalid parameter: redirect_uri"*** | Client's `redirectUris` doesn't match the exact scheme/host/path sent by `oauth2-proxy` | Verify `https://platform.debezium.local/oauth2/callback` matches `--redirect-url` exactly. |
| **Token issuer mismatch (`iss` claim error)** | `KC_HOSTNAME` differs from `--oidc-issuer-url` | Ensure both equal `https://platform.debezium.local/auth` (issuer: `.../realms/debezium-cdc`). |
| **Need to test admin API via `curl`?** | Pass `--cacert` + `--resolve` and fetch `keycloak-admin-secret` | Use `grant_type=password`, `client_id=admin-cli` against `/auth/realms/master/protocol/openid-connect/token`. |
