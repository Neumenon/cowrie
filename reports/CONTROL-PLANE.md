# Cowrie Control Plane — Concrete Build & Packaging Spec

> **Core vs. Commercial Line:** Apache-2.0 core (`COWR`/`CWRF`, `A2-Split`, `S3`, `COWRIE_CAP_V2`, `CWNL0002`, `StatelessChallengeVerifier`, `.cwwal`, `cowrie mcp-proxy`, `Profile E`/`C`) stays free and **100% offline-verifiable**. The closed-source **Control Plane (CP)** is the enterprise layer above it. Wedge: unblock InfoSec review for write-capable agents; expansion: fleet governance & compliance proof.

---

## 1. Definition & Three Jobs

**Definition:** The Cowrie Control Plane is the closed-source enterprise authority, policy, and evidence service above the Apache-2.0 core that binds human/service identities to KMS/HSM-signed `COWRIE_CAP_V2` tokens, enforces fleet approval and revocation policy, and turns local `.cwwal` logs into offline-verifiable compliance proof.

- **Issue:** Mint short-TTL (`≤300 s`), KMS/HSM-signed Ed25519 `COWRIE_CAP_V2` tokens bound to `(target_cid, action, tool_name, args_hash, destination, session_id, issued_at, expiry, nonce)`—never placing signing seeds on agent hosts.
- **Decide:** Evaluate privileged/tainted calls against policy (allowlists, canonical arg rules, `tools/list` pins, risk tiers) and route high-risk calls to human-in-the-loop (HITL) approval or audited break-glass.
- **Prove:** Ingest `.cwwal` chains into WORM storage, export to SIEMs, and package portable `EvidenceBundle`s verifiable completely offline with Apache-2.0 `cowrie`.

---

## 2. Component Table

| Component | What it does | Talks to | Core vs CP | MVP vs Later | Failure mode if missing |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Enforcement Sidecar** (`cowrie mcp-proxy`, SDKs) | `COWR` canonicalization, `args_hash`, `0x80` taint, secret-path & `tools/list` pin, local V2 + nonce verify, `.cwwal` write. | Runtime, MCP server, CP APIs | **Core** (Apache-2.0) | **Ships now** (`v1.3.0`) | No enforcement at tool seam; CP degrades to bypassable logs. |
| **Identity & Key Mgmt** | OIDC/SSO, SCIM, HSM/KMS Ed25519 signing, `kid` key rotation, separation of duties (author ≠ approver ≠ key admin). | IdP, AWS/GCP KMS / PKCS#11, Issuance, Verify, UI | **CP** | **MVP:** OIDC, KMS, `kid` rotation<br>**Later:** SCIM, FIPS HSM, SoD | Raw seeds leak on hosts; leaked seed mints arbitrary V2 tokens; no attributable approver. |
| **Capability Issuance** | Mints short-TTL `COWRIE_CAP_V2` tokens in a `kid` envelope bound to tool/args/destination/session/CID/nonce. | Sidecars (mTLS), PDP, KMS/HSM, Audit | **CP** | **MVP** | Manual CLI signing or shared seeds—fails prod ops & InfoSec review. |
| **Policy Engine (PDP)** | Tool allowlists, canonical `COWR` arg constraints, `tools/list` pins, risk tiers (`auto`/`hitl`/`deny`), HITL routing, break-glass. | Issuance, RBAC, UI, Slack/Webhooks, Audit | **CP** | **MVP:** YAML rules, tiers, Slack/Web HITL<br>**Later:** Break-glass, quorum, GitOps | Tainted workflows either deadlock (hard deny) or use broad rubber-stamp overrides. |
| **Verification Service** | Online verify API, signed keyset/revocation feed (CRL/epoch), fleet nonce ledger, offline bundle verifier parity. | Sidecars, KMS/Trust Store, Audit, Fleet | **CP** (online) + **Core** (offline) | **MVP:** Keyset/CRL poll, single-region nonce DB, offline CLI<br>**Later:** Multi-region ledger, push CRL | Revoked keys stay live until expiry; async tokens replay once per proxy replica. |
| **Audit & Evidence Store** | Authenticated `.cwwal` ingest, hash-chained WORM (S3/GCS Object Lock), search, SIEM export, signed `EvidenceBundle` builder. | Sidecars, PDP, Issuance, UI, SIEM, Offline CLI | **CP** (ingest/WORM/SIEM) + **Core** (`.cwwal`) | **MVP:** Ingest, WORM, search, JSON SIEM, bundles<br>**Later:** FINRA/HIPAA/CMMC/EU Art. 12 packs, native SIEM | Logs lost on pod restart or mutated; fails auditor non-repudiation. |
| **Fleet & State Registry** | Tracks proxies, `model_sha`/`runtime_id` pins, `Profile E`/`C` posture, `StatePage` shards/replicas, `S3` capsules, CID lineage graph. | Sidecars, vLLM/`llama.cpp`, PDP, Verify, UI | **CP** | **MVP:** Proxy inventory + `tools/list` pins<br>**Later:** Full shard/replica/`S3` lineage | Shadow models/drifted MCP servers go unseen; no blast-radius trace across agents. |
| **Admin Surface** | Web UI: Approvals Inbox (canonical args + taint parent CIDs), policy editor, audit/refusal explorer, key/revocation & fleet views. | CP API, RBAC, PDP, Audit, Fleet | **CP** | **MVP:** Inbox, YAML UI, audit search, keys<br>**Later:** Fleet/lineage graph, dry-run sim | AppSec, compliance & ops approvers cannot operate approvals or pull evidence. |
| **APIs/SDK/CLI, Webhooks, Tenancy & RBAC** | REST/gRPC APIs, thin SDKs, `cowrie-ctl`, signed webhooks (Slack/Teams/Jira/PagerDuty), per-tenant KMS/WORM/RLS, RBAC. | All CP services, customer tools | **CP** | **MVP:** RLS/KMS tenancy, 4 roles, REST, Slack, CLI<br>**Later:** Custom RBAC, Terraform, ServiceNow | Fails multi-tenant security review; cannot plug into chat/ticketing ops. |
| **Deployment, Air-Gap & Upgrades** | One OCI/Helm build: **SaaS** (CP hosted, data plane in customer VPC), **Self-Hosted** (BYO DB/S3/KMS), **Air-Gapped/Sovereign** (local HSM, zero egress, sneakernet bundles). N-1 sidecar compat. | Customer K8s/VMs, HSM/KMS, Sidecars | **CP** | **MVP:** SaaS + Self-Hosted Docker/Helm<br>**Later:** Certified Air-Gap/FIPS, GovCloud | Defense/SCIF/banks reject SaaS; version skew breaks live execution on upgrade. |
| **Metering & Billing** | Counts approver seats, approvals, audit GB ingested/retained, active nodes; soft alerts (never hard-fails security on billing lag). | PDP/Issuance/Audit counters, Billing, UI | **CP** | **MVP:** Counters + manual invoicing<br>**Later:** Self-serve checkout & metered overages | Revenue lags fleet growth; naive hard billing locks break prod enforcement. |

---

## 3. Architecture Diagram

```text
ONLINE PATH (Enterprise Governance)
===================================
  [Agent / LLM Runtime]   (vLLM, llama.cpp, LangGraph, MCP client)
           |  tool call + COWR / A2-Split / S3 context (0x80 taint)
           v
  +-------------------------------------------------------------------+
  | Sidecar / MCP Proxy   [Apache-2.0 Core: cowrie-core / WASM]       |
  | - Canonical COWR & args_hash    - Secret-path & tools/list pin    |
  | - Local Ed25519 CAP_V2 verify   - CWNL0002 / StatelessChallenge   |
  | - Local .cwwal hash-chain       - Cached signed TrustBundle / CRL |
  +---------+-----------------------------+--------------------+------+
            | (1) CapabilityRequest       | (4) .cwwal ship    | (3) Allowed
            |     + keyset/CRL poll       |     (async batch)  |     tool call
            v                             |                    v
  +-----------------------------------+   |           [Target MCP Server /
  | CONTROL PLANE (Closed-Source)     |   |            Privileged Tool]
  |  [Identity / OIDC / RBAC]         |   |
  |             |                     |   |
  |             v                     |   |
  |  [Policy Engine (PDP)] ----+      |   |
  |      | (2a) HITL           v      |   |
  |      v                [Issuance]◄─┼───┼── [KMS / HSM] (Ed25519 keys)
  |  [Admin UI / Slack]   (CAP_V2)    |   |
  |      | (2b) Approve        |      |   |
  |      +---------------------+      |   |
  |                            v      |   v
  |  [Verification / Revocation] ---->+-----------------------+
  |  (signed CRL + fleet nonce sync)  | Audit & Evidence Store|
  +-----------------------------------+ - Hash-chained WORM   |
                                      | - Search + SIEM out   |
                                      | - EvidenceBundle pack |
                                      +-----------+-----------+
                                                  | Export bundle
OFFLINE PATH (Zero Control Plane Required)        v
==========================================  +-------------------------+
 (A) Air-Gap / Outage Runtime:              | External Auditor / SCIF |
     Sidecar verifies CAP_V2, COWR, S3 &    | `cowrie verify-bundle`  |
     CWSP locally via cached TrustBundle    | (Apache-2.0 CLI / WASM) |
     + CWNL0002 ledger; logs to .cwwal.     | Checks .cwwal chain,    |
                                            | Ed25519 sigs, args_hash |
                                            | & Merkle root — NO NET. |
                                            +-------------------------+
```

---

## 4. Data Model (6 Core Objects)

| Object | Key Fields | Lifecycle |
| :--- | :--- | :--- |
| **`CapabilityRequest`** | `request_id`, `tenant_id`, `node_id`, `session_id`, `target_cid` (34 B), `taint_parents[]`, `action` (`shell_exec`/`cred_read`/`fs_write`/`net_exfil`), `tool_name`, `args_hash` (32 B), `args_cowr`, `destination`, `tools_list_hash`, `challenge_nonce?` | `pending` → `auto_approved` \| `awaiting_hitl` \| `denied` → `expired` (HITL queue TTL 5–15 m). |
| **`Approval`** | `approval_id`, `request_id`, `decision` (`allow`/`deny`/`break_glass`), `mode` (`auto`/`hitl`/`break_glass`), `approver_sub` (OIDC), `policy_version_sha`, `justification`, `decided_at`, `oidc_jti` | Immutable once written; hashed into WORM audit chain. |
| **`CapabilityToken`** | Canonical `COWR` outer envelope (`kid`, `issuer`, `policy_version_sha`) + core **`CapabilityTokenV2`** (`target_cid`, `action`, `tool_name`, `args_hash`, `destination`, `session_id`, `issued_at`, `expiry` [≤300 s], `nonce` [16 B], `signature` [64 B]) | `minted` → `delivered` → `consumed` \| `expired` \| `revoked` (by `kid`/`session_id`). |
| **`NonceConsumption`** | `nonce` (16 B), `tenant_id`, `destination`, `session_id`, `node_id`, `mode` (`cwnl0002` \| `stateless_epoch` \| `fleet_ledger`), `consumed_at`, `expires_at` | Atomic write *before* execution (`fsync` or DB unique key); purged after `expiry + 30 s` skew. |
| **`AuditEvent`** | Core `"CWLR"` WAL record (`kind`, `seq`, `prev_sha256`, `payload` [`COWR` request/decision/outcome/refusal `-32025`], `record_sha256`) + CP index (`tenant_id`, `node_id`, `worm_uri`) | Appended locally (`0600`, `flock`) → streamed to WORM → immutable for 90 d–7 yr. |
| **`EvidenceBundle`** | `bundle_id`, `tenant_id`, `time_range`, `cwwal_segments[]`, `approvals[]`, `trust_bundle_snapshot` (historical `kid` pubkeys + rotation/revocation chain), `cwrf_merkle_root` (34 B), `bundle_sig` | Exported on demand, moved out-of-band, verified forever offline via `cowrie verify-bundle`. |

---

## 5. Three End-to-End Workflows

1. **Privileged Tool Call + HITL Approval:** Agent in a `0x80`-tainted session invokes a privileged tool → `cowrie mcp-proxy` hashes canonical args (`args_hash`), checks secret-path & `tools/list` pin, sees no valid V2 token, posts `CapabilityRequest` (optional `StatelessChallengeVerifier` nonce) and waits or returns `-32026 APPROVAL_PENDING` + `request_id` → PDP scores `hitl`, pings Slack/Web Inbox with exact canonical args + taint parent CIDs → OIDC-authenticated human clicks **Approve** → CP writes immutable `Approval`, KMS signs `60 s` `COWRIE_CAP_V2` → proxy verifies Ed25519 + all 8 fields locally, burns nonce, executes tool, appends to `.cwwal`, ships to WORM.
2. **Auditor Pulls Date-Range Evidence & Verifies Offline:** Read-only Auditor requests `(tenant_id, start..end, filter)` via UI/`cowrie-ctl` → Audit Store packs contiguous `.cwwal` segments, `Approval` records, `COWR`/`S3` digests, and the root-signed historical `TrustBundle` into a `CWRF` `EvidenceBundle` → Auditor moves bundle to an air-gapped machine and runs Apache-2.0 `cowrie verify-bundle --root-key tenant_root.pub` (zero network) → core verifies `.cwwal` `prev_sha256` continuity, every V2 signature against the `kid` active at `issued_at`, `args_hash` match to logged args, and Merkle root against customer's daily anchor.
3. **Key Rotation & Incident Revocation:**
   - *Routine rotation:* Operator creates KMS key `kid_n+1` → CP publishes signed `TrustBundle` (`kid_n` = `verify_only`, `kid_n+1` = `active_sign`) → sidecars sync within 10 s → after `max_ttl` (`300 s`), `kid_n` moves to `historical_only` (rejected live, retained for offline audit).
   - *Incident revocation:* Operator revokes `kid`, `session_id`, or `node_id` → CP halts issuance immediately, bumps signed `revocation_epoch` CRL → sidecars fail closed (`ERR_AUTH_MAC_MISMATCH` / `-32025`) on next poll (≤10 s). Worst-case offline blast radius is strictly `≤ max_ttl` (`60–300 s`) + single-use nonce burn; revocation seals into `.cwwal`/WORM.

---

## 6. MVP vs. Later (Ruthless 90-Day Cut for First 10 Customers)

| Area | Ships in 90 Days (MVP — 2–4 Engineers) | Waits (Month 4–12+) |
| :--- | :--- | :--- |
| **Deploy & Tenancy** | Multi-tenant SaaS + self-hosted Docker/Helm (Postgres + S3 WORM + AWS/GCP KMS); RLS/KMS isolation. | Certified Air-Gap/Sovereign OCI bundle, FIPS/PKCS#11 HSM, GovCloud/FedRAMP. |
| **Identity & Keys** | OIDC SSO, 4 fixed RBAC roles, KMS Ed25519 signing, `kid` rotation. | SCIM, custom RBAC, dual-control SoD, customer root ceremony. |
| **Policy & HITL** | YAML allowlists/arg rules/`tools/list` pins, `auto`/`hitl`/`deny`, Slack + Web Inbox. | Break-glass, quorum approvals, GitOps/Terraform, dry-run replay, Jira/ServiceNow. |
| **Verify & Replay** | Signed keyset/CRL poll (10 s), `StatelessChallengeVerifier` + `CWNL0002`, single-region nonce DB. | Multi-region active-active nonce ledger, gRPC push CRL. |
| **Audit & Fleet** | `.cwwal` shipper → S3 WORM, basic search, JSON SIEM webhook, **offline `EvidenceBundle`**, proxy list, manual billing. | FINRA/HIPAA/CMMC/EU Art. 12 (pre–Dec 2, 2027) packs, native Splunk/Sentinel, `StatePage`/`S3` lineage registry, self-serve Stripe metering. |

---

## 7. Packaging & Pricing *(Estimates anchored to [MARKET-BRIEF.md](file:///home/omen/cowrie/reports/MARKET-BRIEF.md))*

| Edition | Mode | Included | Est. Price Range | Target Buyer |
| :--- | :--- | :--- | :--- | :--- |
| **Core** | Local / Self-managed | Full Apache-2.0 core (`COWR`, `A2-Split`, `S3`, `COWRIE_CAP_V2`, `.cwwal`, `mcp-proxy`, `Profile E`/`C`, `cowrie verify-bundle`). | **$0** (Apache-2.0) | Devs, OSS adoption, external auditors. |
| **Team** | SaaS | OIDC SSO, managed KMS, YAML PDP, Slack/Web HITL, ~25 approvers / ~25–50 proxies (Est.), 90 d WORM, JSON SIEM, offline bundles. | **$25K–$75K/yr** *(Est.)* | B2B agent vendors unblocking InfoSec review. |
| **Enterprise** | SaaS or Self-Hosted VPC | BYO KMS/HSM, SCIM, custom RBAC/SoD/break-glass, 1–7 yr WORM, native SIEM/ticketing, compliance packs (FINRA/HIPAA/EU Art. 12), fleet/`S3` lineage, SLA. | **$75K–$300K/yr** *(Est.)* | Finance, healthcare, scaling enterprise AI platforms. |
| **Sovereign / Fed** | Air-Gapped / SCIF | Zero-egress signed OCI/Helm, FIPS/PKCS#11 HSM, sneakernet sync, CMMC/DFARS/ATO pack, `Profile E` DDIL fleet (**$10–$25/seat/mo** or **$50K–$250K/yr** OEM, Est.). | **$150K–$750K/yr** *(Est.; $50K–$150K pilot)* | Defense primes, public sector, air-gapped workstations. |

**Land → Expand (Est., per [MARKET-BRIEF.md](file:///home/omen/cowrie/reports/MARKET-BRIEF.md)):**
**Land (`$25K–$75K/yr`):** Drop-in MCP capability approval + `.cwwal` sidecar + Team CP to unblock one write-capable workflow → **Expand 1 (`$75K–$200K/yr`):** Org-wide OIDC/KMS issuance, cross-agent `S3` verification, SIEM, compliance packs ahead of Dec 2, 2027 EU Art. 12 → **Expand 2 (`$200K–$500K+/yr`):** Full `Profile E` workstation + `Profile C` cloud fleet governance + multi-year forensic vault.

---

## 8. What the Control Plane Explicitly Does NOT Do

- **No prompt-injection firewall:** Does not classify natural language, detect jailbreaks, or decode obfuscated text; pairs beside content guardrails rather than replacing them.
- **No OS, container, or network sandbox:** Provides zero namespaces, `seccomp`, `AppArmor`/`SELinux`, microVMs, or egress filtering; run untrusted MCP servers inside a real sandbox.
- **No host-boundary replacement:** Cannot govern tools invoked directly outside `cowrie mcp-proxy`/SDKs or protect against signing seeds leaked outside KMS/HSM.
- **No cluster KV-cache fabric or semantic memory DB:** Does not compete with LMCache/Dynamo or Mem0; Fleet Registry stores only verified `StatePage`/`S3` provenance metadata.

---

## 9. The Hard Parts (Top 3 Risks & De-Risking)

| Risk | Why It Breaks / Stalls the Build | How to De-Risk |
| :--- | :--- | :--- |
| **1. HITL Latency & Approval Fatigue** | MCP calls time out (30–60 s) waiting on Slack; noisy `0x80` taint prompts cause rubber-stamping or teams turning Cowrie off. | Launch in **shadow/audit mode** to tune allowlists; gate *only* privileged writes; support **two-phase async suspend/resume** (`-32026 APPROVAL_PENDING` + `request_id`) plus short sync wait; add scoped auto-approve arg rules early. |
| **2. Distributed Replay vs. Offline Availability** | Global nonce consensus across N proxy replicas adds latency and breaks air-gap/offline runs; per-replica ledgers allow N× replay. | Default multi-replica cloud proxies to **`StatelessChallengeVerifier`** (replica-bound epoch nonce = zero cross-node consensus); limit central nonce DB to pre-issued async tokens with short TTL (`60–300 s`); keep `CWNL0002` for `Profile E`. |
| **3. Key-Lifecycle Drift (Live vs. Historical Audits)** | Key rotation/revocation easily breaks in-flight tokens or invalidates offline verification of 2-year-old `.cwwal` logs. | Keep core `COWRIE_CAP_V2\0` preimage unchanged; wrap tokens in a canonical `COWR` `kid` envelope checked against a root-signed, hash-chained `TrustBundle` (`active_sign` → `verify_only` → `historical_only`/`revoked_at`) snapshotted into every `.cwwal` checkpoint and `EvidenceBundle`. |

CONTROL PLANE DONE
