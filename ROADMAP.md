# Cowrie (`v1.3.1`) Ecosystem Connectors Ledger & Product Roadmap

**Repo:** `OmenWorks/cowrie` (`v1.3.1`) · **Packages:** `cowrie-ai==1.3.1` published on PyPI (sdist + `manylinux_2_39_x86_64` wheel) and [GitHub Release `v1.3.1`](https://github.com/OmenWorks/cowrie/releases/tag/v1.3.1) (Apache-2.0 Core); npm `cowrie-ai` and crates.io `cowrie-core`/`cowrie-cli` **not published** · **Last Updated:** 2026-12-01  
**Core Architecture ([`reports/FINAL-SUMMARY.md`](reports/FINAL-SUMMARY.md)):** One zero-dependency canonical core (`COWR`/`CWRF`, `A2-Split`, `S3` semantic capsules, Capability V2 `COWRIE_CAP_V2\0`, Autonomy Leases `COWRIE_LEASE_V1`, durable `CWNL0002` / `StatelessChallengeVerifier`, `.cwwal`, offline `cowrie verify-bundle`) split into two explicit deployment profiles:
- **Profile E (`edge` — Local Workstation):** `durable=True`, `StatePage >= 4K` (`32K–250K` RTX 3090 `llama.cpp`: `76.7× → 175.6×` TTFT, `12.1× → 59.0×` cold E2E-64, `73×` warm, `100%` parity), `B2-b` ON (`16 KB`, grammar-gated local loops), durable `CWNL0002`.
- **Profile C (`cloud` — Single-Node Multi-Tenant Serving):** `durable=False` (`/dev/shm` or dedicated local NVMe), `StatePage` **hard-gated OFF `< 32K` (`< 64K` dense 8B) and OFF on `overlayfs`**, fail-closed on vLLM `MambaSpec` hybrids (`Qwen3.5-35B-A3B` `1.30×` at 32K, `0/64`), `B2-b` **OFF** on cached cloud APIs, `StatelessChallengeVerifier`.
- **Honest Security & Claim Discipline ([`docs/SECURITY.md`](docs/SECURITY.md), [`docs/AUTONOMY-LEASES.md`](docs/AUTONOMY-LEASES.md), [`RETRACTION.md`](RETRACTION.md)):** Never claim Cowrie is a prompt-injection firewall or cite retired v1.2 benchmark headlines. Cowrie is a **verified container, provenance ledger, autonomy-lease runtime, and capability-gated proxy boundary** (`12/12` attack classes, `205/205` attacks refused in [`receipt_security_v1_3_summary.json`](receipts/receipt_security_v1_3_summary.json); audit regressions `9/9`; Rust `31/31`).
- **Commercial Layer ([`reports/MARKET-BRIEF.md`](reports/MARKET-BRIEF.md), [`reports/CONTROL-PLANE.md`](reports/CONTROL-PLANE.md)):** Apache-2.0 Core stays free and 100% offline-verifiable (`cowrie verify-bundle`); commercial monetization lives in the closed-source **Control Plane** (KMS/HSM `COWRIE_CAP_V2` issuance, YAML PDP, Slack/Web HITL Inbox with `-32026 APPROVAL_PENDING`, CRL `revocation_epoch`, WORM `.cwwal` + `EvidenceBundle` vault).

---

## 1. Connectors Inventory & Live Verification Status (`v1.3.1`)

| # | Connector / Surface | Profile / Scope | Entrypoint / Source | Verification Evidence | Status |
|---:|---|---|---|---|---|
| 1 | **Python Wheel + Native CLI** | Core (`E` + `C`) | `pip install cowrie-ai==1.3.1` → `cowrie` ([`pyproject.toml`](pyproject.toml), [`setup.py`](setup.py)) | Self-contained `manylinux_2_39_x86_64` wheel + sdist bundling `libcowrie_core`, `cowrie` CLI (incl. `verify-bundle` & `lease`), `cowrie.profiles`, `cowrie.evidence`, `cowrie.integrations.*`, `cowrie_vllm_adapters` | **Published (`1.3.1`)** on PyPI & [GitHub Release `v1.3.1`](https://github.com/OmenWorks/cowrie/releases/tag/v1.3.1) |
| 2 | **Node / WASM SDK** | Core (`E` + `C`) | Build from source ([`wasm/`](wasm/), [`wasm/mcp-mediator.mjs`](wasm/mcp-mediator.mjs)) — npm `cowrie-ai` **not published** | Zero-import `cowrie_core.wasm` (`135.2 KiB` gzipped in `v1.3.1`, [`receipt_v1_3_wasm_and_binaries.json`](receipts/receipt_v1_3_wasm_and_binaries.json)), Capability V2 + `StatelessChallengeVerifier`, `--mode observe\|enforce`, `706/706` WASM-applicable cases in the `753`-case differential harness | **Built & Verified (`1.3.1`)** (npm not published) |
| 3 | **MCP Proxy & Autonomy Leases** | Core (`E` + `C`) | `cowrie mcp-proxy`, `cowrie mcp-config`, `cowrie lease` ([`crates/cowrie-cli/src/main.rs`](crates/cowrie-cli/src/main.rs), [`docs/AUTONOMY-LEASES.md`](docs/AUTONOMY-LEASES.md)) | Security V2 (`205/205` attacks refused), audit regressions `9/9`, Rust `31/31`, T0/T1/T2 leases + rollback, sub-16KB taint survival, secret-path symlink blocking, pinned `tools/list` rug-pull check (`-32025`), `.cwwal` audit; `B2-b` gated to Profile E | **Built & Verified (`1.3.1`)** |
| 4 | **Offline Evidence Verifier** | Core (Offline Audit) | `cowrie verify-bundle <bundle.cwrf> --root-key <pub>` ([`crates/cowrie-core/src/evidence.rs`](crates/cowrie-core/src/evidence.rs), [`python/cowrie/evidence.py`](python/cowrie/evidence.py)) | `tests/test_evidence_bundle.py` (`7/7`: `CWRF` Merkle root, root-signed `TrustBundle` rotation/revocation, `.cwwal` chain + rollback anchor, `COWRIE_CAP_V2` + `args_hash`) | **Built & Verified (`1.3.1`)** |
| 5 | **vLLM V1/V4 (`CowrieKVConnectorV1`)** | `Profile C` (`≥32K`, non-`overlayfs`, pure-attn) | [`adapters/vllm/cowrie_kv_connector.py`](adapters/vllm/cowrie_kv_connector.py), [`_plugin.py`](adapters/vllm/_plugin.py) | Blackwell 95 GiB (`vLLM 0.34.0` V4): `Llama-3.3-70B-AWQ` `32K` TTFT `15.37×` / E2E64 `5.91×` (`64/64`), `GLM-4.5-Air` `3.30×` (`3/3` QA; `46/64` AWQ nondet, native `1/64`), `Mixtral-46.7B` `7.01×`/`3.15×` (`64/64`), `Llama-3.1-8B-FP8` `64K` `2.79×`; `Qwen3.5-35B-A3B` `1.30×` at 32K and fail-closed (`MambaSpec`) (`tests/test_vllm_kv_connector_unit.py`) | **Built & Verified (`1.3.1`)** (draft PR kit staged; `TP>=2` blocked on 2-GPU quota) |
| 6 | **`llama.cpp` StatePages** | `Profile E` (`durable=True`, `>= 4K`) | `#include "cowrie_llama_statepage.hpp"` ([`adapters/llama-statepage/`](adapters/llama-statepage/)) | Live RTX 3090 `Qwen3.5-9B` (`32K → 250K`): TTFT `76.7× → 175.6×`, E2E-64 `12.09× → 58.98×` cold (`73.01×` warm), `KL=0.00`, `100%` parity ([`receipts/RUN-INDEX.md`](receipts/RUN-INDEX.md)) | **Built & Verified (`1.3.1`)** |
| 7 | **LangGraph / LangChain** | Core (Capability V2) | `CowrieLangGraphGuard` ([`python/cowrie/integrations/langgraph.py`](python/cowrie/integrations/langgraph.py)) | Unit & real `langgraph` + `langchain-core` tested; Capability V2 + durable `CWNL0002` + `make_langgraph_interrupt_approver` HITL | **Built & Verified (`1.3.1`)** |
| 8 | **PydanticAI** | Core (Capability V2) | `CowriePydanticAIGuard` ([`python/cowrie/integrations/pydantic_ai.py`](python/cowrie/integrations/pydantic_ai.py)) | Unit & real `pydantic-ai-slim 2.77.0` tested; preserves `RunContext`, Capability V2 HITL | **Built & Verified (`1.3.1`)** |
| 9 | **OpenAI Agents SDK** | Core (Capability V2) | `CowrieOpenAIAgentsGuard` ([`python/cowrie/integrations/openai_agents.py`](python/cowrie/integrations/openai_agents.py)) | Unit & real `openai-agents 0.26.0` tested; strips `_cowrie_cap_v2`/`_cowrie_declassify`, async HITL | **Built & Verified (`1.3.1`)** |
| 10 | **Hugging Face Diffusers** | `Profile E` | `wrap_pipeline_encode_prompt` ([`python/cowrie/integrations/diffusers.py`](python/cowrie/integrations/diffusers.py)) | Real `torch 2.9.1+cu128` (`bf16`/`fp16`/`fp32` bit-exact HMAC `CWSP` round-trip) | **Built & Verified** |
| 11 | **ComfyUI** | `Profile E` | [`adapters/comfyui/nodes.py`](adapters/comfyui/nodes.py) | Real `torch` `CONDITIONING` round-trip + Capability V2 gate | **Built & Verified** |
| 12 | **Cloudflare Workers** | `Profile C` (Edge) | [`adapters/cloudflare-workers/`](adapters/cloudflare-workers/) | Node v22 + `WebAssembly.Module` + `CowrieMcpSessionDO` eviction survival (`10/10` pass), Capability V2 + `StatelessChallengeVerifier` | **Built & Verified (`1.3.1`)** |
| 13 | **LanceDB → Sealed MCP** | Core (`E` + `C`) | `query_lancedb_sealed` ([`python/cowrie/integrations/lancedb.py`](python/cowrie/integrations/lancedb.py), [`adapters/lancedb/cookbook_lancedb_mcp.py`](adapters/lancedb/cookbook_lancedb_mcp.py)) | Cookbook verified (`31.6 KB → 2.3 KB`, `−92.63%` in synthetic fallback / `>90%` vector hoisting), `0x04 -> 0x80` taint + Capability V2 | **Built & Verified (`1.3.1`)** (draft PR kit staged) |
| 14 | **Eureka LLM & Creative v7** | `Profile E` (Internal) | [`adapters/eureka/`](adapters/eureka/) | Live RTX 3090 6-turn agent kill/restart (`99.49%` Turn-4 hit, `13.89×` restart, `6.98×` 6-turn speedup); *public packaging tracked separately* | **Built & Verified (Internal)** |

---

## 2. Release & Distribution Checklist (`v1.3.1` — Phase 0)

- [x] **72-Run Empirical Reframe + Security Summary (`Profile E`/`C`, `A2-Split`, `S3`, Security V2 `205/205`)** complete and indexed in [`receipts/RUN-INDEX.md`](receipts/RUN-INDEX.md).
- [x] **Formal & Differential Verification** complete: **40 Lean 4 theorems** (`26` Lean kernel mutants `LM01`–`LM26` + `16` constructive refutations `R1`–`R16`), 753-case differential harness (0 disagreements), 4 `cargo-fuzz` targets, `FINDING-01`/`02`/`04`/`06` resolved, `FINDING-05` mitigated via `WalStore::open_anchored`.
- [x] **Audit Hardening & Autonomy Leases (`COWRIE_LEASE_V1`):** Regression suite `9/9` green, Rust `31/31`, tiered T0/T1/T2 leases + snapshots + digest + rollback shipped ([`docs/AUTONOMY-LEASES.md`](docs/AUTONOMY-LEASES.md)).
- [x] **Offline `cowrie verify-bundle`** implemented in Rust Core/CLI + C-ABI + Python (`tests/test_evidence_bundle.py` `7/7` pass).
- [x] **Public Honesty & Open Science:** `RETRACTION.md`, `CITATION.cff`, and `receipts/receipt_v1_3_wasm_and_binaries.json` committed.
- [x] **Merge `v1.3.1` cleanly to `origin/main`** and verify full test matrix green.
- [x] **Tag & GitHub Release `v1.3.1`:** [GitHub Release `v1.3.1`](https://github.com/OmenWorks/cowrie/releases/tag/v1.3.1) published with sdist, `manylinux_2_39_x86_64` wheel, and `SHA256SUMS.txt`.
- [x] **Publish `cowrie-ai==1.3.1` to PyPI:** Live (`pip install cowrie-ai==1.3.1`; `1.3.0` yanked as superseded).
- [ ] **Publish `cowrie-ai` to npm & `cowrie-core`/`cowrie-cli` to crates.io:** Not yet published; build from source until live.
- [ ] **Archive & Mint DOI:** Zenodo DOI + Software Heritage snapshot on `v1.3.1` tag (pre–Jan 3, 2027 NLnet deadline).

---

## 3. Commercial Control Plane & Upstream Distribution (Phases 1–3)

### Phase 1 — Closed-Source Control Plane MVP (Commercial Add-On)
- [x] **MVP Core Built & End-to-End Tested (Commercial Add-On):**
  - Root-signed `TrustBundle` + Ed25519 `kid` rotation (`active_sign` → `verify_only` → `historical_only` / `revoked_at`) + CRL `revocation_epoch` feed + pluggable KMS signer interface.
  - YAML Policy Engine (PDP: `auto` / `hitl` / `deny`, canonical `COWR` arg rules, `tools/list` pin enforcement).
  - Capability V2 Issuance (`COWRIE_CAP_V2\0`, `≤300 s` TTL, two-phase async `-32026 APPROVAL_PENDING`) + Web Approvals Inbox UI + Slack webhook payload builder.
  - Authenticated `.cwwal` WORM store + date-range `CWRF` `EvidenceBundle` exporter verified 100% offline by Apache-2.0 `cowrie verify-bundle`.
- [ ] **Pilot Packaging:** Packaged on demand for initial design partners (Docker Compose / Helm chart with Postgres, S3 Object Lock WORM, and AWS/GCP KMS).

### Phase 2 — Draft-First Upstream Connector PRs & Proof Hub
- [x] **Draft PR #1 (`vllm-project/vllm`):** Staged honest `Profile C` (`≥32K`, non-`overlayfs`, fail-closed `MambaSpec`) `examples/others/cowrie/` kit with Blackwell receipts (awaiting owner approval to open).
- [x] **Draft PR #2 (`lancedb/vectordb-recipes`):** Staged `LanceDB → Cowrie Sealed MCP Frame` (`>90%` vector hoisting, `−92.6%` cookbook fallback + `COWRIE_CAP_V2` provenance boundary) kit (awaiting owner approval to open).
- [x] **Deploy Public Website Updates:** Deploy synced `v1.3.1` / Lean 4 sources on `omenworks.dev`, `femiadeniran.com`, and `mostlyquantized.com` linking `RETRACTION.md` + `v1.3.1` receipts.
- [ ] **MCP & ComfyUI Directories:** List `cowrie-ai==1.3.1` on Official MCP Registry, Smithery, Glama, Cursor Directory, and ComfyUI Registry.
- [ ] **NLnet Open Internet Stack (`€5k–€50k`, due Jan 3, 2027 12:00 CET):** Submit Cowrie open binary container + Lean 4 formal verification + offline `verify-bundle` proposal.

### Phase 3 — Next Engineering Unlocks (v1.3.2+ Backlog)
- [ ] **Query-blind `S3` capsule ablation** (validating general cross-model distillation without query peeking).
- [ ] **Layer-ring-streamed pinned KV slabs** in `CowrieKVConnectorV1` for latency-SLO cloud serving.
- [ ] **`TP >= 2` multi-GPU vLLM benchmark** once 2-GPU cloud quota clears.
- [ ] **Streamable HTTP/SSE `cowrie mcp-proxy`** + interactive local CLI approver (`cowrie approve`) wired to Control Plane `-32026 APPROVAL_PENDING`.
- [ ] **Wire-format v3 monotonic superblock (`FINDING-05`)** for unanchored standalone `.cwwal`/`CWSP` rollback detection.

## SUMMARY
Canonical `v1.3.1` ledger of all 14 Cowrie connectors (mapped to Profile E/C and Capability V2), honest claim discipline (`RETRACTION.md`), release/PyPI/npm checklist, commercial Control Plane MVP status, draft-first upstream PR kits (`vLLM`, `LanceDB`), and `v1.3.2+` backlog.
