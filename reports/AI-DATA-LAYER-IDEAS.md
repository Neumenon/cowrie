# The Live-AI Data Layer: Prior Art, Structural Gaps, and 5-Year Opportunities

> **Status:** Exploratory research memo (Amendment 2) · **Date:** 2026-11-28 · **Scope:** External prior art + Cowrie empirical evidence.  
> **Discipline:** Every claim is tagged `[MEASURED]` (with receipt), `[PRIOR ART]` (with source), or `[FORECAST]`. Take what is useful from existing standards; reject what is fashion.

---

## 1. Landscape: Three Solved Layers and One Missing Seam

The offline AI data stack is no longer fragmented by accident — it has converged around specialized, load-bearing standards (`[PRIOR ART]`):

| Layer | Converged Prior Art | What It Solves Well | What It Leaves Unsolved |
|---|---|---|---|
| **Training & Analytics** | Apache Arrow, Parquet, Iceberg v3 (`VARIANT` shredding), Delta Lake, Lance, Vortex | Zero-copy columnar scans, semi-structured shredding (Iceberg v3 / Snowflake / AWS), multimodal random access & vector indexing (Lance), decoupled logical/physical encodings (Vortex) | Built for batch/analytical queries; knows nothing about LLM token budgets, prompt-cache prefix stability, or untrusted live tool outputs |
| **Dataset Packaging** | MLCommons Croissant 1.0 (JSON-LD / `schema.org`), RO-Crate | Portable dataset discovery, schema/split metadata, archival reproducibility | Static offline manifests; too heavy and non-canonical for sub-millisecond live MCP tool turns |
| **Weights & Supply Chain** | Safetensors, GGUF, in-toto Statements + DSSE + Sigstore `model-signing` (OpenSSF/NVIDIA) | Safe zero-pickle weight mmap, cryptographic hash-manifests + OIDC/Rekor transparency logs for static model directories | Signs *weights at rest*, not *dynamic context slices* entering an agent at inference time |
| **Media & Observability** | C2PA 2.1 (soft bindings & manifests), W3C PROV / PROV-AGENT (2025–26), OpenLineage, OpenTelemetry GenAI & MCP (`params._meta` `traceparent`) | Distributed span identity across MCP hops, post-hoc agent provenance graphs, signed media credentials | Traces *events and blobs*, not deterministic sub-document slices; advisory telemetry, not runtime capability gating |
| **Serving & KV Fabric** | vLLM V1, SGLang RadixAttention, LMCache, NVIDIA NIXL, Mooncake Store, `llm-d` / Dynamo | Sub-ms RDMA/NVLink disaggregated prefill-decode (NIXL), tiered DRAM/SSD KV reuse (LMCache/Mooncake) | Engine-private tensor layouts; zero data provenance, zero schema/taint metadata, no cross-engine KV portability |

**The missing seam is the live agent data plane** between *wire* (MCP/HTTP tool outputs, RAG chunks, API JSON) and *context/audit* (what the LLM actually reads, caches, and cites when invoking downstream side effects). Today that seam is raw, uncanonicalized JSON strings passed by value into mutable chat arrays, stripped of provenance the moment they enter a prompt.

---

## 2. Four Core Questions — Tested Against Evidence

### A. Provenance: Proving the Slice Acted On Equals the Object Stored
Prior art already solves **trace correlation** (`OpenTelemetry` injecting W3C `traceparent`/`tracestate` into MCP `params._meta` `[PRIOR ART]`), **graph vocabulary** (`W3C PROV-AGENT` modeling agents, tool calls, and data handoffs `[PRIOR ART]`), and **envelope signing** (`in-toto` + `DSSE` + `Sigstore` `[PRIOR ART]`).

What prior art does **not** solve is **sub-object slice binding at LLM runtime**: when an agent fetches a 40 KB database dump, reads rows 140–145 via a tool, and executes a write or shell action, nothing in OTel, OpenLineage, or C2PA proves:
1. Which *exact* canonical object (`cid`) and deterministic projection/slice (`pointer=/rows/140..145`, `projection_ver=R2-Compact`) the model actually saw;
2. Whether that slice derived from an untrusted external source (transitive taint);
3. That the subsequent privileged tool call's **exact arguments** were authorized against that lineage (`EXP-B6` `[MEASURED]` proved Cowrie's own V1 `Ed25519` token suffered blank-check argument-swap replay across all 3 host paths because it omitted `sha256(args)` + nonce).

**Design takeaway:** Do not invent another observability graph or signing envelope. Bind a **content-addressed canonical slice receipt** `(object_cid, slice_spec_hash, projection_id, authority_mask)` directly into existing `MCP _meta` / `OpenTelemetry` span attributes and `DSSE` / `PROV-AGENT` records.

### B. One Canonical Record as Context, Cache Key, Retrieval Payload, and Audit Record — Where It Works and Where It Breaks
A single canonical core (`COWR` or `IPLD DAG-CBOR` / `RFC 8785 JCS`) **can** serve all four roles *without semantic drift* **only when three conditions hold**:
- **Deterministic projection:** Context text (`R2-Compact` / Virtual Atlas) is a pure function of the canonical bytes (`100/100` cross-runtime byte identity across Rust/Python/WASM/oracle `[MEASURED: receipt_exp_a7]`).
- **Explicit Envelope Separation (Immutable Body vs. Volatile Header/Trailer):** Putting per-request timestamps or trace IDs inside the hashed canonical payload **destroys** prefix-cache identity (`[MEASURED: receipt_exp_a3]` — appending `request_ts` collapsed Cowrie A2 KV hit from `85.0% → 0.3%`, 5× slower than Raw JSON's `88.9%`!). Separating volatile metadata into an unhashed/trailing envelope fixes this cleanly (`A2-Split`, verified live in `EXP-B2`).
- **Lossless Source Retention:** Context projections (`R2` tables, `B2B` virtual atlases) are *views*, never replacements; the retrieval payload and audit record point to the immutable canonical core (`cid`).

**Where the unified-record dream breaks (hard boundaries, do not paper over):**
1. **Numeric & Schema Evolution:** `RFC 8785 JCS` collapses `100` and `100.0` via ES6 IEEE-754 rules (`[PRIOR ART]`), whereas `DAG-CBOR` and `COWR` preserve distinct `Int` vs `Float64` types (`[MEASURED: receipt_exp_a3]` drops KV hit `85.0% → 0.3%` across polyglot Python/JS producers). Canonical formats require explicit schema coercion or a typed-IR contract to prevent polyglot cache thrash.
2. **Lossy Projections Can Amplify Risk or Fail Global Queries:** In `EXP-A1`/`EXP-A2` `[MEASURED]`, `B2B`'s `head`/`tail` preview surfaced a trailing prompt injection to `LFM2.5-1.2B` (`2` hijacks vs `0` inline), and bounded `2,400`-char slices slowed global aggregations to `0.39×` wall time (`+5.6%–12.5%` tokens).
3. **Engine-Private GPU State:** KV caches are bound to exact engine kernels, quantization blocks, tensor shapes, and even prefill `n_batch` GEMM reduction order (`[MEASURED: receipt_exp_a6, receipt_exp_a7]`). Canonical data records **cannot** double as cross-engine KV blobs.

### C. Cross-Layer Adaptation: Making Loss Explicit and Cheap
Every hop across `wire → context → state → audit` drops information. Treating those transitions as opaque strings is what creates silent cache misses and un-auditable agent actions:

| Boundary | What Is Lost Today | Cheap & Explicit Fix | Irreducible Loss (Accept) |
|---|---|---|---|
| **Wire → Context** | Source authority, schema types, byte identity, volatility markers | Carry `(cid, auth_byte, volatile_split)` in MCP `_meta`; emit deterministic `R2-Compact` / Virtual Atlas only above `>= 8–16 KB` | Tokenizer boundary effects (BPE merges across frame edges) |
| **Context → GPU State** | Object boundaries & per-token trust once mixed by self-attention | Stamp `StatePage` header with ordered list of prefix `doc_cids` + `model_sha` + `layout_ver` + `n_batch` contract | Continuous attention mixing inside activations (taint *must* be conservative/coarse-grained at session or explicit-DAG level) |
| **Context/State → Audit** | Exact slice read vs full blob stored; whether tool args matched authorized intent | Emit `(cid, slice_query_hash, projection_ver, sha256(tool_args), traceparent)` to `.cwwal` / OTel / DSSE | Stochastic sampling unless `temp=0` + fixed batch geometry |

### D. Fragmentation: Pure Waste vs. Load-Bearing Boundaries
- **Pure waste (eliminate):**
  1. Polyglot JSON re-serialization (Go randomized maps, Python `indent=2`, trailing float zeros) destroying provider and local KV prefix caches (`[MEASURED: receipt_exp_a3]`: `0.2% → 85.0%` hit recovery, zero KV written).
  2. Stuffing `>= 16 KB` raw tool JSON inline into LLM prompts when the agent only reads 1–3 fields (`[MEASURED: receipt_exp_a1]`: `−89.4%` gross / `−94.8%` net-new tokens on 80 clean tasks).
  3. Re-serializing identical wire payloads separately for audit logging, caching, and retrieval when a single content-addressed frame serves all three.
- **Load-bearing (DO NOT unify away):**
  1. Columnar analytics & multimodal training containers (`Arrow`/`Parquet`/`Vortex`/`Lance`/`Iceberg v3 Variant`) — they optimize vectorized CPU/GPU scan compression and predicate pushdown; never try to replace Parquet with a row-oriented wire frame.
  2. Engine-private KV layouts & RDMA fabrics (`vLLM`/`NIXL`/`LMCache`/`Mooncake` vs `llama.cpp` GGML) — hardware kernel layouts evolve every model generation (`GQA → MLA → GDN/Mamba/SWA`); portable raw KV is a physics mirage.
  3. Separating transport compression (`zstd`/`lz4`) from canonical identity (`COWR`/`CID`) — compression algorithms evolve; content hashes must not.

---

## 3. Pain Points Ranked by Evidence

| Rank | Pain Point | Status | Evidence Basis |
|---:|---|---|---|
| **1** | **Oversized tool/RAG payloads blowing up context cost & cross-reference accuracy** | **Open (standard-less)** | `[MEASURED: EXP-A1/A2, EXP-B1]` `−84%` to `−95%` tokens, `4/12 → 12/12` multi-fetch accuracy (`p=0.008`); MCP has cursor pagination only, no canonical virtual-atlas/slice convention. |
| **2** | **Silent prefix-cache invalidation across polyglot services & volatile fields** | **Partial** | `[MEASURED: EXP-A3, EXP-B2]` `0.2% → 85.0%` syntactic hit recovery; volatile fields invert (`88.9% → 0.3%`) without explicit immutable/volatile framing. |
| **3** | **Unverifiable agent action provenance & missing argument-bound approvals** | **Open** | `[MEASURED: EXP-A4, EXP-B6]` 4 host bypasses + V1 blank-check replay across all 3 host paths; OTel/PROV-AGENT trace events but do not gate execution or bind slices. |
| **4** | **Local/edge restart & model-swap prefill stalls** | **Partial** | `[MEASURED: receipt_shani_kvquant, EXP-B3]` `49.7×–124.5×` resume on `llama.cpp`; cloud vLLM restarts only win above break-even (`EXP-B4` shows Colab overlayfs `O_DIRECT` ceiling `340 MB/s`, `durable=False` RAM cache `5.93 GB/s`). |
| **5** | **Cross-engine KV cache portability & cellular KV handoff** | **Physically Closed** | `[MEASURED: EXP-A7, EXP-A9]` `355 MB` at 32K is `17×` slower over 5G than resending text; engine tensor layouts fail closed by necessity. |

---

## 4. Seven Ranked Opportunities (Rejecting Fashion)

1. **Canonical Wire-to-Context Virtualization Profile for MCP (`B2B` + Slice CIDs)** — *Evidence: Strong `[MEASURED]` · Effort: Low–Medium*  
   Standardize a size-gated (`>= 8–16 KB`) MCP `_meta` virtualization contract: return a bounded deterministic atlas + `cid` + local `get(cid, pointer|lines|grep)` tool, bypassing small payloads (`< 8 KB`) and global-aggregation hints. Directly monetizes/saves provider & GPU token bills today with zero GPU state coupling.
2. **Immutable-Prefix / Volatile-Trailer Canonicalizer (`A2-Split`)** — *Evidence: Strong `[MEASURED]` · Effort: Low*  
   A lightweight middleware (Rust/WASM/Python, `< 1 µs`) that canonicalizes shared JSON/tool prefixes (`COWR` or `RFC 8785 JCS` profile) while automatically hoisting known volatile keys (`timestamp`, `request_id`, `traceparent`, `nonce`) into a trailing metadata block outside the prefix hash. Zero KV storage required; protects Anthropic/OpenAI/Vertex/vLLM/llama.cpp prompt caches equally.
3. **Argument-Bound Verifiable Slice Receipts (V2 Capability Tokens + OTel/DSSE Bridge)** — *Evidence: Strong (failure proven in `EXP-B6`) · Effort: Medium*  
   Upgrade `Ed25519` declassification tokens to bind `(cid, action, sha256(canonical_args), single_use_nonce, expiry)` and emit `in-toto`/`DSSE`-compatible provenance records linked to MCP `params._meta.traceparent` (`OpenTelemetry` / `W3C PROV-AGENT`). Turns security from a proprietary island into an auditable enterprise control plane — *only* once host-side lineage stripping (`_cowrie_parents`) and path ACLs are enforced.
4. **Policy-Driven Ephemeral StatePage Tiering (`durable=False` Local/Multi-Replica)** — *Evidence: Strong on local/fan-out, bounded on cloud `[MEASURED: EXP-B4, EXP-B5]` · Effort: Medium*  
   Drop the "universal KV disk format" ambition. Position `CWSP` strictly as a **policy-gated local/edge & same-host multi-replica (`N=8` page-cache fan-out)** cache with `durable=False` default (hitting `3.66–5.93 GB/s` burst vs `340 MB/s` overlayfs `O_DIRECT` wall), plus a single-pass `pinned slab` writer. Refuse to save below measured break-even (`context_len`, `expected_reuses`, `layout_ver`).
5. **Typed Polyglot Canonical Coercion Bridge (Arrow/Iceberg `VARIANT` → `COWR`/`R2`)** — *Evidence: Moderate `[PRIOR ART + EXP-A3]` · Effort: Medium*  
   Adapter converting Arrow record batches / Iceberg v3 `VARIANT` columns directly into canonical `R2-Compact` pipe-tables + `B2B` virtual handles without passing through intermediate text JSON. Eliminates the highest-waste serialization hop in RAG/BI agents while keeping Parquet/Iceberg/Vortex where they belong.
6. **Composable `LMCache` / `NIXL` Provenance Sidecar (Manifest-Only, Not Transport)** — *Evidence: Exploratory `[PRIOR ART]` · Effort: Medium–High*  
   Rather than competing with NVIDIA NIXL / LMCache / Mooncake on RDMA/DRAM KV transport (a losing battle in cloud serving), offer a tiny 4 KB `CWSP` / `DSSE` **coordinate & lineage sidecar** that wraps any engine's KV block key with `(model_sha, prefix_doc_cids, taint_mask, tenant_id)` so disaggregated clusters get fail-closed cache isolation without rewriting their transport.
7. **Cross-Device Session Handoff via Plane A Canonical Memory (NOT Raw KV)** — *Evidence: Moderate `[MEASURED: EXP-A9]` · Effort: Low*  
   Ship kilobyte-sized canonical `COWR` virtualized session ledgers + slice handles (`~3–20 KB`) between phone/laptop/cloud instead of 355 MB raw KV blobs. Re-prefill on arrival (or restore raw KV *only* on same-engine LAN/USB-C).

*Fashion rejected:* Building a new columnar analytics format (Vortex/Lance/Parquet win), inventing a proprietary distributed tracing system (OTel `traceparent` in MCP `_meta` won), promising universal cross-engine KV portability (physics & kernel churn forbid it), or pitching client-side prompt fences as a standalone prompt-injection cure.

---

## 5. The Three Ideas Most Likely to Matter in 2031 `[FORECAST]`

By 2031, model architectures will have turned over 3–5 times (hybrid linear/SSM/sparse attention), native provider prompt caches and RDMA fabrics (`NIXL`/`Mooncake`-class) will be commodity, and raw KV file formats from 2026 will be obsolete unless continuously rewritten. Three data-layer primitives survive that churn because they sit **above** model internals and **below** agent reasoning:

1. **Verifiable Canonical Wire-to-Context Framing (`A2-Split` + `B2B` Virtualization):** Even as context windows hit 10M+ tokens and per-token prices fall, *attention dilution* (needle/cross-reference degradation) and *prefix-cache economics* (paying 10% vs 100% input cost + TTFT) persist by information theory and transformer/SSM memory bandwidth physics. A zero-dependency canonicalizer + virtual-atlas slice protocol stays useful across every frontier model and API provider.
2. **Sub-Document Cryptographic Provenance & Argument-Bound Action Receipts:** As enterprises move from read-only copilots to autonomous agents touching production money, code, and patient/financial records, regulators and security teams will require proof of *which exact external slice* influenced *which side-effecting tool call* — bridged cleanly into `OpenTelemetry` (`traceparent`), `W3C PROV-AGENT`, and `in-toto/DSSE` audit trails.
3. **Explicit Loss & Policy Contracts at the Data–Compute Seam:** The durable systems insight is not "save all KV" or "canonicalize everything," but encoding **machine-checkable contracts** at each boundary (immutable vs. volatile spans, size thresholds for virtualization, break-even gates for state persistence, and fail-closed engine/layout coordinates). Everything that obeys those contracts composes; everything that hides them leaks tokens, latency, or authority.
