# Cowrie Next-Level Orchestration — Decision Log

**Date:** 2026-11-28  
**Workspace:** `/home/omen/cowrie` (`feat/cloud-lane-01`, HEAD `189d7d3` + untracked `EXP-A1..A10`, `bench/bench_write_path.py`, `reports/`, `docs/*.draft.md`)  
**Rule:** Evidence first. Every number carries model/runtime/context/baseline/sample/receipt path. Unreceipted projections are tagged `MODELED` or `FORECAST`. Cold-prefill vs native-prefix-cache baselines are never averaged.

---

## Phase 0 — Evidence Base Freeze (2026-11-28)

### Files Read (Not Re-Run)
- Docs: `docs/USES-DEEP-DIVE.md`, `docs/ai-data-format.md`, `docs/CLOUD-LANE-01.md`, `docs/ECONOMIC-IMPACT-AND-OUTREACH.md` (header/pricing check), `reports/cowrie-latest-claims-audit-2026-11-28.md`
- Receipts: `receipts/receipt_exp_a1_b2b_token_and_latency.json` through `receipts/receipt_exp_a10_economics.json`, `receipts/receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json`, `receipts/receipt_exp04_roster_kv_probes_blackwell_2026-11-28.json`, `receipts/receipt_shani_kvquant.json`, `receipts/receipt_v1_2_complete.json`, `receipts/receipt_v1_2_b2_live_paired.json`, `receipts/receipt_v1_2_formal_bend.json`, `receipts/receipt_v1_2_formal_lean.json`, `receipts/receipt_v1_2_wasm_and_parity.json`, `receipts/receipt_v1_1_hardening.json`, `receipts/receipt_vllm_cowrie.json`, `receipts/receipt_live_all.json`, `receipts/c0-v7-cowrie-receipt.txt`, `receipts/c0-v7-e2e-receipt.txt`, `docs/ai-data-format-assets/bench_receipt.json`
- Benchmark source & prior trace reference: `bench/bench_write_path.py` and uncommitted local trace summary recorded in `/home/omen/Documents/cowrie-where-we-stand-2026-11-28.html` (lines 815, 928, 1109–1130).

### Verification Findings & Discrepancies Caught Against Starting Brief
1. **B2B (`EXP-A1`, `EXP-A2`, `receipt_v1_2_b2_live_paired.json`):** Starting brief confirmed (`−89.4%` gross / `−94.8%` net-new on `80` clean standard tasks, `2.48×` wall; `70/80 vs 62/80`, `p=0.1338`; multi-fetch `12/12 vs 4/12`, `p=0.0078`; pooled 32 edge tasks `1.02×` wall, `24/32 vs 16/32`, `p=0.0078`; hijacks `0 vs 2` on `LFM2.5-1.2B` via atlas `tail:` preview; `<4 KB` blowup `+110.1%` to `+111.2%` gross, `0.52×–0.56×` wall). Added exact nuance: global aggregation (`n=8`) regresses `+5.6%–12.5%` gross and `0.39×` wall on `9B`; extra LLM turn is `371.7 ms/get` pooled (`624.5 ms/get` on `9B`) vs `0.29 ms/get` local slice (`1,280×` gap); original `orig16` script leaked 8 hints incl. `"July 5"`.
2. **A2 (`EXP-A3`):** Confirmed (`0.2% → 85.0%` syntactic hit across 8 variants on `Qwen3.5-9B`, `1,210–2,134 ms → 170.9–177.8 ms` = `7.0×–12.4×`, `−27.6%` tok, `0 B` KV written; semantic 3-case avg `29.8% → 0.3%`; volatile `"request_ts"` inversion `88.9%` / `177.95 ms` raw vs `0.3%` / `889.34 ms` A2 = `5.0×` slower). Added exact nuance: `100` vs `100.0` misses (`0.3%`), and `TAG_TENSOR_REF` requires `resolved_frame_cid`.
3. **StatePage (`receipt_shani_kvquant.json`, `receipt_v1_2_complete.json`, `receipt_exp04_*`):** Confirmed and strictly segregated by baseline: `27.24 ms` warm (`124.5×`) / `68.22 ms` cold (`49.71×`) on `llama.cpp` 9B 13.8K Q4_0 vs `3,391.47 ms` cold prefill; `5.64×` on `vLLM 0.15.0` 12L `Qwen3` vs cold prefill (no native arm); `1.607×` (`162.92 → 101.36 ms`, `99.10%` hit, `6,918.29 MB/s` load, `64/64` parity) on `vLLM 0.34.0` real 31B `GLM-4.7-Flash-AWQ` Blackwell vs native prefix cache across OS restart.
4. **Save path & `bench_write_path.py` provenance split (IMPORTANT):**
   - Live Blackwell (`receipt_exp04`): `212.22 MB/s` (`3,200.334 ms` for `679.18 MB`), `6.54×` slower than recompute (`489.62 ms`), `+166.42 ms` cold foreground TTFT tax, `17.57` reuses/4K shard (`51.99` single-prompt restores across 3-shard total save; `−308.2%` at `R=1`).
   - Local GPU-free `bench_write_path.py` has **two local runs** referenced across docs and **no committed standalone JSON receipt**: (a) uncommitted settled btrfs trace (`1,846.81 ms` 3-copy staging of `~2.8 s`, `42.29 ms` Merkle, `339.53 ms` `write()`, `256.11 ms` `fsync()`, `182.20 ms = 3,727.8 MB/s` `durable=False` 3T fast path, `75.97 ms` pre-faulted 1D slab); and (b) `EXP-A10`/`USES-DEEP-DIVE.md` anchors (`3,293.3 ms = 206.2 MB/s` staging, `110.1 ms = 6,171.7 MB/s` slab, `466.4 ms = 1,456.1 MB/s` Rust 1T, `185.4 ms = 3,662.9 MB/s` `durable=False` 3T preview, `482.2 ms = 1,408.6 MB/s` `O_DIRECT` 4T+fsync). Decision: cite both honestly, explicitly flag the uncommitted trace, and keep live post-fix cloud throughput (`3–6 GB/s`) tagged `FORECAST`.
5. **Layout v3 gate (`receipt_exp04_roster_kv_probes`):** Confirmed: `Qwen3.6/3.8` (`4` groups / `64` tensors, `MambaSpec` + folded GQA) and `Inkling-2-Mini` (`12` groups / `96` tensors, `conv_state` + SWA + Full, requires `vLLM >= 0.35.0`) fail closed cleanly; `GLM-4.7-Flash-AWQ` (`1` group / `47` MLA) passes.
6. **Security (`EXP-A4`, `EXP-A5`, `claims-audit`):** Confirmed: 4 live host-boundary bypasses + Python guard over-tainting + `wasm/test_adversarial.mjs:133` fixture failure; `26/26` tamper cases refused + 2 operator edges (`expected_doc_cid=""`, `verify_hash=False`).
7. **Determinism (`EXP-A6`), Multi-Replica (`EXP-A8`), Handoff (`EXP-A7`, `EXP-A9`), Formal (`Bend` + `Lean 4`), Unsupported:** All verified verbatim against receipts. Added `EXP-A8` post-`fork()` `6.13×–6.43×` verify cliff (`sha256.rs:722`).

---

## Phase 1–3 — First Draft, Experimental Lessons & Architecture Call (2026-11-28)

### Key Decisions Recorded
- **D1 (Draft scope):** Consolidate Phase 1 (6 Fixable vs 8 Not-Fixable), Phase 2 (11 experiment belief-updates: `EXP-04` + `EXP-A1..A10`, plus 5 day-one decisions), and Phase 3 (explicit answers to 5 architecture questions + diagram-in-words + reversible/irreversible boundary) in `reports/NEXT-LEVEL-DRAFT.md` (≤ 6 pages, honest, zero marketing).
- **D2 (Primary wedge):** Keep **B2B** as primary wedge (with hard `< 16 KB` floor & tainted `tail:` suppression); bundle **A2** silently underneath as sub-threshold optimizer once volatile-field splitting lands. Reject A2 as standalone first touch due to the `5.0×` volatile-field inversion footgun.
- **D3 (StatePage role):** Demote **StatePage (`CWSP`)** from universal headline to specialised Plane C acceleration tier for (a) local/edge hybrid SSM+KV, (b) creative text-encoder/DAG caching, and (c) shared-storage `1→N` fan-out / `>=32K` vLLM restart recovery (gated behind the write-path fix).
- **D4 (Layout v4 boundary):** Keep `crates/cowrie-core` opaque to engine tensor layouts; implement `VLLM_LAYOUT_VER=4` strictly as an **adapter plugin** failing closed on unknown specs.
- **D5 (Policy Engine):** Make a runtime **Admission & Routing Policy Engine** mandatory so developers never trigger `< 4 KB` blowups, volatile-field inversions, or sub-break-even saves by accident.
- **D6 (5-year topology):** One modular core (`Plane A/B/D` + opaque `Plane C` + Policy Engine) serves both local-first fleets and cloud multi-tenant, **only** by decoupling Plane C persistence and enforcing host-owned tenant/lineage isolation.

---

## Phase 4 — Carbon Critic Swarm (Pending)
- Spawn 4 independent subagents (`CARBON-1` Systems Architect, `CARBON-2` Security, `CARBON-3` Economics, `CARBON-4` Five-Year Product) to attack `reports/NEXT-LEVEL-DRAFT.md` without inventing unsupported numbers.

## Phase 5 — Synthesis, Revision & Final HTML Pitch (Pending)
- Synthesize critiques in `reports/carbon/SYNTHESIS.md`, revise `reports/NEXT-LEVEL-DRAFT.md` only where forced, and render `/home/omen/Documents/cowrie-next-level-pitch-2026-11-28.html`.

---

## Phase 4 — Carbon Critic Swarm & Forced Revisions (2026-11-28)

### Critic Roster & Verdicts
- **CARBON-1 (Systems Architect, `reports/carbon/CARBON-1.md`):** **`FATAL`** — Exposed cloud multi-tenant Plane C as a single-host POSIX `mmap` illusion (`EXP-A8` single-host page cache, `tp=1`, `geteuid()`, no distributed lock/transport, `32K`/`128K` exceeding `1–4 GiB` pinned slabs under cgroup v2) and exposed the Policy Engine's clairvoyance paradox (`R` unknown at cold-store time; burst page-cache `B_save` collapses post-SLC).
- **CARBON-2 (Security Critic, `reports/carbon/CARBON-2.md`):** **`FATAL`** — Exposed blank-check `Ed25519` V1 tokens (`target_cid || action_u8 || expiry`, missed by Draft F3), `<16 KB` metadata drop (`wasm/test_adversarial.mjs:133`), fail-open C-ABI storage pins (`expected_doc_cid=""`, `runtime_id=""`), and the sticky-taint `--mode observe` lockout trilemma.
- **CARBON-3 (Economics Critic, `reports/carbon/CARBON-3.md`):** **`FATAL`** — Proved Blackwell 4K E2E delta is only `1.009×` (`−21.83 ms`, `$2,119/yr` neocloud / `$5,449/yr` hyperscaler per 8-GPU node `[MODELED]`), proved B2B `3.24×–3.90×` output tokens absorb `31.8%–43.2%` of `$2/$10` API spend (turning `+47.1%–70.2%` costlier vs `100%`-cached inline, though still `−90.3%–91.6%` cheaper on fresh uncached dumps), and exposed zero Apache-2.0 proxy toll-booth moat.
- **CARBON-4 (Five-Year Product Critic, `reports/carbon/CARBON-4.md`):** **`FATAL`** — Exposed the 16-mechanism unified platform as four unrelated 2026 workarounds held together by a `DO NOTHING` Policy Engine, each absorbed by 2031 (MCP v2/v3 + code-exec, native hybrid engines, OS/microVM sandboxes), leaving only the zero-dep formally verified cryptographic artifact & provenance kernel (`COWR` + `CWRF`/Merkle/`Ed25519` + `.cwwal`) durable to 2031.

### Decisions Updated in Rev 2 (`reports/carbon/SYNTHESIS.md` & `reports/NEXT-LEVEL-DRAFT.md`)
- **D7 (Amputation of Cloud Multi-Tenant Plane C):** Retracted cloud multi-tenant/RDMA `CWSP` caching; scoped `CWSP` strictly to single-host/dedicated local NVMe (`llama.cpp`, `Eureka`, Creative encoders/DAGs); deferred `VLLM_LAYOUT_VER=4` to partner-gated external plugin work.
- **D8 (Amputation of Standalone Wire-Taint Firewall & `CWZM`/`CWIV`):** Demoted Plane D to cryptographic artifact/provenance kernel + sandbox-paired `Ed25519` V2 single-use argument-bound hooks; decoupled `<16 KB` provenance metadata from virtualization threshold; banned empty `expected_doc_cid`/`runtime_id` in C-ABI; froze `CWZM`/`CWIV` outside core thesis.
- **D9 (2031 Durable Core vs 2026–2028 Tactical Wedge):** Re-centered the 5-year thesis on the **Cryptographic Artifact & Provenance Kernel** (`COWR` + `CWRF`/Merkle/`Ed25519` V2 + `.cwwal`, `77` laws, `102.2 KiB` WASM), explicitly framing `B2B` as a time-boxed 2026–2028 adoption wedge for fresh uncached `>=16 KB` payloads, and replacing clairvoyant `R` prediction with explicit static-prefix / 2-hit admission throttled by physical NVMe writeback.
- **D10 (Not-Fixable Count Updated):** Expanded hard lists to **6 Fixable / 9 Not-Fixable** (adding NF9: 4K decode-bound E2E Amdahl ceiling & single-host POSIX non-distributed boundary).

---

## Phase 5 — Final Self-Contained HTML Pitch & Self-Check (2026-11-28)

- **Output Path:** `/home/omen/Documents/cowrie-next-level-pitch-2026-11-28.html`
- **File Size:** `86,455 bytes` (`84.43 KiB`).
- **Self-Check Verification:**
  1. **HTML5 Parse & Tag Balance:** PASS (`PARSE_ERRORS: []`).
  2. **Zero External Assets:** PASS (`EXT_TAG_REFS: []`, `RAW_HTTP_OR_IMPORT: []`; inline CSS, system fonts, inline SVG).
  3. **390 px Mobile Viewport Check (Live Headless Chrome CDP):** PASS (`docW: 390`, `bodyW: 390`, `winW: 390`, `overflow: false`, `offenderCount: 0`).
  4. **Print CSS:** `@media print` included with clean borders and `break-inside: avoid`.


---

## Owner Amendments 1 & 2 — Multi-Engine Experiments (`EXP-B1..B6`) & Data-Layer Research (2026-11-28)

### Experiments Run (All Receipted under `receipts/receipt_exp_b1..b6_*.json`)
1. **EXP-B1 (`receipts/receipt_exp_b1_b2b_multi_engine.json`):** Paired zero-leakage 12-task B2B vs Inline across **5 models × 2 engines** (`llama.cpp` RTX 3090: `Qwen3.5-9B`, `Kev-4B`, `Qwen2.5-7B-Instruct`; `vLLM 0.34.0` Colab G4 Blackwell: `Llama-3.1-8B-Instruct-FP8`, `GLM-4.7-Flash-AWQ` `enable_thinking=False`).
   - **CONTRADICTION (Draft Lost):** Pooled large (`n=50`): `−78.0%` gross / `−90.5%` net tokens, `−86.3%` modeled uncached `$2/$10` (`+115.2%` costlier vs `100%`-cached at `3.19×` output tok) — **but key-name lookup accuracy regressed `43/50 (86.0%) → 17/50 (34.0%)` (`p=6e-6`) across 5/5 models**, traced to shipped `project_virtual_atlas` omitting `grep` examples and `query_frame_slice` root-object string grep truncation; plus Blackwell `GLM-4.7` ran `0.44×` wall (`2.27×` slower).
2. **EXP-B2 (`receipts/receipt_exp_b2_a2_multi_engine.json`):** Paired Raw JSON vs A2 vs **live `A2-Split` (`F4` fix)** across the same **5 models × 2 engines**.
   - **UNANIMOUS 5/5 WIN:** Syntactic KV hit `0.0%–0.4% → 98.2%–100.0%` (`4.27×–148.51×` prefill, `−27.5%` to `−30.4%` tok, `0 B` KV written); volatile `request_ts` recovered from `0.0%–0.6%` (broken A2) to **`85.1%–99.1%`** on 5/5 models.
3. **EXP-B3 (`receipts/receipt_exp_b3_statepage_multi_engine.json`):** Multi-engine StatePage cold + warm + 64-tok E2E + greedy parity + layout gate.
   - `llama.cpp` (`btrfs` NVMe): **6/6 cells PASS across 4 architectures** (`Qwen3.5-9B` 5.3K/16K, `Qwen2.5-7B` 5.3K/16K, `Kev-4B` 5.3K, non-Qwen `LFM2.5-8B-A1B` 4.4K `54.4 MB`) — `64/64` exact parity, `KL=0.00`, `10.57×–48.89×` cold / `27.1×–146.3×` warm, `2.58×–6.89×` cold E2E; `Qwen2.5-7B` 16K (`915.8 MB`) save hit `274.5 MB/s` empirically confirming NF6.
   - `vLLM 0.34.0` Blackwell: `GLM-4.7-Flash-AWQ` 19.7K (`2.10 GB`) escaped 4K Amdahl (**`3.61×/4.16×` TTFT, `1.343×/1.357×` E2E**, `6.49/8.67 GB/s` load, `64/64` parity `a1==b2_cold==b3_warm` while native `a1 vs a2` diverged at tok 14); **CONTRADICTION:** pure-GQA `Llama-3.1-8B-Instruct-FP8` **BLOCKED** at `layout_ver=3` (`LBNHC (8912,8,64,256)`), making `4/5` real Blackwell models fail closed (alongside `Qwen3.6/3.8` & `Inkling-2-Mini`).
4. **EXP-B4 (`receipts/receipt_exp_b4_write_path_multi_fs.json`):** 2-filesystem write decomposition (`btrfs` NVMe vs Colab G4 `overlayfs`, 3 rounds settled).
   - **CONTRADICTION (Draft Lost):** On Colab `overlayfs`, Python staging is only `214.25 ms`, while `fsync()` is **`1,908.81 ms` (`90.8%` of save)** and `O_DIRECT` 4T ceiling is **`340.1 MB/s`** (vs `1,625.4 MB/s` local `btrfs`). `durable=False` 3T page-cache bursts hit `5,932.5 MB/s` Colab / `3,660.2 MB/s` local.
5. **EXP-B5 (`receipts/receipt_exp_b5_multi_replica_multi_fs.json`):** 3 geometries × 2 filesystems (`N=1,2,4,8` + `fork()`). `N=8` warm hits `24.5–26.5 GB/s` (`btrfs`) and **`47.8–54.5 GB/s`** (`overlayfs`); post-`fork()` cliff worsens to **`8.91×–9.96×`** on 48-vCPU EPYC.
6. **EXP-B6 (`receipts/receipt_exp_b6_taint_three_paths.json`):** 3 host paths (`python_direct_memory_store`, `rust_mcp_proxy`, `node_wasm_mcp_mediator`). Confirmed live `Ed25519` V1 blank-check argument-swap replay on **3/3 host paths**; confirmed HEAD WASM does attach `_meta.cowrie` and block `run_shell` `<2048 B`.

### Decisions Updated in Rev 3 (`D11–D15`)
- **D11 (Flip Default First Touch → `A2-Split`):** `A2-Split` (`F4`) + Plane A/D provenance replaces `B2B` as default first touch (`5/5` unanimous win across 2 engines vs `B2B`'s `43/50 → 17/50` key-lookup regression). `B2B` is opt-in and gated behind `F5` (atlas `grep` + root-string centering fix + 5-model re-test).
- **D12 (Correct Write-Path Diagnosis):** Replace single-cause staging claim with two-filesystem evidence (`btrfs` staging-bound `1,857 ms` vs `overlayfs` `fsync`-bound `1,909 ms` / `340 MB/s` `O_DIRECT` ceiling); scope `durable=False` strictly to RAM-bounded hot caches.
- **D13 (Cement Opaque Core / Partner-Gated vLLM Plugin):** `Llama-3.1-8B-FP8` `LBNHC` fail-closed (`4/5` Blackwell models blocked) confirms vLLM layout churn affects even pure GQA; `layout_ver=4` stays strictly external & partner-gated.
- **D14 (Integrate Surviving AI Data-Layer Thesis — `reports/AI-DATA-LAYER-IDEAS.md`):** Bridge Cowrie's Plane A/D kernel into OpenTelemetry (`MCP params._meta.traceparent`), `W3C PROV-AGENT`, and `in-toto DSSE` via sub-document slice CIDs + `Ed25519` V2 argument-bound receipts; never compete with Parquet/Vortex/Lance/Iceberg v3 Variant, Safetensors/Sigstore, or NIXL/Mooncake.
- **D15 (Resource Hygiene Verified):** Colab G4 session `neon-exp` terminated cleanly (`colab --auth=adc sessions` verified empty) after downloading all receipts.
