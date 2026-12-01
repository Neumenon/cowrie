# Cowrie Reframe: Backend Software Updates, Big→Small State Sharing, 32K–250K Context & Split Profiles

**Author:** `NEON-ARCH` (Core Architecture & Experimental Designer) · **Date:** 2026-11-29  
**Baseline Receipts:** `DECISION-LOG.md`, `FIX-AND-DROP-2026-11-28.md`, `carbon/SYNTHESIS.md`, `receipt_exp04_*`, `receipt_exp_a1..a10_*`, `receipt_exp_b1..b6_*`, `receipt_live_eureka.json`.  
**Tagging Rule:** All historical numbers cite exact receipts; all unmeasured extrapolations are tagged `[MODELED]` or `[FORECAST]`.

---

## 0. Executive Reframe

Yesterday's `CARBON-1..4` kills were mathematically sound **under two hidden constraints**: (a) treating 2026 backends (`vLLM`, `llama.cpp`, `MCP`) as frozen black boxes that never adopt a software update, and (b) judging cloud KV economics at **4K context** (`1.009×` E2E, `EXP-04`) while forcing one unified product profile to carry both single-user NVMe and multi-tenant container `overlayfs`. Lifting those two constraints cleanly separates **software-update-fixable artifacts** (reopened!) from **true physical laws** (still dead!).

---

## 1. Lens 1 — Backend Software Update vs. Hard Physical Laws

If `vLLM`, `llama.cpp`, `Eureka`, or `MCP` ship a targeted software update speaking Cowrie natively (self-describing multi-group tensor manifest `VLLM_LAYOUT_VER=4`, zero-copy pinned-slab block export, explicit `durable` split + RAM/NVMe tiering, native `A2-Split` wire framing, and `F8`-fixed slice grep), yesterday's kills split cleanly into two buckets:

| Yesterday's Kill / Demotion | Frozen-Backend Failure (Receipt) | If Backends Ship Software Update | Verdict |
|---|---|---|---|
| **vLLM 4/5 Models Blocked** (`F11`) | `Llama-3.1-8B-FP8` (`LBNHC`), `Qwen3.6/3.8` (`MambaSpec`), `Inkling-2-Mini` fail closed at `layout_ver=3` (`EXP-B3`, `EXP-04-ROSTER`). | Engine emits a self-describing `KVLayoutManifest` (`groups[]`, shapes, dtypes, stride/block-map) inside the `CWSP` header (`layout_ver=4`); `cowrie-core` stays layout-opaque. | **REOPEN (Artifact of frozen vLLM)** |
| **Save Write-Path Wall** (`F1`/`F2`/`F3`) | `212 MB/s` Colab (`EXP-04`); `1,857 ms` staging on `btrfs` vs `1,909 ms` `fsync` on `overlayfs` (`EXP-B4`); `6–10×` post-`fork()` cliff (`EXP-B5`). | Engine exports directly from pre-faulted pinned slab (`8.4–13.2 GB/s`), routes ephemeral cache to `/dev/shm` or local NVMe (`durable=False` `3.66–5.93 GB/s`), and re-inits SHA-NI pool post-`fork()`. | **REOPEN (Artifact of staging + overlayfs fsync)** |
| **4K Cloud E2E Amdahl Trap** (`F10`) | `1.009×` E2E at `4.2K` Blackwell (`EXP-04`); `63.3 GiB` HBM holds `~287` 4K prefixes free (`CARBON-3`). | At **32K–250K**, prefill dominates decode (`1.56×–29.5×` E2E `[MODELED]`) and HBM holds only **`4–8`** 128K–250K prefixes! | **REOPEN at ≥32K (Artifact of 4K test)** |
| **B2B Key-Lookup Break & `A2` Inversion** (`D3`/`F8`/`F9`) | `B2B` `86%→34%` (`EXP-B1`, `lens.rs` bugs); unsplit `A2` `0.0–0.6%` volatile hit (`EXP-B2`). | Native `A2-Split` (`98.2–100%` syn, `85–99%` vol, `EXP-B2`) + MCP native `cowrie_get(grep+pointer)` (`F8`). | **REOPEN `A2-Split` (Default) / Gate `B2B` on `F8`** |
| **Cloud Multi-Tenant POSIX `mmap` & `overlayfs` Disk Wall** (`D1`) | `340.1 MB/s` Colab `overlayfs` `O_DIRECT` ceiling (`EXP-B4`); single-UID `geteuid()`, no RDMA/NIXL transport (`CARBON-1`). | Software update on single host cannot break `340 MB/s` container `overlayfs` flash physics; multi-node cloud needs `NIXL`/`LMCache` transport (Cowrie as 4 KB manifest/CID sidecar). | **KEEP DEAD for shared `overlayfs`; REOPEN on dedicated NVMe / RAM-tier** |
| **Cellular/WAN & Cross-Engine Raw KV** (`D2`) | `32K` `Qwen3.5-9B Q4_0` = `355 MB` (`28.4 s` 5G / `142 s` 4G = `17×` slower than text, `EXP-A9`); cross-engine `ERR_RUNTIME_MISMATCH=31` (`EXP-A7`). | **Hard physics & weight-space law:** Shannon bandwidth & incompatible weight matrices cannot be patched away by a software update. Cross-device/engine must use `COWR` Capsules (S3) or compact latents (S2). | **KEEP DEAD (True physical law)** |
| **Standalone Wire-Taint Firewall & `5:1` Cached B2B Tax** (`D5`/`D3`) | Sticky taint lockouts & attention side-channels (`NF7`); `B2B` `+115%` cost vs `100%`-cached inline (`EXP-B1`). | Software update closes host seams (`F4`/`F5` `Ed25519` V2), but wire proxies cannot inspect neural attention or override `5:1` API pricing on already-cached prompts. | **KEEP DEAD as standalone firewall / cached-API proxy** |

---

## 2. Lens 2 — Big-Model-Chewed Internal State → Small Worker Adapter (S1 vs S2 vs S3)

Can a Big model ("chewer") ingest 32K–250K context **once**, pack internal/distilled state into Cowrie, and hand it to `N` Small worker models? We evaluate **three concrete mechanisms** testable in the next 2 hours on Blackwell 96 GB + RTX 3090 24 GB:

| Dimension | **S1: Direct KV→KV Projection** | **S2: Compressed Latent / Soft-Prompt Bottleneck** | **S3: Big-Chewed Cowrie State Capsule (`COWR` + Slice CIDs)** |
|---|---|---|---|
| **Mechanism** | Same-family Big→Small (`Qwen2.5-14B` → `1.5B/3B`). Train ridge/low-rank linear or MLP maps `W_l: KV_big → KV_small` per aligned layer; store projected KV in `CWSP` tensor frame. | Big chews 32K–250K → extracts `M=64..512` pooled/summary hidden states into Cowrie tensor frame → MLP projector maps to Small `inputs_embeds` (skipping raw text prefill). | Big chews 32K–250K once into canonical `A2-Split` `COWR` fact/entity/plan graph (`4–32 KB`) + verified raw slice CIDs/offsets (`F8` grep/pointer fallback) → Small workers (any family!). |
| **Backend Update Needed** | **Medium:** KV-tensor inject API + RoPE/layer-map metadata in `vLLM`/`PyTorch`. | **Small:** `inputs_embeds` prefix injection (native in PyTorch/HF; tiny `vLLM`/`llama.cpp` patch). | **Zero today / Small for native:** Works on unmodified `llama.cpp`/`vLLM`/`Eureka` today; native `A2-Split` + `F8` slice tool makes it even faster. |
| **Payload @ 32K / 128K / 250K `[MODELED]`** | Matches Small KV (`Qwen2.5-3B` BF16 `36L×2×2×128×2B = 36.9 KB/tok`): **`1.21 GB` / `4.83 GB` / `9.22 GB`** (huge; local/LAN only). | Fixed `M=256` virtual tokens × `d_small` (`1536–2048`) × `2 B`: **`0.79–1.05 MB`** (constant across 32K–250K! `1,000×–10,000×` smaller than S1). | Capsule `8–32 KB` (`COWR` canonical) + on-demand `2–4 KB` verified raw CID slices: **`<50 KB`** (works even over 4G/WAN `<20 ms`!). |
| **Model Compatibility** | **Same tokenizer + RoPE base + paired training** (`14B→1.5B/3B`). Fails across families. | **Per-pair calibrated projector** (same or cross-family if trained, e.g., `14B→1.5B/3B`); fragile out-of-distribution. | **100% architecture- & engine-agnostic** (`Qwen3.6-27B`/`GLM-4.7` → `Qwen2.5-1.5B/3B`, `LFM2.5-2.6B`, `Llama-3.2-1B`, `Kev-4B`). |
| **Fidelity Risk (32K–250K)** | **High on verbatim needles:** Linear/MLP KV projection smears sharp positional attention (RoPE phase + non-orthogonal head subspaces), hurting exact IDs/numbers while keeping smooth perplexity. | **Severe on verbatim needles:** `M=256` soft tokens compress `250K` tokens by `~1,000×` — good for gist/routing/synthesis, poor on arbitrary exact keys unless paired with **S3** CID fallback. | **Omission/hallucination risk in chewer** — mitigated cleanly by anchoring every capsule claim to raw `COWR` slice CIDs so Small workers can verify verbatim text on demand. |
| **1→N Fan-Out Break-Even `[MODELED]`** | `N* = (T_big_prefill + T_proj) / (T_small_prefill - T_load)`. Because Big prefill is `~4–8×` slower than Small, **never beats Small direct at `N=1`**, needs `N ≥ 6–12` AND only wins if Small accuracy approaches Big. | `N* = T_big_prefill / (T_small_prefill - T_soft_prefill)`. Tiny load (`<1 ms`), so breaks even at **`N ≥ 4–8`** on latency, OR **`N = 1` on quality** if Small+S2 solves tasks Small-direct fails! | `N* = (T_big_prefill + T_big_capsule_dec) / (T_small_raw - T_small_cap)`. At 64K–250K, Small workers read `1–4K` capsule instead of `64K–250K` (often **impossible** in Small 24 GB VRAM or degraded by lost-in-the-middle!), winning on accuracy at **`N=1`** and total latency at **`N ≥ 3–6`**. |

**Architectural Prediction (`[FORECAST]`):** **S3 (`COWR` Capsule + Slice CIDs)** is the immediate cross-family winner (especially where 32K–250K exceeds Small worker effective accuracy/VRAM); **S2** wins as a compact semantic accelerator for fixed Big→Small pairs (and pairs powerfully as **S2+S3**: soft-prompt gist + verbatim CID escape hatch); **S1** will fail verbatim needle accuracy at 32K+ despite low perplexity — we will falsify all three live in Part 4!

---

## 3. Lens 3 — 32K–250K Baseline Context: Escaping the 4K Amdahl Trap

Anchoring strictly on measured receipts — **Blackwell `GLM-4.7-Flash-AWQ`** (`EXP-04` @ `4,217` tok: `162.9 ms` TTFT, `2,526.9 ms` E2E; `EXP-B3` @ `19,732` tok: `1,127.6 ms` TTFT, `3,443.7 ms` E2E, `6.49 GB/s` cold / `8.67 GB/s` warm load, `54,144 B/tok`, `2,316 ms` 64-tok decode) and **RTX 3090 `Qwen3.5-9B` Hybrid** (`EXP-B3` @ `5.3K/16K`: `52.7 MB` fixed SSM + `32.8 KB/tok` KV, `3.22 GB/s` cold load, `700 ms` 64-tok decode) — we compute the `[MODELED]` 32K–250K curve (showing **both** conservative linear prefill and 2-point quadratic attention fit `c0 + aN + bN²` for Blackwell):

| Context `N` | Blackwell `GLM-4.7` State (`54.1 KB/tok`) | Blackwell Prefill (Lin / Quad) `[MODELED]` | Blackwell E2E 64-tok Speedup (Lin / Quad) `[MODELED]` | Free HBM Slots (`63.3 GiB`) | Blackwell `R*` (RAM `4.1 GB/s` / NVMe `1.63` / Ov `0.34`) | RTX 3090 `Qwen3.5-9B` State / E2E Speedup / `R*` (`btrfs 1T`) `[MODELED]` |
|---|---|---|---|---|---|---|
| **4K** *(meas.)* | `0.22 GB` | `163 ms` *(EXP-04)* | **`1.009×`** *(EXP-04)* | `~287` | `0.96 / 2.41 / 17.57*` | `0.23 GB` (5.3K) / **`2.93×`** *(EXP-B3)* / `0.36` |
| **19.7K** *(meas.)* | `1.07 GB` | `1,128 ms` *(EXP-B3)* | **`1.343×–1.357×`** *(EXP-B3)* | `~59` | `0.29 / 0.73 / 3.51` | `0.58 GB` (16K) / **`6.11×`** *(EXP-B3)* / `0.31` |
| **32K** | `1.77 GB` | `1.83 s / 2.69 s` | **`1.56× / 1.88×`** | `~35` | `0.18 / 0.47 / 2.22` | `1.13 GB` / **`8.50×`** / **`0.17`** |
| **64K** | `3.55 GB` | `3.59 s / 9.63 s` | **`2.01× / 4.08×`** | `~17` | `0.10 / 0.24 / 1.16` | `2.20 GB` / **`12.39×`** / **`0.17`** |
| **128K** | `7.10 GB` | `7.10 s / 36.50 s` | **`2.71× / 11.16×`** | **`~8`** | **`0.05 / 0.12 / 0.59`** | `4.35 GB` / **`16.37×`** / **`0.16`** |
| **250K** † | `13.54 GB` | `13.49 s / 129.5 s` | **`3.54× / 29.48×`** | **`~4`** | **`0.03 / 0.07 / 0.31`** | `8.25 GB` / **`19.44×`** / **`0.16`** |

*\*`17.57` measured at `212 MB/s` (`EXP-A10`). †250K requires a ≥256K-native model (e.g., `Qwen3.5/3.6` or YaRN); `GLM-4.7` max_pos caps earlier — modeled here strictly at `GLM-4.7` bytes/tok for apples-to-apples physics.*

**Three Regime-Shift Hypotheses to Test Live:**
- **H1 (Amdahl Escape):** At `32K–128K` on Blackwell, prefill exceeds `2.3 s` 64-tok decode, pushing live E2E speedup from `1.009×` (4K) to **`≥1.6×` (32K), `≥2.2×` (64K), and `≥3.5×` (128K)** even on fast MoE/MLA.
- **H2 (HBM Eviction Cliff):** At `64K–128K`, `63.3 GiB` HBM holds only `8–17` contexts; cycling `12` distinct `64K–128K` sessions forces native vLLM prefix eviction (`0%` HBM hit) while RAM-tier/NVMe `CWSP` keeps `≥98%` hit.
- **H3 (First-Reuse Profitability `R* < 1`):** Once software updates deliver `≥1.6 GB/s` (local NVMe) or `≥4.0 GB/s` (`/dev/shm` RAM-tier + pinned slab), saving a `≥32K` StatePage pays back on **reuse #1 (`R* < 0.5`)** — killing the `R=18` 4K penalty!
- **H4 (Hybrid SSM Edge Advantage):** On RTX 3090 24 GB, hybrid `Qwen3.5-9B` / `LFM2.5-8B-A1B` scales cleanly to `64K–128K` (`2.2–4.4 GB` state) while dense F16 GQA (`Qwen2.5-7B`: `57.4 KB/tok` → `7.5 GB` @ 128K) hits VRAM pressure earlier.

---

## 4. Lens 4 — Split Profile Architecture (Edge/Local vs. Cloud + Shared Core)

Never kill a local winner for a cloud `overlayfs` limit, nor break multi-tenant cloud with local single-user assumptions. Split Cowrie into **one formally verified Shared Core** plus **two strict deployment profiles**:

```
┌─────────────────────────────────────────────────────────────────────────┐
│ SHARED CORE (crates/cowrie-core · 77 Bend+Lean laws · 102.2 KiB WASM)   │
│ COWR canonical + 34B CID · A2-Split (F9) · CWRF/Merkle · Ed25519 V2(F4) │
│ .cwwal audit · S3 State Capsule schema · OTel traceparent / DSSE bridge │
└──────────────────┬──────────────────────────────────┬───────────────────┘
                   │                                  │
┌──────────────────▼──────────────────┐ ┌─────────────▼───────────────────┐
│ PROFILE E — EDGE / LOCAL WORKSTATION│ │ PROFILE C — CLOUD SERVING       │
│ RTX 3090/Mac · llama.cpp · Eureka   │ │ Blackwell/H100 · vLLM · Ded.NVMe│
│ · StatePage CWSP: ON >=4K, durable= │ │ · StatePage CWSP: OFF <32K!     │
│   True (btrfs/APFS), pinned slab F2 │ │   ON >=32K (or >=16K static) on │
│   <=512 MiB, local hybrid SSM+KV    │ │   dedicated NVMe or /dev/shm    │
│ · B2B (post-F8): ON >=16KB fresh    │ │   (durable=False <=25% RAM cap) │
│ · S3 Capsule: Big local (27B/9B) -> │ │   or 4KB manifest atop NIXL/LM  │
│   Small workers (0.8B-3B)           │ │ · Multi-tenant overlayfs KV:    │
│ · Security: Local shell/file V2 cap │ │   HARD-DISABLED (D1)            │
│   tokens + .env/.ssh ACL (F4/F5)    │ │ · B2B: OFF for cached API & MoE │
│                                     │ │   wall; ON only fresh API $ opt │
│                                     │ │ · Security: Sandbox/microVM +   │
│                                     │ │   V2 tokens + OTel/DSSE audit   │
└─────────────────────────────────────┘ └─────────────────────────────────┘
```

---

## 5. Concrete 2-Hour Test Plan & Pass/Fail Gates (Parts 2, 3, 4)

### Part 2 — Profile E (Edge/Local RTX 3090: `llama.cpp` + `Eureka`)
- **T2.1 Long-Context StatePage Scaling (`32K, 64K, 128K`):** Measure cold prefill, save (`btrfs` `durable=True` vs `durable=False`), cold/warm restore, 64-tok E2E, and greedy parity on `Qwen3.5-9B-Q4_K_M` (32K/64K/128K), `LFM2.5-8B-A1B-Q4_K_M` (32K/64K), and `Qwen2.5-7B-Q4_K_M` (32K/64K).  
  **Gate:** PASS if `64/64` greedy parity (`KL=0`), `≥5×` cold E2E at `32K` (`≥10×` at `64K–128K`), and `R* ≤ 0.5` on `btrfs`. KILL dense GQA >64K on 24 GB if VRAM OOMs.
- **T2.2 `Eureka` Multi-Turn Agent Loop + Restart (`32K–64K`):** Run `/home/omen/.local/bin/eureka` across a 6-turn tool-calling agent session with a mid-session process restart + volatile `request_ts` fields, comparing Baseline vs Profile E (`A2-Split` + `CWSP` + `F8`-fixed slice fetch).  
  **Gate:** PASS if restart recovery E2E `≥4×`, volatile prefix hit `≥85%`, task accuracy `≥` baseline, `0` security regressions.
- **T2.3 Edge S3 Capsule (`Qwen3.6-27B` / `Qwen3.5-9B` → Small Workers `Qwen2.5-1.5B/3B`, `LFM2.5-2.6B`, `Llama-3.2-1B`):** Chew 32K–64K multi-doc corpus once into `COWR` Capsule + slice CIDs; run `N=1, 4, 12` worker queries (50% verbatim needle, 50% multi-hop synthesis) vs Direct Small (raw 32K–64K) vs Direct Big.  
  **Gate:** PASS if Small+S3 improves accuracy by `≥+15 pp` over Direct Small AND beats Direct Big total wall time at `N ≤ 6`.

### Part 3 — Profile C (Cloud Blackwell 96 GB: `vLLM 0.34.0` + Software-Update Prototypes)
- **T3.1 Long-Context E2E + HBM Eviction (`32K, 64K, 128K` + `250K` if 256K model fits):** Run paired A/B (`GLM-4.7-AWQ` at 32K/64K/128K; plus prototype self-describing `layout_ver=4` manifest on `Llama-3.1-8B-FP8` or `Qwen3.5/3.6` to 128K–250K) across restart AND under an HBM eviction ring (`10–16` distinct contexts exceeding `63.3 GiB`).  
  **Gate:** PASS if live E2E speedup hits `≥1.5×` @ 32K, `≥2.2×` @ 64K, `≥3.5×` @ 128K (`64/64` parity) AND eviction ring restores `≥95%` hit vs `0%` native HBM. KILL cloud `CWSP` if 64K E2E `<1.5×`.
- **T3.2 Software-Update Write Path (`32K–128K`):** Benchmark prototype pinned-slab + `/dev/shm` RAM-tier (`durable=False`, capped `≤25%` RAM) vs `overlayfs` `O_DIRECT` (`340 MB/s`) on live `1.8–7.1 GB` shards.  
  **Gate:** PASS if `/dev/shm`+slab sustains `≥3.5 GB/s`, cold-store foreground TTFT tax `≤25 ms`, `R* < 0.5` at 32K+, and `0` OOM/corrupt shards on `kill -9`.
- **T3.3 Profile C `A2-Split` + `F8`-Fixed `B2B` Gate (`32K–128K`):** Verify `A2-Split` holds `≥98%` syntactic & `≥90%` volatile hit at 32K–128K, and test `F8`-fixed `B2B` key-lookup accuracy (`≥85%` gate) + wall latency on Blackwell MoE (confirming whether Profile C must keep B2B OFF for latency).

### Part 4 — Big→Small Neural vs. Capsule Showdown (Blackwell PyTorch, 32K–128K)
- **T4.1 Head-to-Head S1 vs S2 vs S3 (`Qwen2.5-14B-Instruct` → `Qwen2.5-1.5B` & `3B`, plus S3 cross-family → `Llama-3.2-1B`):** Build a clean 20-task 32K–128K suite (10 exact verbatim needles/IDs + 10 synthesis/reasoning tasks), calibrate S1 (layer-wise ridge KV projector) and S2 (`M=128/256` hidden-state MLP soft-prompt projector) on held-out docs, and run S3 (`COWR` Capsule + slice CIDs) + Hybrid **S2+S3**. Measure: (a) needle accuracy, (b) synthesis accuracy, (c) wire bytes, (d) chewer time + worker time, and (e) empirical `N*` break-even vs Big-native-prefix-cache and Small-direct.
- **Rigor Gates:**
  - **S1 PASS:** Verbatim needle accuracy `≥70%` at 32K AND faster than Small-direct prefill. **KILL S1** if needle accuracy `<50%` or payload/load exceeds Small prefill.
  - **S2 PASS:** Wire size `≤2 MB`, synthesis accuracy `≥+15 pp` over Small-direct at 32K–128K, `N* ≤ 8`. (Expected failure on verbatim needles → test **S2+S3** hybrid rescue!)
  - **S3 PASS:** Verbatim needle `≥85%` AND synthesis `≥80%` across **both** same-family (`Qwen2.5-1.5B/3B`) and cross-family (`Llama-3.2-1B`), wire `≤64 KB`, beating Big-direct latency at `N ≤ 6` and Small-direct accuracy at `N = 1`.
