# CLOUD-LANE-01 (`EXP-04`): Live `vLLM 0.15+` + `CowrieKVConnectorV1` Colab Runbook (Historical v1.2)

> **Historical v1.2 Runbook (2026-11-28) — superseded by `v1.3.1`:** This archival runbook records the pre-reframe `EXP-04` Colab probe (`VLLM_LAYOUT_VER=3`, `4K` context, `212 MB/s` legacy save path). In shipping `v1.3.1`, cloud KV StatePages (`Profile C`) are **hard-gated OFF below `32K` tokens (`64K` dense 8B) and OFF on `overlayfs`**, hybrid `MambaSpec` models scored `0/64` parity on V4 and remain **fail-closed**, and the pinned-slab V4 fast write path replaced the `212 MB/s` path. See [`docs/PROFILES.md`](../PROFILES.md), [`RETRACTION.md`](../../RETRACTION.md), and [`receipts/RUN-INDEX.md`](../../receipts/RUN-INDEX.md) for current `v1.3.1` contracts.

**Notebook:** [`notebooks/EXP-04-cowrie-kv-connector.ipynb`](../../notebooks/EXP-04-cowrie-kv-connector.ipynb)  
**Adapter:** [`adapters/vllm/cowrie_kv_connector.py`](../../adapters/vllm/cowrie_kv_connector.py)  
**Audit gap addressed:** [`reports/cowrie-latest-claims-audit-2026-11-28.md`](../../reports/cowrie-latest-claims-audit-2026-11-28.md) §4 (vLLM 0.15+ `vllm.general_plugins` auto-discovery, live `SupportsHMA` runtime verification, and cross-restart KV restore on datacenter HBM3 / Blackwell silicon).

---

## 1. Compute Environment & Run Guardrails

| Item | Specification |
|---|---|
| **Compute environment** | Single-GPU Google Colab Pro/Ultra runtime (H100 80GB or RTX PRO 6000 Blackwell 96GB). |
| **External credentials required** | **None** — all four runnable Colab profiles are ungated on Hugging Face, and `COWRIE_HMAC_KEY` is generated ephemerally per run. |
| **No-BF16 Colab rule** | **Zero runnable Colab profiles use BF16 weights** (enforced in code by `compute_memory_footprint`). |
| **Idle-CU stop rule** | Call `google.colab.runtime.unassign()` (or **Runtime → Disconnect and delete runtime**) immediately after downloading `/tmp/cowrie_exp04_receipt.json`. |

---

## 2. Final Model Roster & Honest VRAM Footprints

### A. Single-GPU Colab Ultra Profiles (Active in Notebook — All Quantized, Identical Benchmark)

Every profile runs the **exact same benchmark configuration** (`max_model_len=8192`, `gpu_memory_utilization=0.90`, `PROMPT_ROWS=120`, `DECODE_MAX_TOKENS=64`, identical 3-corpus Store→Teardown→Restore protocol) so TTFT, tokens/s, KV hit rate, and connector counters are directly comparable across models. Cell 1 prints every profile's parameter count and computed weight footprint; Cell 4 (`exp04-gpu-preflight`) queries `nvidia-smi` total/free VRAM + compute capability and **rejects any profile that cannot fit before downloading or loading weights**.

| # | Profile Key | Hugging Face Repo ID | Provenance | Exact / Total Params (Active) | Checkpoint Precision | Computed Raw Weight Footprint | Est. Loaded (Weights + Overhead) | Min Required VRAM (incl. `8 GiB` Min KV) | Projected KV Headroom (H100 `79.6 GiB` / Blackwell `96 GiB`) |
|---:|---|---|---|---|---|---|
| 1 | **`qwen3.8-27b-fp8`** *(DEFAULT)* | `Qwen/Qwen3.8-27B-FP8` | Official FP8 | `27,781,427,952` (`27.78B`) | `F8_E4M3` (`1.0 B/param`) | **`25.87 GiB`** (`27.78 GB`) | `30.87 GiB` (`+5.0 GiB`) | **`38.87 GiB`** | `40.77 GiB` / `55.53 GiB` |
| 2 | **`qwen3.6-27b-fp8`** | `Qwen/Qwen3.6-27B-FP8` | Official FP8 | `27,800,000,000` (`27.80B`) | `F8_E4M3` (`1.0 B/param`) | **`25.89 GiB`** (`27.80 GB`) | `30.89 GiB` (`+5.0 GiB`) | **`38.89 GiB`** | `40.75 GiB` / `55.51 GiB` |
| 3 | **`inkling-2-mini`** | `thinkingmachines/Inkling-2-Mini` | Official pre-quantized *(do not convert)* | `26,388,646,440` (`~3B` active, looped MoE) | Mixed `U8`/`F8_E4M3` (`24.49B`) + `1.9B` `BF16` | **`26.35 GiB`** (`28.29 GB` conservative upper bound) | `30.35 GiB` (`+4.0 GiB`) | **`38.35 GiB`** | `41.29 GiB` / `56.05 GiB` |
| 4 | **`glm-4.7-flash-awq`** | `cyankiwi/GLM-4.7-Flash-AWQ-4bit` | **Community 4-bit AWQ** *(NOT official)* | `31,000,000,000` (`~3B` active, MoE + MLA) | `AWQ_INT4` (`~29B` 4-bit + `~2B` FP16 embed/head; vLLM AWQ path) | **`17.23 GiB`** (`18.50 GB`; `14.44 GiB` pure 4-bit floor) | `22.73 GiB` (`+5.5 GiB` scales + runtime) | **`30.73 GiB`** | `48.91 GiB` / `63.67 GiB` |

> **Important Provenance & Compatibility Notes:**
> - **GLM-4.7-Flash provenance:** `cyankiwi/GLM-4.7-Flash-AWQ-4bit` is a **community 4-bit AWQ quantization**, not an official Z.ai (`zai-org`) build. The official `zai-org/GLM-4.7-Flash` checkpoint is **BF16-only (`~62 GB` / `~57.7 GiB`)** and is therefore excluded from runnable Colab profiles.
> - **Inkling-2-Mini quantization:** `thinkingmachines/Inkling-2-Mini` ships already quantized (mixed `U8`/`F8_E4M3` with only `1.9B` params in `BF16`). Load it natively with `dtype="auto"` and `quantization=None` — **do not re-quantize or convert**.
> - **Hardware FP8 gate (`sm_89+`):** Profiles 1–3 (`qwen3.8-27b-fp8`, `qwen3.6-27b-fp8`, `inkling-2-mini`) require native FP8 hardware (`sm_89+`: Hopper H100 `sm_90` or Blackwell RTX PRO 6000 `sm_120`); Cell 4 rejects older GPUs (`T4 sm_75`, `A100 sm_80`) before download.
> - **Hybrid / MLA KV cache gate (live-verified on RTX PRO 6000 Blackwell):** `GLM-4.7-Flash-AWQ` uses single-group Multi-head Latent Attention (MLA) and is **live-verified paired A/B PASS** (`vLLM 0.34.0`, `1.607×` post-restart TTFT vs native, `64/64` greedy parity). By contrast, all three hybrid models hit `CowrieKVConnectorV1`'s **intentional `VLLM_LAYOUT_VER=3` fail-closed gate** (not Cowrie defects — see §5.1): `Qwen/Qwen3.6-27B-FP8` & `Qwen/Qwen3.8-27B-FP8` (`Qwen3_5ForConditionalGeneration`, `4` groups / `64` tensors: `48` `MambaSpec` `(1017, 1, 1, 3207168)` `uint8` + `16` `FullAttentionSpec` `(1017, 4, 832, 512)` `bf16`), and `thinkingmachines/Inkling-2-Mini` (`Inkling2LoopForConditionalGeneration`, requires `vLLM >= 0.35.0`/nightly, `12` groups / `96` tensors: `48` `conv_state` `(31232, 8, 16, 1024)` `bf16` + `48` SWA/Full `attn` `(31232, 8, 64, 256)` `bf16`).

### B. Excluded Multi-GPU Targets (**NOT** Single-GPU Colab Profiles)

These models are **never** included in `notebooks/EXP-04-cowrie-kv-connector.ipynb`:

| Hugging Face Repo ID | Exact / Total Params | Why Excluded from Colab | Target Environment |
|---|---:|---|---|
| **`zai-org/GLM-4.7-Flash`** | `~31,000,000,000` | Official checkpoint is **BF16-only (`~62 GB`)**; no official quantized build exists yet (Colab lane uses community `cyankiwi/GLM-4.7-Flash-AWQ-4bit` instead). | Excluded from Colab (BF16-only) |
| **`zai-org/GLM-5.3-Flash`** | `321,323,031,390` | **`299.26 GiB`** raw FP8 (`3.74×` single H100 80GB) / **`598.51 GiB`** raw BF16. | **`8× H100 80GB` multi-GPU cluster target only** |
| **`deepseek-ai/DeepSeek-V4.1-Flash-1017`** | `763,205,315,794` | **`710.79 GiB`** raw FP8 (`8.88×` single H100 80GB; exceeds even `8× H100 80GB` `640 GiB`) / **`1,421.58 GiB`** raw BF16. | **`8× H200 141GB` / multi-node H100 cluster target only** |

---

## 3. Colab Hardware Profiles, Expected Runtime & Cost in Compute Units

H100 wall times and fresh-VM runtime totals remain **pre-execution estimates** (H100 is **not measured**). On a warm RTX PRO 6000 Blackwell VM (`exp04-ab`, weights cached), the complete 4-subprocess **paired A/B** `glm-4.7-flash-awq` run (`SupportsHMA` proof + ARM A Store/Restore + ARM B Store/Restore + parity gates + unified receipt) completed in **`~2.5 min`**.

| Colab Profile | GPU / Arch / VRAM | Active Colab Models | Est. Wall Time (Fresh VM, 1 Profile) |
|---|---|---|---|
| **Primary** | NVIDIA **H100 80GB** HBM3 (`sm_90`) | All 4 quantized profiles (`qwen3.8-27b-fp8` default) — **not measured** | `8 – 15 min` |
| **Blackwell Variant** | NVIDIA **RTX PRO 6000 Blackwell 96GB** (`sm_120`, G4) | `glm-4.7-flash-awq` **VERIFIED PAIRED A/B PASS**; `qwen3.8-27b-fp8`, `qwen3.6-27b-fp8`, `inkling-2-mini` **PROBED — FAIL-CLOSED (`layout_ver=3` gate)** | `8 – 15 min` fresh (`~2.5 min` warm A/B) |

### Estimated Phase Breakdown (Fresh Colab VM, 1 Profile)
1. `pip install -U vllm>=0.15.0` + minimal `rustup` + `cowrie-ai` Rust release build: **~3–6 min** (`0–1 min` on subsequent profiles in the same VM).
2. Hugging Face weight download (`~18.5 – 28.3 GB` across the 4 quantized profiles): **~1–6 min** (`0 min` once cached).
3. `SupportsHMA` factory verification + ARM A (`without` Cowrie: Store + teardown + Restore) + ARM B (`with` Cowrie: Store + teardown + Restore): **~2.5–4 min** (`~140 s` measured on warm Blackwell `exp04-ab`).

---

## 4. Exact Run Steps

### Prerequisites
- Clone `https://github.com/Neumenon/cowrie` (`main`) or upload the checkout to `/content/cowrie` in Colab (Cell 5 auto-detects `/content/cowrie`).

### Step-by-Step (Colab Web UI or Official Colab VS Code Extension)
1. Open [`notebooks/EXP-04-cowrie-kv-connector.ipynb`](../../notebooks/EXP-04-cowrie-kv-connector.ipynb) in Google Colab (single-GPU H100 or Blackwell runtime).
2. Select runtime: **Runtime → Change runtime type → H100** (or **RTX PRO 6000 Blackwell / G4**).
3. *(Optional profile switch — zero edits needed for default `qwen3.8-27b-fp8`):*
   - Set `MODEL_PROFILE` (or `EXP04_MODEL_PROFILE`) to one of: `"qwen3.8-27b-fp8"`, `"qwen3.6-27b-fp8"`, `"inkling-2-mini"`, `"glm-4.7-flash-awq"`.
   - Note: `glm-4.7-flash-awq` is the live-verified passing profile on vLLM `0.34.0` (`layout_ver=3` MLA); `qwen3.8-27b-fp8` hits the intentional fail-closed hybrid linear-attention gate (§5.1).
   - Set `EXP04_ENFORCE_EAGER=0` to benchmark with `torch.compile` / CUDA graphs.
   - Set `AUTO_UNASSIGN_COLAB_RUNTIME = True` (or `EXP04_AUTO_UNASSIGN=1`) for unattended runs.
4. Click **Runtime → Run all**. Cell 4 verifies hardware and VRAM fit before any weights download.
5. Verify Cell 11 prints `VERDICT: PASS` (paired A/B with greedy parity in both arms) and download `/tmp/cowrie_exp04_receipt.json` into `receipts/receipt_exp04_<gpu>_<profile>_<YYYY-MM-DD>.json`.
6. **Stop CU billing immediately:** run Cell 13 with `AUTO_UNASSIGN_COLAB_RUNTIME = True` or click **Runtime → Disconnect and delete runtime**.

---

## 5. Measurement Status — Paired A/B & Roster KV Probes (Live RTX PRO 6000 Blackwell + Local)

**Verified Paired A/B Receipt (`glm-4.7-flash-awq`, NVIDIA RTX PRO 6000 Blackwell `95.59 GiB`, `sm_120`, vLLM `0.34.0`, `max_model_len=8192`, `gpu_memory_utilization=0.90`, `seed=42`, `enforce_eager=True`):** [`receipts/receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json`](../../receipts/receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json).  
**Empirical Roster KV-Group & Tensor-Shape Probe Receipt (`qwen3.6-27b-fp8`, `inkling-2-mini`, `qwen3.8-27b-fp8`, `glm-4.7-flash-awq`):** [`receipts/receipt_exp04_roster_kv_probes_blackwell_2026-11-28.json`](../../receipts/receipt_exp04_roster_kv_probes_blackwell_2026-11-28.json).  
All **H100 80GB** metrics remain **`not measured`**; paired A/B latency metrics for `qwen3.8-27b-fp8`, `qwen3.6-27b-fp8`, and `inkling-2-mini` remain **`not measured`** because all three hit the intentional `VLLM_LAYOUT_VER=3` fail-closed gate (§5.1).

### Paired A/B Comparison: `cyankiwi/GLM-4.7-Flash-AWQ-4bit` (`Cowrie` vs `Native Prefix Cache`, Across OS Process Restart)

> **ARM A restart outcome:** ARM A (plain vLLM with native prefix caching ON and no Cowrie connector) cannot produce a warm KV hit across an OS process restart because vLLM's in-GPU prefix cache is wiped on process exit (`vllm_num_cached_tokens_total=0`, cold TTFT `164.60 ms`, post-restart TTFT `162.92 ms`, speedup `1.010×`).
>
> **Headline comparison (Cowrie vs native prefix cache):** Post-restart TTFT drops from **`162.92 ms` (ARM A native)** to **`101.36 ms` (ARM B Cowrie)** — **`1.607×` speedup (`-61.56 ms`)**, with **`99.10%` (`12,544 / 12,658` tokens)** cross-restart KV hit rate vs **`0.0%` (`0` tokens)** in ARM A. ARM B's own cold-store TTFT (`331.02 ms`, `+166.42 ms` vs ARM A's `164.60 ms`) reflects Cowrie's synchronous D2H copy + serialization tax on the first write; the internal cold-vs-warm ratio (`3.266×`) must not be conflated with the true Cowrie-vs-native post-restart speedup (`1.607×`). Both arms AND cross-arm outputs achieved **`64/64` exact greedy token parity**.

| Metric | ARM A (`without` Cowrie: plain vLLM + native prefix cache ON) | ARM B (`with` Cowrie: `CowrieKVConnectorV1` + native prefix cache ON) | Delta (`B - A`) | `B` vs `A` |
|---|---:|---:|---:|---:|
| `cold_ttft_ms` (`4,217` prompt tok) | `164.60 ms` | `331.02 ms` | `+166.42 ms` | `0.497×` *(write tax)* |
| **`warm_ttft_ms` (post-restart, `4,217` prompt tok)** | **`162.92 ms`** | **`101.36 ms`** | **`-61.56 ms`** | **`1.607×`** |
| `ttft_speedup_x` (within-arm cold/warm) | `1.010×` | `3.266×` | `+2.256×` | `3.234×` |
| `cold_decode_e2e_ms` (`64` out tok) | `2,546.15 ms` | `2,633.11 ms` | `+86.96 ms` | `0.967×` |
| `warm_decode_e2e_ms` (post-restart, `64` out tok) | `2,526.85 ms` | `2,505.02 ms` | `-21.83 ms` | `1.009×` |
| `cold_e2e_tokens_per_s` | `25.14 tok/s` | `24.31 tok/s` | `-0.83 tok/s` | `0.967×` |
| `warm_e2e_tokens_per_s` | `25.33 tok/s` | `25.55 tok/s` | `+0.22 tok/s` | `1.009×` |
| `warm_decode_only_tokens_per_s` | `26.65 tok/s` | `26.21 tok/s` | `-0.44 tok/s` | `0.983×` |
| `new_suffix_warm_e2e_ms` (`4,212` prompt / `64` out) | `2,497.01 ms` | `2,493.29 ms` | `-3.72 ms` | `1.001×` |
| `new_suffix_warm_e2e_tokens_per_s` | `25.63 tok/s` | `25.67 tok/s` | `+0.04 tok/s` | `1.002×` |
| `kv_cache_hit_rate_loaded_pct` | `0.00%` | **`99.10%`** | `+99.10%` | — |
| `kv_cache_hit_rate_scheduler_pct` | `0.00%` | **`99.10%`** | `+99.10%` | — |
| `kv_cache_request_hit_rate_pct` | `0.00%` (`0/3`) | **`100.00%`** (`3/3`) | `+100.00%` | — |
| `vllm_num_cached_tokens_total` | `0` (`0.00%`) | **`12,544`** (`99.10%`) | `+12,544` | — |
| `greedy_token_parity` (`store == restore == gpu_hit`) | **PASS (`64/64`)** | **PASS (`64/64`)** | Cross-arm: **PASS (`64/64`)** | — |
| `state_shards_count` / `state_shards_total_bytes` / `hmac_sha256_verified` | `0` / `0 B` / `false` | **`3`** / **`679,248,154 B`** / **`true`** | `+3` / `+647.8 MiB` | — |
| `SupportsHMA` & connector counters (Store / Restore) | `instance_count=0`, all counters `0` | `all_supports_hma=true`, `request_finished_all_groups_calls=5/4`; Store: `saves_completed=3`, `saved_tokens=12,544`, `saved_bytes=679,182,336`, `save_kv_layer_calls=141`, `save_ms_total=3,200.334 ms`, `saves_failed=0`; Restore: `scheduler_hits=3`, `start_load_kv_calls=3`, `loads_completed=3`, `loaded_tokens=12,544`, `loaded_bytes=679,182,336`, `load_ms_total=98.172 ms`, `loads_failed=0` | — | — |

### Roster Status Matrix (All 4 Models Probed on RTX PRO 6000 Blackwell; H100 `not measured`)

| Metric | Local Workstation | `qwen3.8-27b-fp8` (Blackwell) | `qwen3.6-27b-fp8` (Blackwell) | `inkling-2-mini` (Blackwell) | `glm-4.7-flash-awq` (Blackwell paired A/B) |
|---|---|---|---|---|---|
| `vLLM` version & model load | not measured | `vLLM 0.34.0` loaded | `vLLM 0.34.0` loaded (`28.42 GiB`) | `vLLM 0.34.0` unsupported (`inkling2_loop`); **`vLLM 0.34.1rc1.dev331` nightly** loaded (`18.24 GiB`, `language_model_only=True`) | **PASS** (`vLLM 0.34.0`, `17.23 GiB` computed) |
| `SupportsHMA` runtime (`issubclass` + live) | mock unit test (`6/6`) | verified (`True`) | verified (`True`) | verified (`True`) | **PASS** (`native=True`, `issubclass=True`, `all_supports_hma=True`) |
| KV cache groups & registered tensors | unit-tested (`GQA`, `MLA`, hybrid fail-closed) | `4` groups / `64` tensors (same `Qwen3_5` arch) | **`4` groups / `64` tensors** (`48` `MambaSpec` `(1017, 1, 1, 3207168)` `uint8` + `16` `FullAttentionSpec` `(1017, 4, 832, 512)` `bf16`) | **`12` groups / `96` tensors** (`48` `conv_state` `(31232, 8, 16, 1024)` `bf16` + `48` SWA/Full `attn` `(31232, 8, 64, 256)` `bf16`) | **`1` group / `47` tensors** (`mla`, `(19541, 1, 64, 576)` `bf16`, `block_size=64`) |
| `VLLM_LAYOUT_VER=3` connector verdict | unit-tested | **FAIL-CLOSED (`layout_ver=3` gate)** | **FAIL-CLOSED (`layout_ver=3` gate)** | **FAIL-CLOSED (`layout_ver=3` gate)** | **PASS** |
| Paired A/B post-restart TTFT (`ARM A` → `ARM B`) | not measured | not measured *(v3 gate)* | not measured *(v3 gate)* | not measured *(v3 gate)* | **`162.92 ms` → `101.36 ms` (`1.607×`)** |
| Paired A/B greedy token parity | unit-tested bit-exact | not measured *(v3 gate)* | not measured *(v3 gate)* | not measured *(v3 gate)* | **PASS (`64/64` in ARM A, ARM B, and cross-arm)** |

### 5.1 Empirical KV-Cache Group Enumeration & `VLLM_LAYOUT_VER=3` Fail-Closed Gates (Not Cowrie Defects)

Every hybrid model in the roster was brought up on live RTX PRO 6000 Blackwell (`sm_120`) silicon until vLLM allocated its real GPU KV cache tensors and passed them into `register_kv_caches` (verbatim dumps in [`receipts/receipt_exp04_roster_kv_probes_blackwell_2026-11-28.json`](../../receipts/receipt_exp04_roster_kv_probes_blackwell_2026-11-28.json)):

#### A. `Qwen/Qwen3.6-27B-FP8` (and `Qwen/Qwen3.8-27B-FP8`) — `Qwen3_5ForConditionalGeneration` (`vLLM 0.34.0`)
- **Weights loaded:** `28.42 GiB` (`FP8`), `num_blocks = 1,017`, `block_size = 832`, `mamba_cache_mode = "align"`, `page_size_bytes = 3,407,872 B` (`3.25 MiB` per block per layer), `64` tensors across **`4` KV cache groups**:

| Group(s) | Layers | vLLM Spec Class | Exact GPU Tensor Shape | Dtype | Stride | Active / Page Bytes per Block | `layout_ver=3` Result |
|---|---:|---|---|---|---|---:|---|
| Groups `0, 1, 2` | `48` (`layers.{0,1,2,4,5,6,...}.linear_attn`) | `MambaSpec` (`GDN_ATTN`, `mamba_cache_mode="align"`, sub-shapes `[[3, 10240], [48, 128, 128]]`, sub-dtypes `[bf16, fp32]`) | **`(1017, 1, 1, 3207168)`** | `torch.uint8` | `(3407872, 3207168, 3207168, 1)` | `3,207,168 B` active (`+6.26%` pad → `3,407,872 B`) | **FAIL-CLOSED (`ValueError`, layout-v3 gate)** |
| Group `3` | `16` (`layers.{3,7,11,...,63}.self_attn.attn`) | `FullAttentionSpec` (`block_size=832`, `num_kv_heads=4`, `head_size=256`, `dcp_sharded=True`) | **`(1017, 4, 832, 512)`** | `torch.bfloat16` | `(1703936, 512, 2048, 1)` | `3,407,872 B` (`4 × 832 × 512 × 2 B`) | **FAIL-CLOSED (`ValueError`, layout-v3 gate)** |

- **Why `VLLM_LAYOUT_VER=3` cannot page it:** (1) `4` heterogeneous groups (`3 × MambaSpec` + `1 × FullAttentionSpec`) require per-group `block_ids[g]` tracking; (2) `MambaSpec` packs mixed BF16 conv `[3, 10240]` (`61,440 B`) + FP32 SSM `[48, 128, 128]` (`3,145,728 B`) into a strided `uint8` slab (`stride=3,407,872 B`) checkpointed at `mamba_cache_mode="align"` boundaries rather than per-token slices; (3) Group 3 uses vLLM `0.34+` `LBNHC` folded-KV GQA `(B, num_kv_heads=4, block_size=832, 2*head_dim=512)` rather than a separate `2` axis.

#### B. `thinkingmachines/Inkling-2-Mini` — `Inkling2LoopForConditionalGeneration` (`modelopt NVFP4/MXFP8`)
- **Stable `vLLM 0.34.0` + `transformers 5.22.1`:** Does **not** recognize `model_type="inkling2_loop"` / `Inkling2LoopForConditionalGeneration` (vLLM `0.34.0` only ships v1 `InklingForConditionalGeneration`). Official vLLM recipe requires `vLLM >= 0.35.0` (nightly).
- **Live probe on `vLLM 0.34.1rc1.dev331+g63bcaee47` nightly (`language_model_only=True`; note full multimodal warmup hit `cudaErrorUnsupportedPtxVersion` in `vision.py` FA2 due to nightly `cu132` PTX vs Colab driver `580.82.07` CUDA `13.0`):**
  - **Weights loaded:** `18.24 GiB`, `num_blocks = 31,232`, `cache_block_size = 16`, `page_size_bytes = 262,144 B` (`256 KiB` per block per layer), **`96` registered GPU tensors across `12` KV cache groups** (reflecting 24 physical layers with a 3-pass looped core `layers 6..17` exposed as base / `.pass1` / `.pass2` → 48 logical layers):

| Group(s) | Layers | Logical Role | Exact GPU Tensor Shape | Dtype | Stride | Effective Block Size / Page Bytes | `layout_ver=3` Result |
|---|---:|---|---|---|---|---:|---|
| Groups `0..5` (`6 × 8`) | `48` (`model.layers.*.conv_state{,.pass1,.pass2}`) | Short-conv recurrent state (`sconv_kernel_size=4`, 3 loop passes) | **`(31232, 8, 16, 1024)`** | `torch.bfloat16` | `(131072, 1024, 8192, 1)` | `block_size=16` / `262,144 B` | **FAIL-CLOSED (`ValueError`, layout-v3 gate)** |
| Groups `6..10` (`5 × 8`) | `40` (`model.layers.*.attn{,.pass1,.pass2}`, local ids) | Local Sliding-Window Attention (`sliding_window_size=1024`, 8 KV heads, `head_dim=128`) | **`(31232, 8, 64, 256)`** | `torch.bfloat16` | `(131072, 256, 2048, 1)` | `block_size=64` / `262,144 B` | **FAIL-CLOSED (`ValueError`, layout-v3 gate)** |
| Group `11` (`1 × 8`) | `8` (`layers.{5,11,17,23}.attn{,.pass1,.pass2}`) | Global Full Attention (`8` KV heads, `head_dim=128`, `d_rel=16`) | **`(31232, 8, 64, 256)`** | `torch.bfloat16` | `(131072, 256, 2048, 1)` | `block_size=64` / `262,144 B` | **FAIL-CLOSED (`ValueError`, layout-v3 gate)** |

- **Why `VLLM_LAYOUT_VER=3` cannot page it:** (1) `12` heterogeneous groups across virtual loop-pass layer names (`.pass1`, `.pass2`); (2) mixed per-group block sizes (`16` for `conv_state` vs `64` for `attn`) sharing `256 KiB` pages; (3) `48` short-convolution recurrent state caches `(31232, 8, 16, 1024)`; (4) sliding-window eviction (`sliding_window=1024`, max `16` active tail blocks) on 40 SWA layers alongside full-context KV on 8 global layers; (5) `LBNHC` folded-KV GQA `(31232, 8, 64, 256)`.

#### C. Concrete `VLLM_LAYOUT_VER=4` Specification
*(Historical pre-reframe design proposal; in `v1.3.1` testing, `MambaSpec` hybrids scored `0/64` parity on V4 and remain **fail-closed** pending exact vLLM recurrent-state slot export — see `RETRACTION.md` and `receipts/RUN-INDEX.md`.)* Proposed `VLLM_LAYOUT_VER=4` design elements:
1. **Multi-group `block_ids[group_idx]` tracking** across arbitrary `kv_cache_groups` (including looped virtual layer names `.pass1`/`.pass2`).
2. **Per-group page/block-size & stride accounting** (e.g., `block_size=16` vs `64` on `Inkling-2-Mini`, `block_size=832` and padded `3,407,872 B` stride vs `3,207,168 B` active slice on `Qwen3.6`/`Qwen3.8`, and `sliding_window` tail-only persistence for SWA groups).
3. **`MambaSpec` (`mamba_cache_mode="align"`) & `conv_state` recurrent checkpoint persistence** storing fixed-size packed recurrent state per aligned prefix boundary instead of per-token slices.
4. **vLLM `0.34+` `LBNHC` folded-KV GQA layout** `(B, num_kv_heads, block_size, 2 * head_dim)` alongside existing `(2, B, N, ...)`, `(B, 2, N, ...)`, and MLA `(B, 1, N, C)`/`(B, N, C)`.

### 5.2 Save-vs-Recompute Economics & Per-Model Shipping Verdict

Measured directly from [`receipts/receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json`](../../receipts/receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json) (`cyankiwi/GLM-4.7-Flash-AWQ-4bit`, `12,544` cached tokens across `3` shards = `679,182,336 B` payload on RTX PRO 6000 Blackwell):

| Economic Quantity | Measured / Derived Value | Basis |
|---|---:|---|
| Measured load throughput (`MappedStatePageView` + H2D) | **`6,918.29 MB/s`** (`98.172 ms` for `679.18 MB`) | `loaded_bytes / load_ms_total` |
| Measured save throughput (`cowrie.save_statepage`) | **`212.22 MB/s`** (`3,200.334 ms` for `679.18 MB`) | `saved_bytes / save_ms_total` (`32.60×` slower than load) |
| ARM A plain vLLM cold prefill rate | **`25,619.68 tok/s`** (`4,217` tok in `164.60 ms`) | `prompt_tokens_ttft / cold_ttft_ms` |
| Time to recompute all `12,544` saved tokens on Blackwell | **`0.490 s`** (`489.62 ms`) | `12,544 / 25,619.68` |
| **Save time vs recompute time ratio** | **`6.54×` slower to save than to recompute** | `3.2003 s / 0.4896 s` |
| Warm TTFT saved per single-prompt restore vs ARM A native | **`61.56 ms`** (`162.92 ms → 101.36 ms`, `1.607×`) | `arm_a.warm_ttft_ms - arm_b.warm_ttft_ms` |
| Foreground cold TTFT write tax (ARM B vs ARM A cold) | **`+166.42 ms`** (`164.60 ms → 331.02 ms`) | `arm_b.cold_ttft_ms - arm_a.cold_ttft_ms` |
| **Warm restores to amortize total `3.200 s` write time** | **`51.99` (`~52`) single-prompt restores** (`17.33` × 3-prompt cycles) | `3,200.334 ms / 61.56 ms` |
| Warm restores to amortize foreground TTFT tax only | `2.70` (`~3`) single-prompt restores *(only if background save I/O never stalls/backpressures)* | `166.42 ms / 61.56 ms` |

#### Per-Model Shipping Verdict (Current Save Path)
- **`cyankiwi/GLM-4.7-Flash-AWQ-4bit`:** **Do NOT ship for low-reuse (`<52` restores by total write work) or short-context (`~4k`) workloads.** The restore path (`6.92 GB/s`, `1.607×` post-restart TTFT vs native, `64/64` parity) works cleanly, but the `212 MB/s` save path is `6.54×` slower than recomputing and adds `+166.42 ms` cold TTFT tax. Today it only pays off for static system prompts / RAG corpora reused `>=52×` across restarts/replicas, or much longer contexts (`32k–128k`) where quadratic prefill outpaces linear D2H/disk writes.
- **`Qwen/Qwen3.6-27B-FP8` & `Qwen/Qwen3.8-27B-FP8`:** **Not shippable today** (gated at `VLLM_LAYOUT_VER=3`). Even after `layout_ver=4`, a `4,160`-token sequence occupies `~426.6 MB` (`153.9 MB` fixed GDN state + `272.6 MB` across 5 full-attention blocks), which would take `~2.0 s` to save at `212 MB/s` — so the save-path fix is required alongside `layout_ver=4`.
- **`thinkingmachines/Inkling-2-Mini`:** **Not shippable today** (requires `vLLM >= 0.35.0` + `layout_ver=4` + fast save path). Once those land, its asymptotic long-context KV footprint is highly favorable: only `8` global attention layers grow linearly (`~32.77 KB/token`), while `40` SWA layers cap at `167.77 MB` and `48` `conv_state` layers cap at `12.58 MB`.

#### Concrete Save-Path Engineering Fixes to Reach `2–3` Reuse Break-Even
Code inspection of [`adapters/vllm/cowrie_kv_connector.py`](../../adapters/vllm/cowrie_kv_connector.py) and [`crates/cowrie-core/src/shard.rs`](../../crates/cowrie-core/src/shard.rs) identifies three exact bottlenecks causing the `212 MB/s` cap and `+166 ms` cold TTFT tax:
1. **Eliminate 47 blocking stream syncs + 2 redundant 226 MB host-RAM copies** (`cowrie_kv_connector.py:981-1001, 1056-1058`): Currently `save_kv_layer` allocates a GPU slice and calls synchronous `.contiguous().cpu()` 47 times, then `wait_for_save` copies all 226 MB again in `torch.stack(...).contiguous()` and a **third** time in `.numpy().tobytes()` — even though `cowrie.save_statepage` (`python/cowrie/__init__.py:382-384`) already accepts a zero-copy writable C-contiguous `memoryview`. Pre-allocating one **pinned host slab** `(n_layers, num_tokens, dim)` per store request, copying each layer asynchronously (`non_blocking=True`) on a dedicated CUDA copy stream into `slab[layer_idx]` (1 event sync in `wait_for_save` instead of 47 stream stalls), and passing `memoryview(slab.view(uint8).numpy())` directly to Rust cuts foreground cold TTFT tax from `+166 ms` to `<=15 ms` and removes `452 MB` of CPU `memcpy` per shard.
2. **Add opt-in non-`fsync` cache durability mode (`durable=False`)** (`crates/cowrie-core/src/shard.rs:705, 720-723`): `save_statepage_atomic_ext` unconditionally invokes `f.sync_all()` + parent directory `fsync` per shard, which caps Colab overlayfs/network disk writes at `~212 MB/s` while reads hit Linux page cache at `6.9 GB/s`. Unlike a WAL, a KV cache is safely reconstructible on power loss — atomic temp-file + `rename` already prevents torn reads without blocking on `fsync`.
3. **Pipeline parallel 4 MiB SHA-NI Merkle hashing with batched writes:** Overlap `sha256_parallel_merkle` leaf hashing across chunks as pinned layer groups complete and batch multi-request persistence on local NVMe. Together, these changes target **`3,000–6,000 MB/s` save throughput** (`~110–225 ms` total for `679 MB`) and `<=15 ms` foreground TTFT tax, dropping total write amortization from `~52` restores to **`~2–3` warm restores**.

### 5.3 vLLM `0.34.0` Portable Connector Fixes (Verified Against Installed vLLM Source)

All vLLM `0.34.0` fixes in [`adapters/vllm/cowrie_kv_connector.py`](../../adapters/vllm/cowrie_kv_connector.py) are guarded by runtime capability rather than version strings so vLLM `0.15+` through `0.34+` remain supported:

1. **`CachedRequestData` without `resumed_req_ids`** (`vllm/v1/core/sched/output.py`): `build_connector_meta` checks `resumed_ids = getattr(cached_reqs, "resumed_req_ids", None)` and falls back to `req_id in self._requests_need_load` when `resumed_req_ids` is absent.
2. **Per-layer dict / speculative list `attn_metadata`** (`vllm/model_executor/layers/attention/attention.py`): `_is_mla_metadata` walks `dict[str, AttentionMetadata]`, `list`/`tuple`, and single metadata objects to detect `MLACommonMetadata` / `*MLA*` backends.
3. **Symmetric stride-safe 4-D / 3-D MLA & GQA block indexing** (`vllm/v1/kv_cache_interface.py` `create_kv_cache_views` + `vllm/model_executor/layers/attention/mla_attention.py` `bind_kv_cache`): vLLM `0.34.0` registers 4-D strided views `[B, 1, N, C]` (`(19541, 1, 64, 576)`, `LBNHC`) in `register_kv_caches` while passing 3-D squeezed `(19541, 64, 576)` views to `save_kv_layer`. `_detect_kv_layout`, `save_kv_layer`, and `start_load_kv` now use symmetric in-place `blk = slots // page_size; off = slots % page_size` indexing across `mla_4d`, `mla_3d`, `2_blocks_first`, and `blocks_2_first` (never `.view()`/`.reshape()` into a copy on non-contiguous `as_strided` tensors), with synchronous H2D transfer (`non_blocking=False`) so mmap pages stay pinned until the CUDA copy completes.
4. **Chat-templated instruct prompts in EXP-04 worker:** Live diagnostic verification on `exp04` proved `CowrieKVConnectorV1` restored all `47 × 4,160 × 576` MLA elements bit-identically (`0` tensor mismatches, `torch.equal == True` on every layer), while raw non-chat prompts caused `GLM-4.7-Flash-AWQ` to emit degenerate near-tied loops where vLLM's own native GPU prefix cache (absorbed MLA + online softmax merge) diverged from cold non-absorbed prefill at token `25`. Formatting prompts with `tok.apply_chat_template(..., add_generation_prompt=True)` yields coherent generation and exact **`64/64` greedy parity** across both `store_cold == restore_cowrie` and `store_gpu_hit == restore_cowrie` across two separate OS processes.

---

## 6. Success Criteria (Preregistered Pass Gates)

An `EXP-04` run counts as **SUCCESS (`PASS`)** only if **all** of the following hold on live GPU silicon and are saved to `/tmp/cowrie_exp04_receipt.json`:

1. **Memory & hardware preflight:** Cell 4 (`check_model_fits_gpu`) passes (`fits == True`) on real `nvidia-smi` total/free VRAM and compute capability (`sm_89+` for FP8 profiles).
2. **Upstream version & registration:** `vllm.__version__ >= 0.15.0` and `KVConnectorFactory.get_connector_class(...)` resolves `cowrie_vllm_adapters.cowrie_kv_connector.CowrieKVConnectorV1`.
3. **`SupportsHMA` proven `True` at runtime:** `supports_hma_native_import == True`, `issubclass_supports_hma == True`, `has_request_finished_all_groups == True`, and both Phase 1 and Phase 2 live connector snapshots report `all_supports_hma == True`.
4. **Phase 1 (Cold Store) persistence & integrity:** `saves_completed >= 3`, `saved_tokens > 0`, `saved_bytes > 0`, `save_kv_layer_calls > 0`, `saves_failed == 0`, `saves_skipped_inflight_cap == 0`, and all `>= 3` `.state.cowrie` shards pass `cowrie.verify_statepage_file(..., verify_hash=True)` with `hmac_sha256_verified == True`.
5. **Phase 2 (Warm Restore across full process restart):** `scheduler_hits >= 3`, `loads_completed >= 3`, `start_load_kv_calls > 0`, `loaded_tokens > 0`, `loaded_bytes > 0`, `loads_failed == 0`, disk-loaded KV hit rate `>= 85%`, and **100% exact greedy token parity** (`decode_token_ids` identical across all 64 tokens).
6. **Latency win:** `warm_cowrie_ttft_ms < cold_ttft_ms` (`ttft_speedup_x > 1.0`, target `>= 1.5×` at `PROMPT_ROWS=120`).

---

## 7. Failure Criteria (What Counts as a Failed Experiment)

An `EXP-04` run counts as **FAILED** if **any** of the following occur:

1. **Memory fit / OOM failure:** Cell 4 rejects the GPU/profile or vLLM OOMs while loading weights or KV cache.
2. **Silent bypass (caught by `assert_connector_was_used`):** `instance_count == 0`, `save_kv_layer_calls == 0`, `saves_completed < 3`, `scheduler_hits < 3`, `loads_completed < 3`, or `loaded_tokens == 0`.
3. **`SupportsHMA` or hybrid-group failure:** `SupportsHMA` cannot be imported natively from vLLM, `issubclass` is `False`, vLLM disables HMA / rejects the connector, or a hybrid recurrent layer triggers `_detect_kv_layout`'s fail-closed `ValueError` (indicating multi-group recurrent state support must be added to `CowrieKVConnectorV1`).
4. **Greedy token parity mismatch:** `store_res["decode_token_ids"] != restore_res["decode_token_ids"]` under `temperature=0.0`.
5. **Storage / cryptographic integrity failure:** any `loads_failed > 0`, `saves_failed > 0`, `saves_skipped_inflight_cap > 0`, or `cowrie.verify_statepage_file` / HMAC error.
6. **Performance non-win (`FUNCTIONAL_PASS_NO_TTFT_SPEEDUP`):** correctness passes, but `warm_cowrie_ttft_ms >= cold_ttft_ms`. Log honestly and diagnose I/O / host-to-device bandwidth or prompt length before retrying.
