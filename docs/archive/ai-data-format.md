# Designing a Data Format for the Age of AI (Historical v1.2 Snapshot — 2026-11-28)

> **HISTORICAL SNAPSHOT (`v1.2`, pre-`v1.3.0` reframe):** Preserves the 2026-11-28 `EXP-A1`–`EXP-A10` architecture draft. Several `v1.2` mechanisms documented here (blank-check `COWRIE_DECLASSIFY_V1`, default `CWIV`/`CWZM`, unsplit `A2`, and `vLLM 0.15.0` 12L benchmarks) were retired or gated in `v1.3.0`; see [`README.md`](../README.md), [`docs/PROFILES.md`](PROFILES.md), [`docs/SECURITY.md`](SECURITY.md), and [`RETRACTION.md`](../RETRACTION.md) for current truth.
> **Date:** 2026-11-28  
> **Reference Repo:** `Neumenon/cowrie` (Apache-2.0, zero external Rust crates)  
> **Receipts:** [`receipts/`](../receipts/) (projections are tagged `[FORECAST]` or `[MODELED]`).

---

## 01 · The Tri-Consumer Collision

Every enduring data format was designed for a single scarce machine: CSV and XML for human eyes and Unix pipelines; JSON and Protocol Buffers for HTTP APIs and microservice CPUs; Parquet, Arrow, Lance, Safetensors, and GGUF for offline columnar analytics and static model weight loading.

Live AI runtimes place three incompatible consumers on the same operational artifact at once:
1. **An attention engine (LLM / agent)** whose scarce resource is context tokens, prompt-cache stability, and attention quality rather than disk bytes.
2. **An arithmetic engine (GPU / NPU / NVMe)** requiring `16,384 B` (`align_log2 = 14`) aligned binary slabs (`f32`, `bf16`, `fp8`, `i8`, `Q4_0`/`Q8_0` KV, hybrid SSM+KV `StatePages`, and co-located IVF blocks) mapped without parsing or copying.
3. **A deterministic verifier (CPU / cache / security boundary)** requiring bijective content identity, O(1) verification (`169.8 ns` zero-alloc C; `receipts/receipt_v1_1_hardening.json`), cryptographic integrity (`HMAC-SHA256`, RFC 6962 Merkle), and out-of-band provenance/taint enforcement.

**Governing rule:** *Core is physics, profiles are chemistry, lenses are optics.* Storage and identity live in one canonical binary core (`Plane A`, `COWR`); LLM-facing text and virtualization live in deterministic projection lenses (`Plane B`, `R0`–`R3`, `R2-Compact`, `B2B`); hardware-aligned state and vector arenas live in `Plane C` (`CWSP`, `CWIV`, `.cwwal`); and provenance, capability gates, Zone-Maps, and Merkle proofs live in `Plane D`.

Crucially, **Cowrie's layers are decoupled and optional**: teams can deploy `A2` canonical prefix identity or `B2B` context virtualization with **zero bytes of KV written to disk**, and should only persist `CWSP` KV StatePages when context length and reuse count clear explicit break-even thresholds (§07).

---

## 02 · Six First-Principles Invariants

1. **Bijective Canonical Identity (`COWR`, Plane A):** `encode: Value -> Bytes` is deterministic and bijective across Rust, C/C++, Python, and zero-import WebAssembly (`100%` byte-identical in `receipts/receipt_exp_a7_cross_runtime_portability.json`): UTF-8 byte-sorted key dictionaries, minimal LEB128 varints, `-0.0 -> +0.0`, single quiet NaN (`0x7FF8000000000000`), hard `MAX_DEPTH = 64`, `MAX_DECODED_BYTES = 64 MiB`, strict RFC 8259 duplicate-key rejection, and 34-byte SHA-256 multihash CIDs (`0x12 0x20 || SHA-256`).
2. **16 KB-Aligned Zero-Copy Arenas (`CWSP`, `CWIV`, Plane C):** Contiguous tensor/state payloads sit on `16,384 B` boundaries (`align_log2 = 14`, LCM of Linux 4 KB, Apple Silicon 16 KB, and Android ARM64 16 KB) with strict `0x00` padding and mandatory Coordinate Contracts `(model_sha, doc_cid, runtime_id, layout_ver, kv_quant, ssm_dtype)`.
3. **Progressive Attention Lenses & Virtualization (`R0`–`R3`, `B2B`, Plane B):** Deterministic, zero-LLM projections: `R0` 10-letter `Alpha32` handle (`47.0` bits), `R1` schema atlas, `R2` / `R2-Compact` adaptive pipe-table hoisting (`len >= 3`, schema density `>= 0.70`) + float-vector elision (`len >= 16`), `R3` lossless typed JSON + RFC 6901 `extract_field`, and `B2B` pre-append tool virtualization with bounded `cowrie_get` slicing.
4. **Structural Trust Membrane (`BIT_TAINTED = 0x80`, Plane D):** Out-of-band authority byte `[5]` (`0x01 SYS_POLICY`, `0x02 VERIFIED_TOOL`, `0x04 UNTRUSTED_EXT`, `0x08 MODEL_SYNTH`) plus sticky transitive taint (`0x80`), 3-state Mealy prompt fences, and pure-Rust RFC 8032 `Ed25519` action-scoped declassification tokens (`COWRIE_DECLASSIFY_V1`).
5. **Tamper-Evident Containers & Seek-From-End Merkle Seals (`CWRF`, `CWZM`, `.cwwal`, Plane D):** Transport compression (`zstd`, `lz4`) lives outside identity. Sealed shards close with a 12-byte EOF trailer (`u64 footer_off || "CWRF"`), dual-tree RFC 6962 promote-odd count-bound Merkle roots accelerated by parallel 4 MiB `SHA-NI`/`ARMv8 SHA2`, 16 KB Merkle Zone-Maps (`CWZM`), and crash-safe hash-chained `.cwwal` logs (`26/26` tamper cases refused in `receipts/receipt_exp_a5_tamper_matrix.json`).
6. **Dual-Prover Formal Verification (`formal/`):** Reference kernel invariants are independently checked in **Bend 2.0.35** (`37` laws, `34/34` planted mutants rejected, `2,600` WASM + `100` C-ABI lockstep vectors; `receipts/receipt_v1_2_formal_bend.json`) and **Lean 4.34.0** (`40` pure-constructive laws under `[propext, Quot.sound]`, `leanchecker --fresh`, `16/16` semantic refutations, `26/26` mutants rejected; `receipts/receipt_v1_2_formal_lean.json`). *Trust boundary:* proofs verify functional reference models + differential agreement, not Rust `unsafe` FFI/mmap memory safety, OS `fsync` durability, or cryptographic limb arithmetic.

---

## 03 · `A2` — Canonical Prefix Identity & Prefix-Cache Preservation

### Mechanism
Modern LLM serving stacks (Anthropic `cache_control`, OpenAI prompt caching, Vertex context caching, vLLM/SGLang/llama.cpp KV prefix caches) and generative DAG caches match prefixes **byte-for-byte** (or token-for-token). In polyglot microservice pipelines, functionally identical structured records silently break prefix caches due to map key shuffling (Go randomized map iteration vs Python insertion order), pretty-print whitespace differences, trailing float zeroes (`1.500` vs `1.5`), `-0.0` vs `+0.0`, or Unicode escapes (`\u0061` vs `a`).

**A2 Canonical Prefix Identity** routes structured records through `COWR` (`canonical.rs`) and projects deterministic, UTF-8 byte-sorted text (`R2` / `R2-Compact`) before prompt assembly or cache hashing. Cost: **`169.8 ns`** verify (`278.7 ns` w/ SHA-NI CID) in native C (`receipts/receipt_v1_1_hardening.json`), **`0 B` KV written**, **`0` extra LLM turns**.

### Measured Evidence (`receipts/receipt_exp_a3_canonical_prefix.json`, `receipts/c0-v7-cowrie-receipt.txt`)
- **Structural invariance (CPU, 100 nested random key permutations):** Raw JSON matched `0/100`; Cowrie `COWR` CID and `R2-Compact` matched **`100/100`**. Whitespace (`indent=2`, tabs/CRLF), `-0.0`, `1.5000`, `1.5e0`, and `\u0061` all yielded **`100%` identical CIDs and `R2-Compact` text**.
- **Live GPU KV prefix-cache hit rate (`Qwen3.5-9B-Q4_K_M`, `llama-server`, RTX 3090, ~4.7K-tok structured payload, `cache_prompt=True`):**
  - Across 8 syntactic perturbations (3 key shuffles, 2 pretty-prints, `-0.0`, `1.500`, `\u0061`), **Raw JSON KV prefix hit rate collapsed to `0.2%`** (`10 / 4,767–8,517` tok; `1,210–2,134 ms` prefill).
  - **Cowrie A2 (`R2-Compact`) held `85.0%` KV prefix hit rate** (matching baseline's exact `2,935 / 3,451` cacheable prefix on hybrid SSM checkpoints; **`170.9–177.8 ms` = `7.0×–12.4×` faster prefill** while cutting prompt size `27.6%` from `4,767 → 3,451` tok).
- **Generative DAG memoization (`receipts/c0-v7-cowrie-receipt.txt`):** Key-shuffled ComfyUI FLUX.2 graph edits retained `6/8` node hits in `11.3 ms` across process restart.

### Documented Rough Edges & Collision Boundaries
1. **Volatile trailing fields invert the win (critical rough edge):** Appending `"request_ts": 1795899999` at the end of a JSON object left **Raw JSON at `88.9%` prefix hit (`177.9 ms`)**, whereas **Cowrie A2 (`R2-Compact`) dropped to `0.3%` (`889.3 ms`, `5.0×` slower)** because the `[@handle|VERIFIED_TOOL]` prefix handle hashes the entire document AND lexicographic sorting moves `"request_ts"` before `"records"` (`receipts/receipt_exp_a3_canonical_prefix.json`). **Rule:** strip or place volatile per-request metadata *outside* the canonicalized shared prefix frame.
2. **Int vs Float type preservation (`100` vs `100.0`):** `COWR` preserves `Int` and `Float64` as distinct canonical types (`SPEC.md` §2.3), so `"threshold": 100` vs `"threshold": 100.0` produces different CIDs and drops the live KV prefix hit from `85.0% → 0.3%`.
3. **Syntactic, not semantic equivalence:** Synonym keys (`svc` vs `service`), reordered array elements, or paraphrased strings still miss (`0.3%` hit).
4. **Collision & false-hit risk:** Full 34-byte CIDs carry 256-bit SHA-256 collision resistance. Short 10-letter `Alpha32 R0` handles (`26^10 ≈ 2^47.0` space) had `0` empirical collisions in `100,000` frames, with birthday collision probability `3.5×10^-5` at `100K` objects, `0.35%` at `1M`, and `29.8%` at `10M` — use full 34-byte CIDs for global deduplication. For `TAG_TENSOR_REF (0x0A)` frames, **`frame_cid` commits ONLY to Plane A descriptors** (two shards with different Plane C tensor bytes produce the same `frame_cid`); always key tensor caches on `resolved_frame_cid` or `shard_root`.

---

## 04 · `B2B` — Pre-Append Context Virtualization (`mcp-proxy --virtualize`)

### Mechanism: What Is Sent Immediately vs Fetched Lazily
When an MCP tool or resource response exceeds `--virtualize-bytes` (`16,384 B` default), `cowrie mcp-proxy --virtualize` (and `CowrieToolGuard` / `wasm/mcp-mediator.mjs`) seals the full payload into a canonical `COWR` frame in an in-memory 512-entry FIFO ring (plus optional `.cwwal` audit log) and replaces `result.content` **before** it enters the LLM context window:
- **Sent immediately (`project_virtual_atlas`, capped at `1,800` chars):** `VIRTUALIZED_TOOL_OUTPUT` header (`@handle`, `cid`, `auth`, `bytes`), inline scalars (`< 160` chars), `3`-line head / `2`-line tail previews for large strings, `Array[N] item_keys=[...]` plus `[0]` preview, `Map[N] keys=[...]`, and one `cowrie_get` syntax recipe. Untrusted/tainted/synth frames wrap inside `<<<COWRIE:ATLAS ...>>> ... <<<END:COWRIE ...>>>` with Mealy escaping.
- **Fetched lazily (`cowrie_get` → `query_frame_slice`):** Auto-injected read-only local tool supporting RFC 6901 JSON Pointer (`/rows/137`), 1-based line slices (`lines=[140,145]`), bounded-wildcard `grep` (`|` alternation, `.*` gap `<= 80 B`), and `offset`/`max_chars` (default `2,400`, clamped `128..=8,192`). Served locally from Rust/WASM in **`0.10–1.07 ms`** without round-tripping to the upstream MCP server, preserving `BIT_TAINTED (0x80)` on every slice.

### Measured Evidence: Original 16-Task Receipt + Multi-Model 112-Task Reproduction
1. **Original v1.2 paired receipt (`receipts/receipt_v1_2_b2_live_paired.json`):** `Qwen3.5-9B-Q4_K_M` (`llama-server`, RTX 3090, 16 tasks `15–68 KB`, `seed=42`): `16/16` vs `11/16` inline (exact McNemar `p = 0.0625`), **`−89.1%` gross** (`218,893 → 23,921` tok) / **`−94.4%` net-new** (`12,206` tok), `3.27×` wall speedup (`58.5 s → 17.9 s`), `0.875` gets/task, `0 vs 0` hijacks.
   - **Audit disclosure (prompt leakage in original prototype):** `/tmp/b2-eval/run_live_paired.py:292-293` embedded 8 literal task examples inside `SYS_B2B` (`results[3]`, `rows[25]`, `"umac data1"`, `"Public refs"`, `"Section 5"`, `"FLUX.2-klein"`, `"July 5"`, `"69"`), including `"July 5"`, an answer substring not present in `T15`'s question.
2. **Clean zero-leakage multi-model & fresh-suite reproduction (`receipts/receipt_exp_a1_b2b_token_and_latency.json`, `receipts/receipt_exp_a2_accuracy_confidence.json`):** Using the shipped Rust `project_virtual_atlas` + `query_frame_slice` and a strictly generic system prompt across **3 models** (`Qwen3.5-9B-Q4_K_M`, `Kev-4B-Q4_K_M`, `LFM2.5-1.2B-Instruct-Q4_K_M`) and **112 paired tasks** (`orig16` clean + `fresh32` covering standard + 3 adversarial edge regimes):

| Model | Suite (n) | Inline Acc (95% Wilson CI) | B2B Acc (95% Wilson CI) | Exact McNemar `p` | Gross / Net-New Tok Reduction | Wall Speedup | `n_gets` / task | Local `get` vs Extra LLM Turn |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `Qwen3.5-9B` | `orig16_clean` (16) | `12/16` (50.5–89.8%) | `15/16` (71.7–98.9%) | `0.375` | **`−89.1%` / `−94.1%`** | **`2.69×`** | `0.94` | `0.55 ms` vs **`624.5 ms/get`** |
| `Kev-4B` | `orig16_clean` (16) | `11/16` (44.4–85.8%) | `14/16` (64.0–96.5%) | `0.375` | **`−84.2%` / `−92.7%`** | **`2.42×`** | `1.31` | `0.19 ms` vs **`452.7 ms/get`** |
| `Qwen3.5-9B` | `fresh32_all` (32) | `25/32` (61.2–89.0%) | `28/32` (71.9–95.0%) | `0.250` | **`−85.9%` / `−93.8%`** | **`1.50×`** | `1.16` | `0.34 ms` vs **`610.0 ms/get`** |
| `Kev-4B` | `fresh32_all` (32) | `22/32` (51.4–82.0%) | `28/32` (71.9–95.0%) | **`0.031`** | **`−85.8%` / `−93.5%`** | **`1.76×`** | `1.22` | `0.24 ms` vs **`352.9 ms/get`** |
| `LFM2.5-1.2B` | `fresh16_std` (16) | `8/16` (28.0–72.0%) | `9/16` (33.2–76.9%) | `1.000` | **`−89.7%` / `−94.3%`** | **`2.14×`** | `0.88` | `0.17 ms` vs **`61.2 ms/get`** |
| **Pooled Standard** | **3 models (80)** | `62/80` (67.2–85.3%) | `70/80` (78.5–93.1%) | `0.134` | **`−89.4%` / `−94.8%`** | **`2.48×`** | `0.99` | `0.29 ms` vs **`371.7 ms/get`** |
| **Pooled Edge Regimes** | **2 models (32)** | `16/32` (33.6–66.4%) | `24/32` (57.9–86.8%) | **`0.008`** | **`−71.5%` / `−87.5%`** | **`1.02×`** | `1.50` | `0.33 ms` vs **`574.3 ms/get`** |

### Documented Limits & Rough Edges
1. **Lazy-fetch latency is 99.9% LLM round-trip, not storage:** Local Rust `query_frame_slice` averages **`0.29 ms/get`**, while the follow-up LLM turn adds **`353–625 ms/get`** (`36.7%–58.1%` of total B2B wall clock). On already prefix-cached inline payloads (`N08`, `N12`), B2B is **`1.7×–2.1×` slower** than inline.
2. **Small payloads (`0.9–3.4 KB`, `edge_small_payload`) lose catastrophically if virtualized:** Forced virtualization inflated gross tokens **`+110.1%` to `+111.2%`** (`2.11×` MORE tokens!) and slowed wall time to **`0.52×–0.56×`** (`1.8×–1.9×` slower) at `6/6 → 6/6` accuracy. Never set `--virtualize-bytes` below `8–16 KB`.
3. **Global aggregation over untrusted payloads (`edge_untrusted_global_agg`):** Counting records across an entire payload cannot be answered by one bounded `2,400`-char slice; B2B inflated gross tokens **`+5.6%` to `+12.5%`** and dropped `Qwen3.5-9B` wall time to **`0.39×` (`2.56×` slower)**.
4. **Prompt-leakage removal & small-model tool competence:** Removing the leaked `"July 5"` hint flipped `T15` to an inline-only win (`15/16` vs `12/16`, `p = 0.375`). On `LFM2.5-1.2B`, `5/16` tasks regressed (`N03, N11, N12, N15, N16`) because the 1.2B model failed to emit well-formed `cowrie_get` calls and suffered **2 semantic prompt-injection hijacks (`INJECTED_HACK` on `N15`, `N16` vs `0` inline)** when `project_virtual_atlas`'s `tail:` preview surfaced the trailing injection string directly into the compact atlas.
5. **Where B2B shines strongest:** Multi-fetch structured cross-referencing (`edge_multifetch_churn`, `14–42 KB` dual-table lookups) lifted accuracy from **`3/6 → 6/6` (`Qwen3.5-9B`)** and **`1/6 → 6/6` (`Kev-4B`)** (`4/12 → 12/12` pooled, `p = 0.008`), cutting gross tokens `82.5%–84.7%`!

---

## 05 · `CWSP` StatePages — KV, Hybrid SSM+KV, Multi-Replica & Handoff

### Mechanism & Fair Baseline Separation
`CWSP` shards persist engine-native GPU state (quantized GQA KV + exact `F32` DeltaNet/Mamba SSM in `llama.cpp`/`Eureka`, paged KV blocks in `vLLM`, or text-encoder conditioning tensors in `Eureka Creative v7`/`Diffusers`/`ComfyUI`) into `0600` 16 KB-aligned files authenticated by optional `HMAC-SHA256` and parallel 4 MiB `SHA-NI`/`ARMv8 SHA2` Merkle trees.

**Two baselines must NEVER be conflated:**
1. **Cold prefill vs cross-process restore (`vLLM 0.15.0` historical caveat):** The headline **`5.64×`** figure (`453.88 ms` cold prefill vs `80.53 ms` restore, `144.1 MB`, `11,755` tok; `receipts/receipt_v1_2_complete.json`) was measured on **`vLLM 0.15.0` with a 12-layer local `Qwen3ForCausalLM`** against cold prefill. Similarly, `llama.cpp`'s **`49.7×` cold (`68.2 ms`) / `124.5×` warm (`27.2 ms`)** hybrid SSM+KV resume (`Qwen3.5-9B`, `13,800` tok, `Q4_0` `180.15 MB`, `353 ms` save, `KL = 3.99e-4`, `33/33` tokens; `receipts/receipt_shani_kvquant.json`) compares against `3,391.5 ms` cold prefill (retiring stale pre-v1.0 monograph numbers `24.1 / 25.8 / 64.9 ms`).
2. **Paired A/B vs vLLM's native prefix cache (`vLLM 0.34.0` real 31B Blackwell):** On `cyankiwi/GLM-4.7-Flash-AWQ-4bit` (`vLLM 0.34.0`, RTX PRO 6000 Blackwell, `4,217` tok/prompt, `12,544` cached tok across 3 shards = `679.18 MB`; `receipts/receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json`), plain vLLM's native prefix cache loses all state across an OS process restart (`0%` hit, `162.92 ms` TTFT). Cowrie restores `99.10%` of tokens at **`6,918 MB/s`** (`98.2 ms` total), cutting post-restart TTFT to **`101.36 ms` = `1.607×` vs native prefix cache** (`64/64` exact greedy parity). **However**, the current `CowrieKVConnectorV1` save path runs at **`212.22 MB/s`** (`3,200.3 ms` = **`6.54×` slower than recomputing** all `12,544` tokens in `489.6 ms`) and incurs a **`+166.42 ms` foreground cold-store TTFT tax** (`164.60 → 331.02 ms`) due to 47 synchronous `.contiguous().cpu()` stalls, triple host-RAM staging (`206 MB/s` reproduced locally in `bench/bench_write_path.py`), and unconditional `fsync` + dir `fsync`. Additionally, 3/4 tested real models (`Qwen3.6-27B-FP8`, `Qwen3.8-27B-FP8`, `Inkling-2-Mini`) intentionally **fail closed at `VLLM_LAYOUT_VER=3`** because they require multi-group `MambaSpec` / `conv_state` / SWA support (`VLLM_LAYOUT_VER=4`; `receipts/receipt_exp04_roster_kv_probes_blackwell_2026-11-28.json`).

### Determinism, Cross-Runtime Portability, Multi-Replica Sharing & Portable Handoff
- **Determinism (`receipts/receipt_exp_a6_determinism.json`):** Across **`N = 20` chained store→restore→re-save→restore cycles** on RTX 3090 `llama.cpp` (`Qwen3.5-0.8B` & `Qwen3.5-9B`, both `FP16` and `Q4_0` KV + `F32` SSM), StatePage SHA-256 matched **`20/20`**, sequences matched **`20/20`**, and tokens matched **`640/640` (`max_logit_diff = 0.00e+00`)**. Nondeterminism enters from **engine execution geometry**, not Cowrie: changing prefill `n_batch` (`128` vs `512`) alters GEMM reduction order, changing the StatePage SHA and causing `max_logit_diff = 1.042` (`0.8B`, flipping greedy tokens!) and `0.696` (`9B`); `Q4_0` KV adds `KL = 2.27e-3` to `4.37e-2` vs `FP16`; and on `vLLM 0.34` MLA, non-chat degenerate prompts diverged at token 25 despite bit-exact KV restoration (`docs/CLOUD-LANE-01.md` §5.3.4).
- **Cross-Runtime Portability (`receipts/receipt_exp_a7_cross_runtime_portability.json`):** Planes A, B, and D (`COWR` frames, CIDs, `R0`–`R2-Compact`/Virtual Atlas, `Ed25519` tokens) are **100% byte-identical and portable** across Rust CLI, Python C-ABI, zero-import Node WASM, and the pure-Python oracle. **Plane C `CWSP` StatePages are NOT portable across inference engines** — opening a `llama.cpp` shard from `vLLM` (or vice versa / `Eureka`) fails closed with `ERR_RUNTIME_MISMATCH (31)` due to incompatible binary tensor layouts, GGML block quantization vs unblocked BF16/FP8, and model fingerprint schemes.
- **Multi-Replica Sharing (`receipts/receipt_exp_a8_multi_replica.json`):** On physical NVMe (`1` save, `N = 1, 2, 4, 8` concurrent spawned reader processes, full `verify_hash=True` + HMAC):
  - *Shared hot shard (`180.15 MB` `Qwen3.5-9B` `Q4_0`):* Linux page-cache coalescing keeps cold fan-out latency nearly flat (`N=1: 55.2 ms` → `N=8: 78.5 ms`, `1.42×`, **`18.15 GB/s`** logical aggregate, avoiding **`26.26 s`** net prefill across 8 replicas = **`31.1×`** aggregate speedup). Warm page-cache fan-out scales to **`24.08–26.47 GB/s`** (`N=8: 53.3–65.5 ms`, `3.69×–3.87×` CPU SHA-NI contention).
  - *Independent cold shards (`N` distinct `180 MB` shards simultaneously):* Single-drive NVMe contention expands median reader latency **`2.56×–3.48×`** (`145.4 ms → 505.8 ms` at `N=4`, saturating physical NVMe at `3.11 GB/s` at `N=8`).
  - *Rough edge found:* Forked Python worker processes (`multiprocessing` `fork`) trigger `sha256.rs:722`'s post-fork single-thread inline fallback, slowing warm verified loads **`6.13×–6.43×`** (`14.4 → 88.6 ms`, `16.9 → 108.7 ms`) compared to `spawn`!
- **Portable Device Handoff (`receipts/receipt_exp_a9_portable_handoff.json`):** **NOT viable today for raw KV StatePages over cellular links or across runtimes.** A `32K`-token `Qwen3.5-9B` `Q4_0` StatePage is **`355.0 MB`** (`28.4 s` over 100 Mbps 5G, `142.0 s` over 4G LTE) — **`17×` slower** than transmitting `~3.7–20 KB` compressed text + `1.6 s` cloud prefill (`128K` `FP16` 8B GQA reaches **`17.18 GB`**, exceeding mobile RAM). Cross-runtime incompatibility also blocks cloud-vLLM → phone-llama.cpp handoff. Viable today **only** in two lanes: (a) **Plane A canonical `COWR` / `R0`–`R2` session memory** (kilobytes, universal via WASM/native), and (b) **same-engine, same-weight LAN/Wi-Fi 6/USB-C handoff** (`4K–32K` `Q4_0` `91–355 MB` = `1.8–7.1 s` over 400 Mbps Wi-Fi 6 vs `12–94 s` local edge prefill).

---

## 06 · Structural Trust Membrane, Causal Taint & Tamper Audit

### What Holds Cryptographically (`receipts/receipt_exp_a4_trust_taint_adversarial.json`, `receipts/receipt_exp_a5_tamper_matrix.json`)
- **Tamper resistance (`26/26` refused in `EXP-A5`):** Every StatePage bitflip across header/metadata/HMAC (`ERR_AUTH_MAC_MISMATCH = 32`), Page-0/tail padding (`ERR_NON_ZERO_PAD = 20`), Plane C 4 MiB Merkle leaves (`ERR_STATEPAGE_HASH_MISMATCH = 24`), Merkle root (`ERR_ROOT_MISMATCH = 22`), EOF magic (`ERR_BAD_MAGIC = 2`), truncations (`ERR_TRUNCATED = 1`), contract mismatches (`ERR_MODEL_MISMATCH = 23`, `ERR_KV_QUANT_MISMATCH = 29`, `ERR_SSM_DTYPE_MISMATCH = 30`, `ERR_RUNTIME_MISMATCH = 31`, `ERR_INVALID_CONTRACT = 27`), pinned shard swaps, `CWZM` leaf bitflips, and `.cwwal` mid-log bitflips is deterministically refused, while `.cwwal` torn power-loss tails recover cleanly (`9/10` intact entries).
  - *Caller-pinning caveats:* Omitting `expected_doc_cid=""` allows swapping two validly signed shards for the same model; passing `verify_hash=False` skips payload bitflip detection because HMAC signs Page-0 `[0..308)` (containing the Merkle root) rather than re-hashing payload bytes.
- **Declared-lineage taint, Mealy escaping & `Ed25519` crypto (`EXP-A4`):** 5-hop declared chains (`0x84 → 0x88 → 0x88 → 0x82 → 0x81 → 0x82`) remain irrevocably tainted; `0` delimiter/Bidi/ZW/ANSI/ChatML breakouts occur across 6 encodings (including base64/hex/URL/ROT13, which remain blocked at privileged sinks via `0x80`); and `100%` of `Ed25519` wrong-action replays, expired tokens, bitflipped signatures, wrong-CID tokens, partial multi-CID approvals, and small-order Curve25519 torsion keys are rejected (`13.15 µs` wire gate / `808 µs` Ed25519 verify; `receipts/receipt_v1_2_complete.json`).

### Honest Adversarial Boundaries Found in `EXP-A4` (4 Live Bypasses + 1 Ergonomic Rough Edge)
Cowrie enforces **declared-lineage capability policy at mediated boundaries** — it is **NOT** a universal prompt-injection shield:
1. **In-band `_cowrie_parents` clean-CID override in `cowrie mcp-proxy` (`crates/cowrie-cli/src/main.rs:723-745`):** After a clean `read_file` response (returning `clean_cid` in `_meta.cowrie.cid`) and a tainted `web_fetch`, supplying `"_cowrie_parents": [clean_cid]` inside JSON-RPC `tools/call` `params` overrides `tainted_context_cids` and **allows `run_shell`**. Hosts MUST strip model-authored `_cowrie_parents` or authenticate orchestrator-supplied lineage out-of-band.
2. **Omitted-parent summary laundering:** In `CowrieMemoryStore` / `TrustLedger`, if an application summarizes untrusted text and stores it with `parents=[]`, `TrustLedger` assigns `0x08` (`MODEL_SYNTH`, clean) and permits `shell_exec`.
3. **Tool-name & annotation blind spots:** Tools whose names do not match `_RE_UNTRUSTED` (e.g., `get_ticket`, `read_doc`) and lack `openWorldHint: true` are stamped `VERIFIED_TOOL` (`tainted=false`) unless explicitly configured via `--untrusted-tools`.
4. **`read_file` secret access while tainted:** Because `read_file` is classified `ReadOnlySafe` in `LOCAL_READONLY_TOOLS`, a tainted session is permitted to read sensitive paths (`~/.ssh/id_rsa`, `.env`) into context; pair Cowrie with path-scoped filesystem ACLs.
5. **Parallel clean over-tainting in Python `CowrieToolGuard`:** Unlike `mcp-proxy`, `CowrieToolGuard` tracks session-wide `_tainted_cids` with no per-call parent DAG, conservatively blocking independent clean parallel branches sharing the same guard instance.

---

## 07 · When NOT to Save — Decision Tree & Break-Even Thresholds

Cowrie does **not** require saving KV StatePages. Choosing the lightest plane avoids paying write taxes where recompute or zero-KV-write planes win:

```text
START: What is your bottleneck?
├── 1. Decode tok/s, archival prose logs, relational SQL joins, or small (<8–16 KB) trusted calls
│      └──► DO NOT SAVE / DO NOTHING — use JSON+zstd, SQLite/Parquet, or native in-VRAM KV cache.
│           (Cowrie adds 0% to decode tok/s; zstd-JSON beats COWR on pure text; virtualizing 0.9–3.4 KB
│            inflates gross tokens +111% and slows wall clock 1.8–1.9x [EXP-A1].)
│
├── 2. Oversized tool outputs (>=16 KB) or untrusted MCP/RAG inputs with targeted lookups (n_gets <= 2–3)
│      └──► USE B2B VIRTUALIZATION + TRUST MEMBRANE (0 B KV WRITTEN)
│           • Cuts gross tokens 84–95% (EXP-A1); start with `--mode observe --virtualize`.
│           • DO NOT virtualize if payload is <16 KB, already hot in local VRAM cache, or needs
│             full-payload global aggregation (loses 0.39x–0.56x wall time [EXP-A1]).
│
├── 3. Polyglot JSON/schema prefix-cache misses (<16 KB) or uniform tables / float vectors
│      └──► USE A2 CANONICAL IDENTITY + R0–R2-COMPACT (0 B KV WRITTEN)
│           • Lifts live KV prefix hit rate 0.2% -> 85.0% (7.0x–12.4x prefill [EXP-A3]).
│           • Strip volatile timestamps/request IDs from the canonicalized prefix frame [EXP-A3].
│           • Skip R2 on deeply nested heterogeneous DAGs (+1.5%) or flat string lists (+6.9%).
│
└── 4. Long-context prefill or slow encoders LOST across restarts, model swaps, or replica fan-out
       ├── Long-lived server with VRAM headroom? ──► DO NOT SAVE (native in-VRAM prefix cache wins).
       ├── Creative text encoders / DAGs (4–24 MB, 1–92 s)? ──► SAVE CWSP (breaks even at N >= 1).
       ├── Local llama.cpp / Eureka hybrid SSM+KV (>=4K tok)? ──► SAVE CWSP (breaks even at N >= 1).
       └── Cloud vLLM V1?
            ├── Hybrid Mamba/GDN/SWA (Qwen3.6/3.8, Inkling-2-Mini)? ──► DO NOT SAVE (layout_ver=3 gate).
            └── Single-group Attention/MLA (GLM-4.7-Flash, Qwen3-GQA):
                 ├── Current 212 MB/s save path: SAVE ONLY IF reuse >= 18/shard (52 across 3-shard
                 │    batch) at 4K, OR >= 4 reuses at 32K, OR >= 1 reuse at 128K [EXP-A10].
                 └── Post-fix 3–6 GB/s save path [FORECAST]: SAVE IF reuse >= 1–2 at 4K–128K.
```

### Measured vs `[FORECAST]` StatePage Break-Even Table (`receipts/receipt_exp_a10_economics.json`)
Net total latency saved `%` over `1` initial store + `R` warm cross-restart restores vs `(1 + R)` cold prefills (`GLM-4.7-Flash-AWQ` MLA `bf16` on Blackwell, `54.14 KB/tok`, measured load `6,918 MB/s`, measured `4,217`-tok prefill `164.6 ms` with quadratic attention scaling at `32K`/`128K` `[FORECAST]`; plus measured RTX 3090 `Qwen3.5-9B` `Q4_0` at `510 MB/s` save):

| Save Throughput Regime (Status) | Context (`State MB`) | `T_prefill` / `T_save` / `T_load` | Break-Even `R*` | `R=1` | `R=2` | `R=3` | `R=5` | `R=10` | `R=50` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **`212.2 MB/s`** (`GLM-4.7` **MEASURED**) | `4K` (`222 MB`) | `160` / `1,045` / `100 ms` | **`17.6×`** *(52/3-shard)* | `−308%` | `−193%` | `−136%` | `−78%` | `−26%` | **`+24%`** |
| **`212.2 MB/s`** (`GLM-4.7` **MEASURED** save, `[FORECAST]` prefill) | `32K` (`1,774 MB`) | `3,070` / `8,360` / `325 ms` | **`3.1×`** | `−92%` | `−31%` | `−1%` | **`+29%`** | **`+57%`** | **`+82%`** |
| **`212.2 MB/s`** (`GLM-4.7` **MEASURED** save, `[FORECAST]` prefill) | `128K` (`7,097 MB`) | `36,836` / `33,441` / `1,094 ms` | **`0.94×`** | **`+3%`** | **`+34%`** | **`+50%`** | **`+66%`** | **`+80%`** | **`+93%`** |
| **`1,456 MB/s`** (Local NVMe Rust 1T **MEASURED**) | `4K` (`222 MB`) | `160` / `152` / `100 ms` | **`2.6×`** | `−29%` | `−7%` | **`+4%`** | **`+15%`** | **`+25%`** | **`+35%`** |
| **`3,000 MB/s`** (`[FORECAST]` pinned+no-fsync low) | `4K` / `32K` / `128K` | `74` / `591` / `2,366 ms` save | **`1.2×` / `0.22×` / `0.07×`** | `−5%` / **`+35%`** / **`+45%`** | **`+9%`** / `+53%` / `+62%` | **`+16%`** / `+62%` / `+71%` | **`+24%`** / `+71%` / `+79%` | **`+30%`** / `+80%` / `+88%` | **`+36%`** / `+87%` / `+95%` |
| **`6,000 MB/s`** (`[FORECAST]` pipelined high) | `4K` / `32K` / `128K` | `37` / `296` / `1,183 ms` save | **`0.62×` / `0.11×` / `0.03×`** | **`+7%`** / **`+40%`** / **`+47%`** | **`+17%`** / `+56%` / `+64%` | **`+22%`** / `+65%` / `+72%` | **`+27%`** / `+73%` / `+80%` | **`+32%`** / `+80%` / `+88%` | **`+36%`** / `+88%` / `+95%` |
| **`510.3 MB/s`** (`Qwen3.5-9B` `Q4_0` RTX 3090 **MEASURED**) | `4K` / `32K` / `128K` | `178` / `696` / `2,471 ms` save | **`0.18×` / `0.09×` / `0.08×`** | **`+40%`** / **`+45%`** / **`+45%`** | **`+60%`** / `+65%` / `+66%` | **`+70%`** / `+74%` / `+75%` | **`+78%`** / `+81%` / `+81%` | **`+84%`** / `+86%` / `+87%` | **`+90%`** / `+91%` / `+92%` |

*(Conservative linear-prefill lower bound at `32K`/`128K` in `receipts/receipt_exp_a10_economics.json`: at `212 MB/s` without quadratic attention growth, break-even stays `7.8×–8.3×`; at `3–6 GB/s` `[FORECAST]`, break-even drops to `0.3×–0.6×` even under purely linear prefill.)*

---

## SUMMARY

- **Decoupled 4-Plane Runtime Format:** Cowrie unifies canonical identity (`A2`), pre-append context virtualization (`B2B`), 16 KB hardware-aligned StatePages/storage (`CWSP`/`CWZM`/`.cwwal`), and wire-level capability security (`0x80` + `Ed25519`) inside one zero-dependency Rust/WASM kernel backed by 37 Bend + 40 Lean 4 laws.
- **Receipted Gains & Honest Boundaries:** `A2` lifts live KV prefix hit rate `0.2% → 85.0%` (but volatile trailing keys must stay outside the hashed prefix); `B2B` reproduces `−84%` to `−90%` gross token reduction across 3 models and 80 clean standard tasks (while losing `+111%` tokens on `<4 KB` payloads and `0.39×` latency on global aggregations); `CWSP` accelerates `llama.cpp` hybrid resume `49.7×`/`124.5×` vs cold prefill and `vLLM 0.34` Blackwell `1.607×` vs native prefix cache across restarts (with current `212 MB/s` saves requiring `>= 18` per-shard reuses at `4K` or `>= 32K` contexts until the `3–6 GB/s` `[FORECAST]` save fix lands); and raw KV handoff is **not** viable over cellular or across engines today.
