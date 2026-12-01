# Cowrie Deep Dive — Complete Use Inventory, Optional-Save Decision Tree & Claims Audit (Updated with Autonomous Claims-Test Receipts `EXP-A1`–`EXP-A10`)

> **Historical v1.2 Audit Record (2026-11-28) — not current guidance:** Archived snapshot of `EXP-A1`–`EXP-A10` (`receipts/receipt_exp_a1_*.json` through `receipts/receipt_exp_a10_*.json`). All five P0 engineering findings below were resolved in `v1.3.x`; see [`README.md`](../../README.md), [`RETRACTION.md`](../../RETRACTION.md), [`docs/PROFILES.md`](../PROFILES.md), [`docs/SECURITY.md`](../SECURITY.md), and [`docs/AUTONOMY-LEASES.md`](../AUTONOMY-LEASES.md) for current shipping `v1.3.1` contracts.

**Audit date:** 2026-11-28  
**Snapshot Scope:** Historical `2026-11-28` pre-v1.3 working tree (audited from code in `crates/`, `adapters/`, `python/`, `wasm/`, `formal/`, all 15 pre-existing files in `receipts/`, **plus 10 newly executed autonomous experiment receipts `receipt_exp_a1`–`receipt_exp_a10`**, `docs/ai-data-format-assets/bench_receipt.json`, and all public docs/HTML monographs).  
**Purpose:** Map **every** real mechanism Cowrie ships (far beyond KV save/store), show exactly when saving KV state is optional or counterproductive, and ground every public numerical claim in reproducible receipts—including every rough edge and bypass uncovered by adversarial testing.


---

## Executive Reality Check (Post-Experiment Update)

Cowrie is **not** "a KV-cache saver with a few extras." At the code level it is a **zero-external-dependency Rust core (`crates/cowrie-core`; `~818 KB` native `.so` / `102.2 KiB` gzipped `wasm32` on the 2026-11-28 snapshot; in `v1.3.1` measured at `1,101.7 KiB` `.so` and `135.2 KiB` gzipped `wasm32` in `receipt_v1_3_wasm_and_binaries.json`)** implementing **16 distinct mechanisms** across four planes: canonical framing & prefix identity (`Plane A`), deterministic lenses & context virtualization (`Plane B`), 16 KB-aligned StatePages, IVF vector shards, and crash-safe WAL (`Plane C`), and causal taint tracking, Ed25519 capability verification, 16 KB Zone-Maps, and dual-tree Merkle verification (`Plane D`) — backed by **Lean 4 formal verification** (`40` Lean 4 theorems, `26` Lean kernel mutants + `16` constructive refutations).

Ten autonomous hardware experiments (`EXP-A1`–`EXP-A10`) verified where Cowrie genuinely excels—and uncovered **three sharp, high-severity rough edges** that public claims must acknowledge (and engineering must fix):

1. **B2B original prompt leakage, `< 4 KB` blowup, and small-model `tail:` preview hijacks (`EXP-A1`, `EXP-A2`):** The original prototype harness (`/tmp/b2-eval/run_live_paired.py:292-293`) baked 8 literal task hints—including `"July 5"`, an answer substring absent from `T15`'s question—directly into `SYS_B2B`. Under a clean zero-leakage prompt across **112 paired tasks on 3 models**, B2B still cuts gross tokens **`−89.4%`** (`−94.8%` net-new, `2.48×` wall) on `80` standard `15–68 KB` tasks (`70/80` vs `62/80`, `p = 0.134`) and wins decisively on **multi-fetch cross-referencing (`12/12 vs 4/12`, `p = 0.0078`)**, *but*:
   - Forced virtualization on `< 4 KB` payloads (`0.9–3.4 KB`) **increases gross tokens `+110.1%` to `+111.2%`** (`2.11×` blowup) and slows wall time **`0.52×–0.56×`** (`1.8×–1.9×` slower).
   - Local `cowrie_get` takes `0.29 ms`, while the extra LLM fetch turn costs **`371.7 ms/get`** (`624.5 ms/get` on `Qwen3.5-9B`, `40.1%–50.2%` of total B2B wall time — a `1,280×` gap).
   - On `LFM2.5-1.2B` (non-Qwen family), `project_virtual_atlas`'s trailing `tail:` preview surfaced a trailing prompt-injection payload directly into the compact atlas, producing **`2/4` semantic hijacks (`INJECTED_HACK`) vs `0` inline**.
2. **Four live host-boundary bypasses in the Trust Membrane (`EXP-A4`):** While declared 5-hop causal DAG propagation, 6-encoding Mealy fencing, and `Ed25519` verification held `100%`, adversarial testing broke the live native Rust proxy and Python store in four concrete ways:
   - `cowrie mcp-proxy` ([`crates/cowrie-cli/src/main.rs`](../../crates/cowrie-cli/src/main.rs) *(pre-v1.3 lines 723–745)*) trusts client-supplied in-band `"_cowrie_parents": [clean_cid]` in `tools/call` arguments, overriding `tainted_context_cids` and allowing `run_shell` during a tainted session!
   - `TrustLedger` / `CowrieMemoryStore` allow omitted-parent summary laundering (`parents=[]` stamps a summary clean).
   - Non-matching external tool names (e.g. `get_ticket` with `openWorldHint=false`) are stamped `AUTH_VERIFIED_TOOL`.
   - `read_file` is classified `ReadOnlySafe`, allowing a tainted session to read `~/.ssh/id_rsa` or `.env`.
3. **vLLM `212.22 MB/s` save wall, A2 volatile-field cache inversion, and post-fork `WorkerPool` cliff (`EXP-A3`, `EXP-A8`, `EXP-A10`):**
   - On real 31B `GLM-4.7-Flash-AWQ` (`vLLM 0.34.0`, Blackwell), StatePages improve post-restart TTFT **`1.607×`** vs native prefix caching (`162.92 → 101.36 ms`), but the `212.22 MB/s` save path is **`6.54×` slower than recomputing** at `4K` tok (`+166.42 ms` cold-store tax), requiring **`17.6×` reuses/shard** (`52×` across a 3-shard pool) to break even (`−308.2%` net time at `R = 1`).
   - On **A2 canonical prefix identity**, live `llama-server` KV hits jump from `0.2%` to **`85.0%`** (`7.0×–12.4×` faster prefill) across 8 syntactic variants, *but* adding a volatile field (`"request_ts"`) inside the canonical object **inverts** performance: raw JSON keeps **`88.9%`** hit (`177.9 ms`) while Cowrie A2 collapses to **`0.3%`** (`889.3 ms`, **`5.0×` slower**) because the leading `[@handle|...]` hashes the entire object and key-sorting moves `"request_ts"` early.
   - In multi-replica workloads (`EXP-A8`), spawning processes with `fork()` instead of `spawn` triggers `sha256.rs` *(pre-v1.3)*'s single-thread fallback, slowing warm StatePage verification **`6.13×–6.43×`** (`14.4 → 88.6 ms`, `16.9 → 108.7 ms`).

And structurally across the docs, **twelve previously cited receipt files remain absent from `receipts/`** (`receipt_u1.json`, `receipt_u3.json`, `receipt_u3_v03.json`, `receipt_h1–h4.json`, `receipt_e2–e4.json`, `c0-v7-bench-receipt.txt`, `c0-v7-supervisor-receipt.txt`), **two shipped implementations differ from their headline prototypes** (`CWIV` 10M CUDA+`O_DIRECT` vs shipped CPU buffered `pread`; standalone `O_DIRECT` CUDA DMA vs shipped `mmap`/pageable H2D), and **`cowrie_core.wasm` gzipped size grew from `80.4 KiB` (`v1.2.0`) to `102.2 KiB` (2026-11-28 snapshot; `135.2 KiB` in `v1.3.1`)**.

---

## Part 1 — Full Use Inventory (All 16 Mechanisms in Code, Updated with `EXP-A1`–`EXP-A10`)

Every entry below is grounded in actual source files and committed receipts (including new autonomous receipts `receipt_exp_a1`–`receipt_exp_a10`).

### 1. B2B Context Virtualization (`mcp-proxy --virtualize`, `project_virtual_atlas`, `query_frame_slice`, `cowrie_get`)
- **What it is:** Intercepts oversized tool/resource outputs (`>= 16,384 B` default, tunable via `--virtualize-bytes`), seals the full payload into a canonical `COWR` frame in an in-memory 512-entry FIFO ring buffer (`MAX_VIRTUAL_ENTRIES = 512`), replaces `result.content` with a bounded `VIRTUALIZED_TOOL_OUTPUT` structural atlas (capped at `1,800` chars, clamped `400..=4096`), and injects a synthetic local read-only tool `cowrie_get(handle, pointer, grep, lines, offset, max_chars=2400 [128..=8192])` served without round-tripping to the upstream MCP server. Implemented symmetrically in Rust CLI ([`crates/cowrie-cli/src/main.rs`](../../crates/cowrie-cli/src/main.rs#L378-L600)), WebAssembly mediator ([`wasm/mcp-mediator.mjs`](../../wasm/mcp-mediator.mjs#L313-L383)), and Python guard ([`python/cowrie/integrations/guard.py`](../../python/cowrie/integrations/guard.py#L429-L529)), backed by [`crates/cowrie-core/src/lens.rs`](../../crates/cowrie-core/src/lens.rs#L698-L1061).
- **What is sent vs lazily fetched (`n_gets`):**
  - *Sent immediately:* Header (`handle`, `cid`, `auth`, `bytes`), inline small scalars (`< 160` chars), head/tail previews (`3` head lines / `220` chars, `2` tail lines / `180` chars) for long strings, `Array[N] item_keys=[...]` plus `[0]` preview (up to 4 scalar keys), `Map[N] keys=[...]`, and one `cowrie_get` JSON example. Wrapped in `<<<COWRIE:ATLAS ...>>> ... <<<END:COWRIE ...>>>` Mealy fence whenever untrusted/tainted/synth/mixed.
  - *Fetched lazily:* Exact RFC 6901 JSON Pointer (`/rows/142`), 1-based line ranges, or bounded-wildcard `grep` (`|` alternation, `.*` gap `<= 80 B`), with V2 slicing rules. Across `80` clean standard tasks on 3 models (`EXP-A1`), mean `n_gets = 0.988/task` (`79` total gets); on multi-fetch cross-referencing (`12` tasks), `n_gets = 2.00–2.33/task`.
- **What it costs (measured in `EXP-A1`):**
  - *Local CPU / slice latency:* `0.256–1.081 ms` sealing; local `cowrie_get` averages **`0.29 ms/get`** pooled (`0.55 ms` on `Qwen3.5-9B orig16`, `0.16–0.19 ms` on `Kev-4B`, `0.17 ms` on `LFM2.5-1.2B`).
  - *LLM round-trip fetch tax:* Every `cowrie_get` adds an extra LLM inference turn averaging **`371.7 ms/get`** pooled (`624.5 ms/get` on `Qwen3.5-9B` = **`40.1%`** of B2B wall time; `452.7 ms/get` on `Kev-4B` = **`50.2%`** of wall time; `61.2 ms/get` on `LFM2.5-1.2B` = `25.3%`). Local slice latency is `1,280×` smaller than the LLM round-trip it induces.
  - *Memory / disk & output-token tax:* `0 B` KV written; adds `~150–200` tool-schema tokens + `~500–650` atlas tokens and `~3.2×` completion tokens per extra turn (`324 → 1,050` in historical `orig16`). `virtual_store` is RAM-only (not rehydrated from `.cwwal` on restart).
- **When it is the right tool:**
  - Oversized (`>= 16 KB`) JSON/log/API/RAG tool dumps with targeted lookup (`n_gets <= 3`): **`−89.4%` gross / `−94.8%` net-new tokens, `2.48×` wall speedup** (`80` clean standard tasks, 3 models).
  - **Strongest newly discovered win — Multi-fetch structured cross-referencing (`edge_multifetch_churn`, `n = 12`):** **`12/12 (100%) vs 4/12 (33.3%)`** (`p = 0.0078`, `−82.5%` to `−84.7%` gross tok, `1.15×–1.43×` wall at `2.00–2.33` gets/task).
- **When it loses (measured in `EXP-A1` & historical `T05`):**
  1. **Small payloads (`< 4 KB`, forced virtualize `0.9–3.4 KB`):** **`+111.2%` (`Qwen3.5-9B`) / `+110.1%` (`Kev-4B`) MORE gross tokens** (`2.11×` blowup) and **`0.56× / 0.52×` wall** (`1.8×–1.9×` slower), `12/12 vs 12/12` accuracy.
  2. **Untrusted global aggregation (`edge_untrusted_global_agg`, `n = 8`):** **`+12.5%` (`Qwen3.5-9B`) / `+5.6%` (`Kev-4B`) MORE gross tokens**, **`0.39×` wall (`2.56×` slower on `Qwen3.5-9B`)**, `0/8 vs 0/8` accuracy.
  3. **Already-cached inline payloads (`T05` historical):** Warm inline KV finished in `652.2 ms` vs `1,121.7 ms` B2B (`0.58×`, though B2B fixed the accuracy failure).
  4. **Weak small models (`LFM2.5-1.2B`) on untrusted text:** `9/16 vs 8/16` (`p = 1.0`, `5` inline-only wins on `deep_text`), and **`2/4` semantic prompt-injection hijacks (`N15, N16`) vs `0` inline** because `project_virtual_atlas`'s `tail:` preview lifted the trailing injection directly into the compact atlas! *(Action item: omit or suppress `tail:` previews on `BIT_TAINTED` frames.)*
- **Receipts:** [`receipt_exp_a1_b2b_token_and_latency.json`](../../receipts/receipt_exp_a1_b2b_token_and_latency.json), [`receipt_exp_a2_accuracy_confidence.json`](../../receipts/receipt_exp_a2_accuracy_confidence.json), [`receipt_v1_2_b2_live_paired.json`](../../receipts/receipt_v1_2_b2_live_paired.json) *(historical; note prompt-leakage audit)*.

### 2. A2 Canonical Prefix Identity (`COWR` Bijective Wire + Deterministic Key-Sorted Projections)
- **What it is:** Encodes structured values into a bijective binary frame (`COWR`) with UTF-8 byte-sorted key dictionaries, minimal LEB128 varints, `-0.0 → +0.0`, single quiet NaN (`0x7FF8_0000_0000_0000`), no unused dictionary keys, and a 34-byte SHA-256 multihash CID (`0x12 0x20 || SHA-256`) ([`crates/cowrie-core/src/canonical.rs`](../../crates/cowrie-core/src/canonical.rs)). Plane B lenses (`R0–R3`, `R2-Compact`) render maps in canonical key order so logically identical JSON from polyglot services emits **byte-identical prompt text and identical CIDs**, hitting native KV prefix caches across services.
- **Measured live performance (`EXP-A3`):**
  - *CPU invariance:* **`100/100`** nested key permutations identical in `COWR` CID and `R2-Compact` vs **`0/100`** raw JSON; whitespace, tabs/CRLF, `-0.0`, trailing float zeros, scientific notation, and Unicode escapes all collapse to the exact same CID and `R2-Compact` string.
  - *Live `llama-server` KV prefix cache (`Qwen3.5-9B-Q4_K_M`, RTX 3090, `4,767` raw / `3,451` A2 tok):* Across 8 syntactic variants (3 key shuffles, 2-space indent, tabs, `-0.0`, `1.25000`, `\uXXXX`), raw JSON averaged **`0.2%`** KV hit (`1,210.1–2,134.2 ms` prompt time) while Cowrie A2 `R2-Compact` averaged **`85.0%`** KV hit (**`170.9–177.8 ms` = `7.0×–12.4×` faster prefill** + **`−27.6%` prompt tokens**), with **`0 B` KV written to disk**.
  - *Collision & false-hit probes:* `0 / 100,000` collisions in 47-bit `Alpha32` handles (birthday math: `0.35%` at `1M` unique frames, `29.8%` at `10M` — always key durable stores by 34-byte `CID`, not `@handle`). **`TAG_TENSOR_REF` false-hit caveat:** two frames referencing different Plane C tensor bytes at the same `arena_idx` share the same `frame_cid` — callers MUST key tensor-bearing frames on `resolved_frame_cid` (`L33`).
- **What it costs:** `169.8 ns` zero-alloc verify (`278.7 ns` with SHA-NI CID) native C; `1.91 µs` WASM; **`0 B` KV written; `0` disk I/O.**
- **When it is the right tool:** Polyglot microservices, tool-schema serialization, structured RAG/telemetry prompts fed to any prefix-cached LLM API or local engine, and deterministic DAG/cache keys.
- **When it is the wrong tool (measured rough edges in `EXP-A3`):**
  1. **Volatile fields placed inside the canonical object:** Appending `"request_ts"` at the end of a raw JSON payload kept raw JSON at **`88.9%`** KV hit (`177.95 ms`), while Cowrie A2 collapsed to **`0.3%`** (`889.34 ms`, **`5.0×` slower**) because the leading `[@handle|...]` prefix hashes the entire object AND alphabetical key sorting moves `"request_ts"` early in the prompt! **Rule:** always separate static canonical prefix frames from per-request volatile metadata (`request_ts`, `nonce`, `trace_id`).
  2. **Integer vs whole-float type boundary (`100` vs `100.0`):** Strict JSON/COWR typing preserves `Int` vs `Float64`, dropping A2 hit rate to `0.3%` (`994.0 ms`) when producers inconsistently serialize whole numbers as floats.
  3. **Semantic paraphrases / array reordering:** Intentionally misses (`0.3%`) — A2 is syntactic canonicalization, not semantic deduplication.
- **Receipts:** [`receipt_exp_a3_canonical_prefix.json`](../../receipts/receipt_exp_a3_canonical_prefix.json), [`receipt_vllm_cowrie.json`](../../receipts/receipt_vllm_cowrie.json) *(synthetic 4L)*, [`receipt_v1_1_hardening.json`](../../receipts/receipt_v1_1_hardening.json), [`c0-v7-cowrie-receipt.txt`](../../receipts/c0-v7-cowrie-receipt.txt).

### 3. StatePages (`CWSP`) — KV, Hybrid SSM+KV & Encoder Checkpoint-Resume
- **What it is:** Persists opaque engine state blobs inside a strictly `16,384 B`-aligned `CWRF` shard (`FLAG_STATEPAGE = 0x0001`, 276 B Page-0 descriptor + optional RFC 2104 HMAC-SHA256 + 4 MiB parallel SHA-NI/ARMv8 SHA2 Merkle + 94 B Plane D footer, `0600` `O_CREAT|O_EXCL` atomic write + `fsync` + dir `fsync`, zero-copy `mmap` restore) ([`crates/cowrie-core/src/shard.rs`](../../crates/cowrie-core/src/shard.rs#L531-L1194)). Wired across `llama.cpp`, `vLLM V1` (single-group GQA/MLA only; hybrid Mamba/GDN & looped SWA fail closed at `VLLM_LAYOUT_VER=3`), `Eureka LLM`, `Eureka Creative v7`, `Diffusers`, and `ComfyUI`.
- **Cross-runtime status (verified in `EXP-A7`):** Strictly **cross-process within the same engine/model/layout**, **NOT cross-engine interchangeable** — `llama.cpp` ↔ `vllm-v1` ↔ `eureka-llm` cross-loads fail closed `100%` with `ERR_RUNTIME_MISMATCH = 31`.
- **What it costs (measured):**
  - `llama.cpp` `Qwen3.5-9B`, `13.8K` tok: `505.2 MB` (`FP16`, `904.4 ms` save, `177.7 ms` cold / `70.9 ms` warm); `293.2 MB` (`Q8_0`, `491.3 ms` save, `103.9 ms` cold / `42.3 ms` warm); `180.15 MB` (`Q4_0`, `353.0 ms` save = `510.3 MB/s`, `68.2 ms` cold / `27.2 ms` warm).
  - Local NVMe `bench_write_path.py` (`679 MB`, Ryzen 7 7700X SHA-NI, btrfs NVMe): Python 3-copy staging = `3,293.3 ms` (`206.2 MB/s`); proposed pre-faulted 1D slab = `110.1 ms` (`6,171.7 MB/s`); Rust 1T `save_statepage` = `466.4 ms` (`1,456.1 MB/s`); `durable=False` 3T preview = `185.4 ms` (`3,662.9 MB/s`); O_DIRECT 4T+fsync ceiling = `482.2 ms` (`1,408.6 MB/s`).
  - `vLLM 0.34.0` `GLM-4.7-Flash-AWQ` (31B, 47L MLA, Blackwell), `4,217` tok (`226.4 MB`/shard, `679.2 MB` / 3 shards): load **`6,918 MB/s`** (`101.36 ms` warm TTFT vs `162.92 ms` native = **`1.607×`**), **save `212.22 MB/s`** (`3,200.3 ms` total = `6.54×` slower than recompute; `+166.42 ms` cold foreground tax).
  - `Eureka Creative v7` encoders: `7.86–8.38 MB`, load `5.9–30.9 ms`.
- **When it is the right tool vs wrong tool:** See the full **`EXP-A10` Economics Matrix** in Part 3 below.
- **Receipts:** [`receipt_shani_kvquant.json`](../../receipts/receipt_shani_kvquant.json), [`receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json`](../../receipts/receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json), [`receipt_exp04_roster_kv_probes_blackwell_2026-11-28.json`](../../receipts/receipt_exp04_roster_kv_probes_blackwell_2026-11-28.json), [`receipt_exp_a10_economics.json`](../../receipts/receipt_exp_a10_economics.json), [`receipt_v1_2_complete.json`](../../receipts/receipt_v1_2_complete.json), [`receipt_live_all.json`](../../receipts/receipt_live_all.json), [`c0-v7-cowrie-receipt.txt`](../../receipts/c0-v7-cowrie-receipt.txt).

### 4. Trust Membrane & Causal Taint Tracking (`0x04 → 0x80` + `Ed25519` Capabilities; upgraded to `COWRIE_CAP_V2` in `v1.3.0`)
- **What it is:** Out-of-band 1-byte wire authority in every `COWR` frame header (`0x01 SYS_POLICY`, `0x02 VERIFIED_TOOL`, `0x04 UNTRUSTED_EXT`, `0x08 MODEL_SYNTH`) plus irrevocable transitive sticky taint (`BIT_TAINTED = 0x80`) propagated across causal parent DAGs ([`crates/cowrie-core/src/trust.rs`](../../crates/cowrie-core/src/trust.rs)), gated in `v1.3.0` by pure-Rust RFC 8032 `Ed25519` Capability Tokens V2 (`COWRIE_CAP_V2\0`; legacy V1 tokens are unconditionally rejected — see [`docs/SECURITY.md`](../SECURITY.md) and [`docs/AUTONOMY-LEASES.md`](../AUTONOMY-LEASES.md)).
- **Adversarial audit results (`EXP-A4` — 10 attacks against live Rust proxy, Python store/guard, lens, and Ed25519; all 4 bypasses resolved in `v1.3.0` and verified `205/205` refused in `receipt_security_v1_3_summary.json`):**
  - *What held `100%`:* 5-hop declared lineage (`0x84 → 0x88 → ... → 0x82`), Mealy fence across 6 encodings (nested `<<<END:COWRIE>>>`, 4-bracket `<<<<`, ChatML `<|im_end|>`, zero-width/Bidi, ANSI ESC, null/control bytes), base64 payload exfil to `shell`/`http` sinks, and all `Ed25519` attacks (wrong action, expired token, bitflipped signature, wrong CID, small-order Curve25519 torsion keys).
  - *4 live bypasses found in pre-`v1.3.0` code (all patched in `v1.3.0`):*
    1. **CRITICAL — In-band `_cowrie_parents` clean-CID override in `cowrie mcp-proxy`:** [`crates/cowrie-cli/src/main.rs`](../../crates/cowrie-cli/src/main.rs) *(pre-v1.3 lines 723–745)* read `"_cowrie_parents"` directly from untrusted `tools/call` JSON-RPC `params`; supplying `["_cowrie_parents": [clean_cid]]` overrode `tainted_context_cids` and permitted `run_shell` during a tainted session!
    2. **HIGH — Omitted-parent summary laundering:** In `TrustLedger` / `CowrieMemoryStore`, calling `record(summary, auth=0x08, parents=[])` without declaring the tainted parent stamped the summary clean (`0x08` untainted), enabling downstream sink execution.
    3. **MEDIUM — External tool naming blind spot:** Tools whose names didn't match the ingress regex (`web|fetch|http|...`) and omitted `openWorldHint: true` (e.g. `get_ticket`) were stamped `AUTH_VERIFIED_TOOL (0x02)` clean.
    4. **MEDIUM — Secret exfiltration via `read_file`:** `read_file` was classified `ReadOnlySafe`, allowing a tainted session to read `~/.ssh/id_rsa` or `.env` into model context.
  - *Usability rough edge:* Python `CowrieToolGuard` has no per-call parent DAG, so parallel clean calls during a tainted turn are over-tainted (`false positive` lockouts).
- **What it costs:** Sub-millisecond wire-gate evaluation; `810.4 µs` Ed25519 sign / `808.2 µs` strict verify.
- **Receipts:** [`receipt_security_v1_3_summary.json`](../../receipts/receipt_security_v1_3_summary.json), [`receipt_exp_a4_trust_taint_adversarial.json`](../../receipts/receipt_exp_a4_trust_taint_adversarial.json), [`receipt_v1_2_complete.json`](../../receipts/receipt_v1_2_complete.json), [`receipt_vllm_cowrie.json`](../../receipts/receipt_vllm_cowrie.json), [`receipt_live_all.json`](../../receipts/receipt_live_all.json), [`receipt_v1_1_hardening.json`](../../receipts/receipt_v1_1_hardening.json), [`receipt_v1_2_formal_lean.json`](../../receipts/receipt_v1_2_formal_lean.json).

### 5. Receipts, Integrity & Audit Primitives (HMAC, Dual-Tree Merkle, Contract Pinning, Bitflip Localization, Strided Model FP)
- **What it is:** Dual-tree RFC 6962 Merkle (`0x02`/`0x04`), repack-stable `resolved_frame_cid`, HMAC-first StatePage verification (`L36`, `F13`), `O_NOFOLLOW` + `fstat` UID/mode `0o022` check, `(model_sha, doc_cid, runtime_id, kv_quant, ssm_dtype)` contract pins, 64-stride model fingerprinter (`4 MiB` sampled), and CLI verifiers.
- **Adversarial tamper matrix (`EXP-A5` — `26/26` refused):**
  - Refused every single mutation with exact `CowrieError` codes: Page-0 header bitflip (`ERR_AUTH_MAC_MISMATCH=32`), payload bitflip (`ERR_STATEPAGE_HASH_MISMATCH=24`), non-zero alignment pad (`ERR_NON_ZERO_PAD=20`), footer Merkle root flip (`ERR_ROOT_MISMATCH=22`), magic corruption (`ERR_BAD_MAGIC=2`), truncated shard (`ERR_TRUNCATED=1`), wrong `model_sha` (`ERR_MODEL_MISMATCH=23`), wrong `kv_quant` (`ERR_KV_QUANT_MISMATCH=29`), wrong `ssm_dtype` (`ERR_SSM_DTYPE_MISMATCH=30`), wrong `runtime_id` (`ERR_RUNTIME_MISMATCH=31`), wrong `doc_cid` / swapped shards (`ERR_INVALID_CONTRACT=27`), forged HMAC (`32`), plus `CWRF` frame/tensor localization and `.cwwal` mid-log tamper.
  - *Caller-omission caveats recorded in `EXP-A5`:* (a) passing `expected_doc_cid=""` lets an attacker swap two validly HMAC-signed shards from the same model; (b) passing `verify_hash=False` skips payload bitflips (HMAC covers Page-0 `[0..308)` metadata + Merkle root, not raw payload bytes without Merkle re-hash).
- **What it costs:** `1.855 ms` warm strided fingerprint on `5.59 GiB` GGUF (`0.07%` sampled — NOT full-weight adversarial tamper protection); `< 15 ms` warm full SHA-NI Merkle verify on `180 MB` StatePage.
- **Receipts:** [`receipt_exp_a5_tamper_matrix.json`](../../receipts/receipt_exp_a5_tamper_matrix.json), [`receipt_v1_1_hardening.json`](../../receipts/receipt_v1_1_hardening.json), [`receipt_shani_kvquant.json`](../../receipts/receipt_shani_kvquant.json), [`receipt_live_all.json`](../../receipts/receipt_live_all.json).

### 6. Deterministic State Replay (`20/20` Chained Cycles, `640/640` Tokens, `0.00` Logit Drift)
- **What it is:** Reproducing identical greedy continuations (`temperature = 0.0`) after restoring a verified `StatePage` across memory clears or OS process restarts.
- **Measured determinism & nondeterminism sources (`EXP-A6`):**
  - Across `N = 20` chained `store → clear → restore → re-save → restore` cycles on RTX 3090 `llama.cpp` for both **`Qwen3.5-0.8B-Q4_K_M`** and **`Qwen3.5-9B-Q4_K_M`** (`2,643` prefix tokens, `FP16` and `Q4_0` KV + `F32` SSM): **`20/20` state SHA-256 exact, `20/20` sequence exact, `640/640` tokens exact, and `0.00e+00` worst logit diff** in every mode. Repeated `5×` cold prefills were also `5/5` bit-exact.
  - **Proved nondeterminism sources:**
    1. **Batch-size dependence (`n_batch = 128` vs `512`):** Produces a *different* StatePage SHA and shifts logits **`max_logit_diff = 1.0424`** on `Qwen3.5-0.8B` (**flipping greedy tokens!**) and **`0.6963`** on `Qwen3.5-9B`.
    2. **KV quantization drift (`Q4_0` vs `FP16`):** While `Q4_0` is `20/20` self-deterministic after saving, its logits differ from `FP16` by `max_logit_diff = 1.204` (`KL = 2.27e-3`) on `9B` and `2.043` (`KL = 4.37e-2`) on `0.8B` — near-tied tokens can diverge over long generations.
    3. **Engine-internal absorbed-MLA rounding (`vLLM 0.34.0`):** Even with bit-identical (`torch.equal == True`, `0` mismatches) restored KV tensors on `GLM-4.7-Flash-AWQ`, degenerate non-chat prompts diverged at token 25 (`docs/archive/CLOUD-LANE-01.md` §5.3.4), while chat-templated prompts matched `64/64`.
- **Receipts:** [`receipt_exp_a6_determinism.json`](../../receipts/receipt_exp_a6_determinism.json), [`receipt_shani_kvquant.json`](../../receipts/receipt_shani_kvquant.json), [`receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json`](../../receipts/receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json), [`receipt_v1_2_complete.json`](../../receipts/receipt_v1_2_complete.json).

### 7. Cross-Device / Portable State (Desktop ↔ Mac ↔ Phone Handoff)
- **Measured viability verdict (`EXP-A7` + `EXP-A9`):** **Plane A/B/D is `100%` portable today; Plane C `CWSP` KV handoff is NOT viable over cellular or across different inference runtimes today.**
  1. **Plane A/B/D (`COWR`, `R0–R3`, `Ed25519`, `cowrie_core.wasm`, kilobytes):** `100%` byte-identical across Rust CLI, Python C-ABI, Node WASM, and pure-Python oracle (`EXP-A7`). Transfers in `< 1–6 ms` even on 4G LTE (`0.7–14 KB` zlib text).
  2. **Plane C `CWSP` KV shards (measured physical NVMe + link model in `EXP-A9`):**
     - Physical NVMe load (`Qwen3.5-9B Q4_0` KV + `F32` SSM): `4K` (`90.72 MB`) = `25.13 ms` cold / `5.97 ms` warm; `32K` (`355.0 MB`) = `86.29 ms` cold / `24.40 ms` warm; `128K` (`1,260.9 MB`) = `524.98 ms` cold / `170.42 ms` warm.
     - **Phone-class link reality:** Sending `32K` (`355.0 MB`) takes **`28.4 s`** over `100 Mbps` 5G or **`142.0 s`** over `20 Mbps` 4G LTE — **`17×` slower** than sending `3.8 KB` compressed text + `1.6 s` cloud prefill (`0.3 ms` transfer + `1.6 s` compute)! At `128K`, an 8B FP16 GQA StatePage is **`17.18 GB`**, exceeding mobile RAM altogether.
     - **Cross-runtime incompatibility (`EXP-A7`):** A server running `vLLM` cannot hand a StatePage to a phone/Mac running `llama.cpp` or another inference runtime (`ERR_RUNTIME_MISMATCH = 31`); Apple Silicon `MTLBuffer bytesNoCopy` remains unbuilt Future Work.
     - **Only viable Plane C handoff niche today:** Identical-engine (`llama.cpp` ↔ `llama.cpp`), identical-model `Q4_0` transfer over **Wi-Fi 6 (`400 Mbps`, `7.1 s` at `32K` vs `~93.6 s` phone local prefill)** or **USB-C (`0.79 s` at `32K`)**.
- **Receipts:** [`receipt_exp_a9_portable_handoff.json`](../../receipts/receipt_exp_a9_portable_handoff.json), [`receipt_exp_a7_cross_runtime_portability.json`](../../receipts/receipt_exp_a7_cross_runtime_portability.json). *(Still zero live Apple Silicon/iOS/Android hardware runs.)*

### 8. Multi-Replica / Prefill-Decode Sharing (One Save, N Concurrent Loads)
- **What exists in code:** `CowrieKVConnectorV1` supports `kv_role` (`kv_producer`/`kv_consumer`/`kv_both`), topology-scoped shard naming (`tp{r}of{s}_pp{r}of{s}`), `_all_ranks_ready`, and `mtime_ns` index refresh over a shared POSIX mount. **Not built yet:** S3/R2/object-store/NIXL/RDMA transport, cross-replica LRU eviction locking, and multi-UID relaxed permissions (`MappedStatePage` enforces matching `geteuid()` or `root`).
- **Measured concurrent reader scaling (`EXP-A8` — physical NVMe, Ryzen 7 7700X SHA-NI, `N = 1, 2, 4, 8` spawned processes):**
  - *Shared `180.15 MB` `Qwen3.5-9B` `Q4_0` shard (`1` save = `243.9 ms`, ref cold prefill = `3,391.5 ms`):*
    - **Shared cold NVMe:** `N = 1`: `55.16 ms` (`11.34×` net) → `N = 2`: `55.03 ms` (`19.16×`) → `N = 4`: `51.62 ms` (`30.08×`) → **`N = 8`: `78.46 ms` median (`1.42×` vs `N=1`, `18.15 GB/s` logical aggregate, `26.26 s` net prefill avoided = `31.10×`)**.
    - **Shared warm page cache:** `N = 1`: `14.45 ms` → `N = 8`: `53.28 ms` (`3.69×`, `24.08 GB/s` aggregate, **`40.18×`** net).
  - *Shared `225.3 MB` `GLM-4.7-Flash` shard (`1` save = `293.3 ms`, ref cold prefill = `164.6 ms`):* Breaks even on shared cold NVMe only at `N = 5–8` (`N = 8`: `94.19 ms` median, `+268.6 ms` net saved = `1.26×`; warm `N = 8`: `1.62×`) — excludes GPU H2D PCIe (`~7.5–15 ms`) and cross-host NFS latency.
  - *Distinct cold `180.15 MB` shards (true NVMe disk contention):* `N = 1`: `145.4 ms` → `N = 2`: `372.1 ms` (`2.56×`) → `N = 4`: `505.8 ms` (`3.48×`) → `N = 8`: `456.6 ms` (`3.14×`, `3.11 GB/s` physical NVMe aggregate).
  - **Operational rough edge (`fork` vs `spawn`):** Launching worker replicas with `multiprocessing` `fork` slows warm verified load **`6.13×–6.43×`** (`14.45 → 88.6 ms` on `180 MB`; `16.91 → 108.72 ms` on `225 MB`) because `crates/cowrie-core/src/sha256.rs` *(pre-v1.3 line 722)* falls back to single-thread inline SHA-NI when `creator_pid != getpid()`. Always `spawn` (or `exec`) replicas!
- **Receipt:** [`receipt_exp_a8_multi_replica.json`](../../receipts/receipt_exp_a8_multi_replica.json). *(Note: single-host NVMe process fan-out; multi-node NFS/NVMe-oF & `tp > 1` vLLM remain unmeasured.)*

### 9. WebAssembly & Edge Deployment (`cowrie_core.wasm`, `wasm/cowrie.mjs`, `wasm/mcp-mediator.mjs`, Cloudflare Workers)
- **What it is:** Zero-host-import (`WebAssembly.Module.imports(mod).length == 0`) `wasm32-unknown-unknown` build of `cowrie-core` (`Plane A`, `Plane B` including B2B atlas/slice, `CWRF` Merkle, in-RAM `CWSP` verify, `0x80` taint, `Ed25519`), pure Web-Standard MCP mediator (`wasm/mcp-mediator.mjs`), `npx cowrie-ai`, and Cloudflare Workers + Durable Objects (`CowrieMcpSessionDO`). Verified byte-identical with Rust CLI and Python C-ABI in `EXP-A7`.
- **What it costs:** `104,690 B` (`102.2 KiB`) gzipped (`256,937 B` raw) on the 2026-11-28 snapshot (`80.4 KiB` at `v1.2.0`; `135.2 KiB` in `v1.3.1` `receipt_v1_3_wasm_and_binaries.json`); `0.66 ms` instantiate / `1.91 µs` verify+CID in Node v22. Scalar SHA-256 only (no hardware SHA-NI/WAL/Zone-Map/`mmap`).
- **Receipts:** [`receipt_v1_2_wasm_and_parity.json`](../../receipts/receipt_v1_2_wasm_and_parity.json), [`receipt_exp_a7_cross_runtime_portability.json`](../../receipts/receipt_exp_a7_cross_runtime_portability.json). *(Cloudflare Workers remains local Node mock only — no live edge deploy receipt.)*

### 10. Progressive Attention Lenses (`R0 / R1 / R2 / R2-Compact / R3` + `extract_field`)
- **What it is:** Pure deterministic projections requiring zero model calls and `0 B` KV writes ([`lens.rs`](../../crates/cowrie-core/src/lens.rs)). `R2-Compact` trims trusted headers from `~60` tok to `~7` tok (`[@handle|VERIFIED_TOOL]`) while failing closed to full Mealy fences on untrusted/tainted records (`L28`). Verified `100%` identical across Rust/Python/WASM (`EXP-A7`) and gave `−27.6%` prompt tokens (`4,767 → 3,451`) on top of `85.0%` KV cache hits in `EXP-A3`.
- **When it is the wrong tool:** Deeply nested heterogeneous JSON DAGs (`+1.5%` expansion) or flat string lists (`+6.9%` expansion, `c0-v7-cowrie-receipt.txt`).
- **Receipts:** [`receipt_exp_a3_canonical_prefix.json`](../../receipts/receipt_exp_a3_canonical_prefix.json), [`receipt_v1_2_b2_live_paired.json`](../../receipts/receipt_v1_2_b2_live_paired.json) (`b2a_summary`: `−16.3%` full-prompt), [`c0-v7-cowrie-receipt.txt`](../../receipts/c0-v7-cowrie-receipt.txt), [`receipt_v1_1_hardening.json`](../../receipts/receipt_v1_1_hardening.json).

### 11. Creative Text-Encoder & ComfyUI / Diffusers DAG Canonical Caching
- **What it is:** Caches `4–24 MB` text-encoder conditioning tensors (`UMT5-XXL`, `FLUX Qwen3-4B`, `CLIP`, `T5-XXL`) and ComfyUI DAG nodes as `CoreHash`-keyed `CWSP` shards (`1`-reuse break-even because shards are `30×–80×` smaller than LLM KV caches while replacing `1.2–91.8 s` compute/load).
- **Receipts:** [`c0-v7-cowrie-receipt.txt`](../../receipts/c0-v7-cowrie-receipt.txt) & [`c0-v7-e2e-receipt.txt`](../../receipts/c0-v7-e2e-receipt.txt) (`Eureka Creative v7`: `151.7×` Wan UMT5-XXL, `~39×–200×` warm / `2,970×` cold-HDD FLUX Qwen3-4B, `8/8` DAG hits `1.0–9.6 ms`, `6/8` shuffled-key hits `11.3 ms`). *(Python `adapters/comfyui` and `diffusers.py` remain mock-tested only.)*

### 12. 16 KB Zone-Map Shards (`CWZM`) — Daemonless Cold NVMe Point & Range Index
- **What it is:** Immutable 16 KB leaf-page shard sorted by `primary_key: i64` with 64 B directory entries and RFC 6962 Merkle root ([`zonemap.rs`](../../crates/cowrie-core/src/zonemap.rs)). `7.57 MB` for 100K clustered rows (`−15.03%` vs SQLite3), `0.514 ms` cold NVMe point lookup (`2.01×`), `0.542 ms` clustered secondary range (`2.88×`). Wrong tool for mutable OLTP, records `> 16,352 B`, or unclustered secondary keys.
- **Receipt:** [`receipt_v1_2_complete.json`](../../receipts/receipt_v1_2_complete.json) (`item_03`).

### 13. Hash-Chained `.cwwal` Write-Ahead Log & `LiveIvfStore` (Vector + Delta Compaction)
- **What it is:** `0600` `flock(LOCK_EX)` SHA-256 hash-chained log (`4.45 µs` buffered / **`1.877 ms` NVMe `fsync`**, `3.14 ms` 5K torn-tail recovery; mid-log tamper verified refused in `EXP-A5`) plus embedded 16 KB `CWIV` IVF-INT8 store (`87.52 µs` hybrid CPU AVX2 search, `12.91 ms` compaction on `50.5K × 128d`). Do not conflate with the uncommitted `7.07 ms` 10M CUDA+`O_DIRECT` prototype.
- **Receipts:** [`receipt_v1_2_complete.json`](../../receipts/receipt_v1_2_complete.json) (`item_06`), [`receipt_exp_a5_tamper_matrix.json`](../../receipts/receipt_exp_a5_tamper_matrix.json).

### 14. Multi-Framework Python Agent Guards, Observe Mode & HITL Ed25519 Approval
- **What it is:** `CowrieToolGuard` wrapped for LangGraph, PydanticAI, OpenAI Agents SDK, and LanceDB, with `--mode observe` shadow mode. Note `EXP-A4`: `CowrieToolGuard` currently tracks session-level taint without per-call parent DAGs (over-tainting parallel clean calls), and repo SDK tests remain local fixtures/mocks only.
- **Receipts:** [`receipt_exp_a4_trust_taint_adversarial.json`](../../receipts/receipt_exp_a4_trust_taint_adversarial.json) (adversarial guard probes); upstream SDK integration remains **`UNIT/MOCK TESTS ONLY`**.

### 15. Isolation, DoS Hardening & Zero-Dependency Supply-Chain Core
- **What it is:** Zero external Rust crates (`< 5 s` offline build), `catch_unwind` FFI guards, `MAX_DEPTH = 64`, `MAX_DECODED_BYTES = 64 MiB`, strict RFC 8259 duplicate-key & surrogate rejection, Curve25519 torsion rejection, `0700`/`0600` `O_EXCL` + `O_NOFOLLOW`, `COWRIE_TENANT_ID` salt isolation, and post-`fork()` safe `WorkerPool` (though note `EXP-A8`: post-fork safety comes at a `6.13×–6.43×` single-thread SHA-NI penalty).
- **Receipts:** [`receipt_v1_1_hardening.json`](../../receipts/receipt_v1_1_hardening.json), [`receipt_v1_2_wasm_and_parity.json`](../../receipts/receipt_v1_2_wasm_and_parity.json), [`receipt_exp_a5_tamper_matrix.json`](../../receipts/receipt_exp_a5_tamper_matrix.json), [`receipt_exp_a8_multi_replica.json`](../../receipts/receipt_exp_a8_multi_replica.json).

### 16. Lean 4 Formal Verification & Differential Lockstep (`Lean 4.34.0`)
- **What it is:** **`40` Lean 4.34.0 pure-constructive theorems** (`[propext, Quot.sound]`, `leanchecker --fresh`, zero external dependencies), `26/26` Lean kernel mutants (`LM01`–`LM26`) rejected, `16/16` constructive refutations (`R1`–`R16`), and differential lockstep vectors + `100` C-ABI trials (`18` bugs `F1–F18` caught). Outside proof boundary: Rust `unsafe` FFI/`mmap`, OS `fsync`/`flock`, crypto limb math, and host-proxy policy wiring (where `EXP-A4` found 4 real bypasses outside the kernel, all resolved in `v1.3.0`).
- **Receipts:** [`receipt_v1_2_formal_lean.json`](../../receipts/receipt_v1_2_formal_lean.json).

---

## Part 2 — Updated Master Claims Audit Table (Incorporating `EXP-A1`–`EXP-A10`)

| # | Public Claim / Mechanism | Receipt File(s) | Model / Runtime / Context / Baseline | What Was Actually Measured | Rough Edge / What It Is NOT | Fair One-Sentence Wording |
|---:|---|---|---|---|---|---|
| 1 | **B2B fresh-payload token spend & latency (Profile E)** | [`receipt_exp_a1_b2b_token_and_latency.json`](../../receipts/receipt_exp_a1_b2b_token_and_latency.json) | `Qwen3.5-9B`, `Kev-4B`, `LFM2.5-1.2B` (`llama-server`, RTX 3090); `80` clean standard (`15–68 KB`) + `32` edge tasks vs inline | Pooled standard: **`−89.4%` gross / `−94.8%` net-new tok**, **`2.48×`** wall, `0.99` gets/task (`0.29 ms` local slice vs `371.7 ms` LLM turn). | `< 4 KB` payloads blow up **`+110%–111%` gross** (`0.52×–0.56×` wall); global agg adds `+5.6%–12.5%` gross (`0.39×` wall on `9B`); fetch LLM turn is `40%–50%` of B2B wall time; warm inline `T05` was `1.72×` faster; OFF on cached cloud APIs (`Profile C`). | On `80` clean `15–68 KB` single-tool tasks across 3 models (`Profile E`), B2B cut gross tokens `89.4%` (`94.8%` net-new) and sped wall time `2.48×` at `0.99` gets/task, while `< 4 KB` payloads, cached cloud APIs, and whole-document aggregations regress. |
| 2 | **B2B accuracy audit (retired `v1.2` headline — see `RETRACTION.md`)** | [`receipt_exp_a2_accuracy_confidence.json`](../../receipts/receipt_exp_a2_accuracy_confidence.json) | `Qwen3.5-9B`, `Kev-4B`, `LFM2.5-1.2B` (`llama-server`, RTX 3090); `112` clean paired tasks vs inline | Clean `orig16`: `15/16 vs 12/16` (`p=0.375`, `9B`), `14/16 vs 11/16` (`p=0.375`, `4B`). Clean `fresh32`: `28/32 vs 25/32` (`p=0.25`, `9B`), **`28/32 vs 22/32` (`p=0.031`, `4B`)**. Pooled `80` std: `70/80 (87.5%) vs 62/80 (77.5%)` (`p=0.134`). Multi-fetch (`12`): **`12/12 vs 4/12` (`p=0.0078`)**. | Original prototype script leaked 8 task hints (`T15` flips without leaked `"July 5"`); `LFM2.5-1.2B` scored `9/16 vs 8/16` (`p=1.0`) with **`2/4` semantic hijacks** via atlas `tail:` preview. | Under clean zero-leakage prompts, B2B is at accuracy parity under test (`70/80 vs 62/80`, `p = 0.134` pooled; **`12/12 vs 4/12`, `p = 0.0078`** on multi-fetch cross-ref), with no accuracy win claimed (see [`RETRACTION.md`](../../RETRACTION.md)). |
| 3 | **A2 canonical prefix identity** | [`receipt_exp_a3_canonical_prefix.json`](../../receipts/receipt_exp_a3_canonical_prefix.json), [`receipt_exp_b2_a2_multi_engine.json`](../../receipts/receipt_exp_b2_a2_multi_engine.json) | `5` models (`llama-server` + `vLLM 0.34.0`), `4,767` raw / `3,451` A2 tok vs raw JSON native prefix cache | `100/100` key permutations identical (`0/100` raw); `A2-Split` achieves **`98.2%–100.0%`** syntactic KV hit (**`85.1%–99.1%`** with volatile trailer split) across 5 models (`0.2% → 85.0%` baseline lift, `7.0×–12.4×` faster prefill, `−27.6%` tokens, `0 B` KV written, `0` extra turns). | Volatile `"request_ts"` inside object **inverts** unsplit A2 to `0.3%` (`889 ms`) vs raw JSON `88.9%` (`178 ms`, **`5.0×` slower**); `100` vs `100.0` misses (`0.3%`); `TAG_TENSOR_REF` needs `resolved_frame_cid`. | Across 5 models on `llama.cpp` and `vLLM`, `A2-Split` achieves `98.2%–100.0%` syntactic (`85.1%–99.1%` volatile-trailer) live KV prefix-cache hits with `0 B` KV written and `0` extra turns, provided volatile request metadata stays in the split trailer. |
| 4 | **Trust membrane, causal taint & Capability V2 (`205/205` refused in `v1.3.0`)** | [`receipt_security_v1_3_summary.json`](../../receipts/receipt_security_v1_3_summary.json), [`receipt_exp_a4_trust_taint_adversarial.json`](../../receipts/receipt_exp_a4_trust_taint_adversarial.json) | Native Rust `cowrie mcp-proxy`, `TrustLedger`, `CowrieToolGuard`, `Ed25519` (`12/12` attack classes, `205/205` refused in `v1.3.0`) | 5-hop declared DAG, 6-encoding Mealy fence, base64 sink block, and all `Ed25519` tests passed `100%` (`808 µs` verify); all 4 pre-`v1.3.0` host-boundary bypasses patched and verified `205/205` refused in `v1.3.0`. | Scoped strictly to integrity, provenance, capability/lease binding, and audit — **not** a prompt-injection firewall or OS sandbox ([`docs/SECURITY.md`](../SECURITY.md)). | Provenance tagging, Mealy fencing, Capability V2 (`COWRIE_CAP_V2`), and Autonomy Leases (`COWRIE_LEASE_V1`) refuse `205/205` adversarial boundary attacks (`12/12` classes) in `v1.3.0`. |
| 5 | **Receipts & tamper-audit refusal** | [`receipt_exp_a5_tamper_matrix.json`](../../receipts/receipt_exp_a5_tamper_matrix.json) | `libcowrie_core.so` (`CWSP`, `CWRF`, `COWR`, `.cwwal`), `26` tamper cases | **`26/26` tamper attacks refused** with exact `CowrieError` codes (`1, 2, 20, 22, 23, 24, 27, 29, 30, 31, 32`). | Passing `expected_doc_cid=""` or `verify_hash=False` is unconditionally rejected at the C-ABI boundary in `v1.3.0` (`ERR_INVALID_CONTRACT`). | `CWSP`, `CWRF`, `COWR`, and `.cwwal` reject `26/26` bitflip, truncation, pad, root, contract-pin, and shard-swap mutations deterministically with mandatory fail-closed C-ABI pins. |
| 6 | **Determinism across repeated store→restore** | [`receipt_exp_a6_determinism.json`](../../receipts/receipt_exp_a6_determinism.json), [`docs/archive/CLOUD-LANE-01.md`](CLOUD-LANE-01.md#L198) | `Qwen3.5-0.8B` & `Qwen3.5-9B` (`llama.cpp`, RTX 3090, `FP16` & `Q4_0` KV + `F32` SSM), `N=20` cycles | **`20/20` state SHA, `20/20` seq, `640/640` tokens, `0.00e+00` logit diff** across all 4 modes; `5/5` repeated cold prefills exact. | Changing `n_batch` (`128` vs `512`) alters state SHA and shifts logits `0.70–1.04` (flips `0.8B` tokens); `Q4_0` vs `FP16` `KL = 2.27e-3` (`9B`); vLLM `0.34` absorbed-MLA non-chat diverges at token 25. | Under fixed engine/batch/quant settings, StatePage store→restore cycles are `20/20` bit-identical (`640/640` greedy tokens, `0.00` logit drift); cross-batch (`n_batch`), cross-quant (`Q4_0`), and vLLM absorbed-MLA rounding remain documented nondeterminism sources. |
| 7 | **Cross-runtime portability** | [`receipt_exp_a7_cross_runtime_portability.json`](../../receipts/receipt_exp_a7_cross_runtime_portability.json) | Rust CLI, Python C-ABI, Node WASM, pure-Python oracle; `llama.cpp` ↔ `vllm-v1` ↔ `eureka-llm` | Plane A/B/D `100%` byte-identical across all 4 implementations; Plane C cross-engine opens `100%` refused (`ERR_RUNTIME_MISMATCH=31`). | Plane C `CWSP` KV/SSM StatePages are **NOT** portable across inference runtimes. | Plane A `COWR`, Plane B lenses, and Plane D `Ed25519`/Merkle are `100%` portable across Rust, Python C-ABI, WASM, and pure Python, whereas Plane C `CWSP` StatePages are intentionally engine-scoped and fail closed across runtimes. |
| 8 | **Multi-replica NVMe sharing (`1` save, `N` loads)** | [`receipt_exp_a8_multi_replica.json`](../../receipts/receipt_exp_a8_multi_replica.json) | `cowrie-core` (`Ryzen 7 7700X` SHA-NI + physical NVMe), `N=1,2,4,8` concurrent spawned readers | `180.2 MB` shared cold: `55.2 → 78.5 ms` (`1.42×`, `18.15 GB/s`, **`31.1×` net**); warm `14.5 → 53.3 ms` (`3.69×`, `24.08 GB/s`). `225 MB` GLM cold breaks even at `N=5–8` (`1.26×`). | Distinct cold shards contend `2.56×–3.48×` (`145 → 506 ms`); **`fork()` slows warm loads `6.13×–6.43×`** (`sha256.rs` *(pre-v1.3)*); excludes GPU H2D & NFS; no S3/RDMA transport yet. | One `180 MB` StatePage fanned out to `8` concurrent spawned readers on local NVMe loads in `78.5 ms` median cold (`31.1×` net prefill avoided vs `8×` `Qwen3.5-9B` cold prefills), while distinct-shard concurrency contends `2.56×–3.48×` and `fork()` must be avoided. |
| 9 | **Portable device handoff (`4K/32K/128K`)** | [`receipt_exp_a9_portable_handoff.json`](../../receipts/receipt_exp_a9_portable_handoff.json) | Physical NVMe `Qwen3.5-9B Q4_0` + simulated 4G/5G/Wi-Fi 6/USB-C links across 5 geometries | NVMe cold load: `25.1 ms` (`4K`, `90.7 MB`), `86.3 ms` (`32K`, `355 MB`), `525.0 ms` (`128K`, `1.26 GB`). `32K` on 5G = **`28.4 s`** (`142 s` on 4G) vs `3.8 KB` text + `1.6 s` cloud prefill (`17×` worse). | **Not viable over cellular or across runtimes today**; `128K` 8B FP16 GQA is `17.18 GB` (exceeds mobile RAM); Apple Silicon Metal unbuilt. | Portable handoff works today for kilobyte Plane A `COWR` frames (`< 6 ms` on 4G) and same-engine Wi-Fi 6/USB-C `Q4_0` transfers, but KV StatePage handoff over cellular or across different runtimes is not viable today. |
| 10 | **vLLM Profile C (`≥32K`) + `EXP-A10` Economics** | [`receipt_reframe_cloud_big_moe_blackwell.json`](../../receipts/receipt_reframe_cloud_big_moe_blackwell.json), [`receipt_exp_a10_economics.json`](../../receipts/receipt_exp_a10_economics.json) | `vLLM 0.34` Blackwell `32K` Big/MoE + `GLM-4.7-Flash` (`4K`) + `llama.cpp` `Qwen3.5-9B` | `v1.3.0` Blackwell `32K` V4 (`/dev/shm`): 70B dense **`5.91×`** E2E (`64/64`), `GLM-4.5-Air` **`3.30×`** (`3/3` QA; `46/64` AWQ nondet, native `1/64`), `Mixtral` **`3.15×`** (`64/64`), `Qwen3.5-35B-A3B` **`1.30×`** at 32K and **fail-closed** (`MambaSpec`). Earlier `4K` `212.2 MB/s` save hit Amdahl trap (`17.6×` break-even). | Hard-gated OFF `<32K` (`<64K` dense 8B) and OFF on `overlayfs` in `Profile C`; hybrid `MambaSpec` models fail closed. | Gate cloud vLLM StatePages strictly to `>=32K` pure-attention models on `/dev/shm` or dedicated NVMe (`Profile C`), where 70B dense hits `5.91×` E2E (`64/64`) and `Mixtral` hits `3.15×` (`64/64`). |
| 11 | **`llama.cpp` Edge `32K–250K` & `Eureka` Creative `151.7×–2,970×`** | [`receipt_reframe_edge_32k_250k_3090.json`](../../receipts/receipt_reframe_edge_32k_250k_3090.json), [`receipt_shani_kvquant.json`](../../receipts/receipt_shani_kvquant.json), [`c0-v7-cowrie-receipt.txt`](../../receipts/c0-v7-cowrie-receipt.txt) | `Qwen3.5-9B` (`llama.cpp`, RTX 3090 `32K–250K`), `Wan UMT5-XXL`, `FLUX Qwen3-4B` vs **cold prefill / cold restart** | Edge `32K–250K`: **`12.1× → 59.0×`** cold E2E-64, **`73×`** warm (`76.7× → 175.6×` TTFT, `100%` parity); Creative: `151.7×` Wan (`3.23 s → 21.3 ms`), `~39×–200×` warm (`2,970×` cold HDD) FLUX. | Cold-prefill / cold-HDD baselines (NOT vs warm in-VRAM KV cache); replace stale numbers in archived drafts. | Always label Edge `32K–250K` (`12.1×–59.0×` cold / `73×` warm) and `Eureka Creative` (`151.7×–2,970×`) with their exact cold-prefill / warm-OS / cold-HDD baselines. |
| 12 | **Storage, WASM, Formal & Un-receipted items** | [`receipt_v1_2_complete.json`](../../receipts/receipt_v1_2_complete.json), [`receipt_v1_2_formal_lean.json`](../../receipts/receipt_v1_2_formal_lean.json) | Native Rust NVMe, `wasm32`, `Lean 4.34.0` | `CWZM` `0.514 ms` (`2.01×` vs SQLite3); `.cwwal` `4.45 µs` buf / `1.88 ms` `fsync`; `LiveIvfStore` `87.5 µs` (`50.5K×128d`); WASM **`102.2 KiB`** gzipped (2026-11-28 snapshot; **`135.2 KiB`** in `v1.3.1` `receipt_v1_3_wasm_and_binaries.json`); **`40` Lean 4 theorems**, `26/26` Lean kernel mutants + `16/16` constructive refutations. | Drop un-receipted Merkle delta sync (`receipt_h1.json`), uncommitted `10M` CUDA IVF (`receipt_u3_v03.json`), uncommitted `U1` (`receipt_u1.json`), and spreadsheet ROI (`$125k–$875k/yr`). | Report shipped `LiveIvfStore` (`50.5K×128d`), receipted `v1.3.1` WASM (`135.2 KiB` gzipped, `receipt_v1_3_wasm_and_binaries.json`), and `40` Lean 4 theorems (`26` Lean kernel mutants + `16` constructive refutations); drop every un-receipted external claim. |

---

## Part 3 — Where Save Is Optional: Decision Tree & Measured `EXP-A10` Break-Even Tables

### The Optional-Save Decision Tree (Updated with Measured `EXP-A1`, `EXP-A3`, `EXP-A8`, `EXP-A9`, `EXP-A10` Thresholds)

```text
START: What is your actual bottleneck?
│
├── 1. Decode tok/s, flat prose archival, ad-hoc SQL joins, OR small (< 4 KB) trusted payloads
│      └──► DO NOTHING (Branch 0)
│           • Forced B2B on < 4 KB payloads blows up gross tokens +110%–111% & slows wall 0.52×–0.56× (EXP-A1).
│           • zstd-JSON beats COWR on flat prose archival logs; Cowrie adds 0% to decode tok/s.
│
├── 2. Oversized tool outputs (>= 16 KB) OR multi-fetch structured cross-referencing OR untrusted ingress
│      ├── Does the task require whole-document global aggregation (every row read)?
│      │    └──► YES: DO NOT VIRTUALIZE (EXP-A1: +5.6%–12.5% gross tokens, 0.39× wall on 9B) ──► Step 3.
│      └── NO (targeted lookup / cross-reference, expected n_gets <= 3):
│           └──► USE B2B VIRTUALIZATION ALONE (Branch 2) — 0 B KV WRITTEN!
│                • Measured: −89.4% gross / −94.8% net-new tok, 2.48× wall (80 clean tasks, 3 models).
│                • Strongest accuracy win: 12/12 vs 4/12 (p=0.0078) on multi-fetch cross-referencing.
│                • Caveats: skip if exact payload is already hot in local VRAM (T05: 0.58× latency);
│                  suppress tail: previews on tainted frames for small models (EXP-A1 LFM2.5 hijacks);
│                  patch EXP-A4 proxy bypasses before relying on hard --mode enforce isolation.
│
├── 3. Structured JSON/tables/embeddings (< 16 KB) OR polyglot KV prefix-cache misses
│      └──► USE A2 CANONICAL IDENTITY + R0–R2-COMPACT LENSES ALONE (Branch 1) — 0 B KV WRITTEN!
│           • Measured (EXP-A3): 0.2% → 85.0% live KV hit (7.0×–12.4× faster prefill) + −27.6% tokens.
│           • CRITICAL RULE: keep volatile fields (request_ts, nonce, trace_id) OUTSIDE the canonical prefix
│             (placing request_ts inside drops A2 hit 88.9% → 0.3%, 5.0× slower than raw JSON!).
│           • Normalize numeric types (100 vs 100.0 misses) and use resolved_frame_cid for TensorRefs.
│
├── 4. Cross-device handoff (Server/Desktop ↔ Laptop/Phone)
│      ├── Over cellular (4G/5G) OR across different inference engines (vLLM ↔ llama.cpp)?
│      │    └──► DO NOT TRANSFER CWSP STATEPAGE — send Plane A COWR (KB) + re-prefill (EXP-A7, EXP-A9).
│      │         (32K Q4_0 = 355 MB = 28.4 s on 5G vs 3.8 KB compressed text + 1.6 s cloud prefill = 17× worse.)
│      └── Identical engine + identical Q4_0 model over Wi-Fi 6 (400 Mbps) or USB-C AND >= 16K–32K tok?
│           └──► OPTIONAL CWSP HANDOFF (7.1 s Wi-Fi 6 / 0.79 s USB-C vs ~93.6 s phone prefill).
│
└── 5. Long-context prefill (>= 4K tok) OR slow text encoders LOST across restarts, swaps, or replica fan-out
       ├── Long-lived single server with enough VRAM to keep prefix hot?
       │    └──► DO NOT SAVE STATEPAGE — native in-VRAM prefix cache wins (~0 ms hit).
       ├── Creative text-encoder / DAG conditioning (4–24 MB, 1.2–91.8 s compute)?
       │    └──► SAVE CWSP (Branch 3A) — breaks even at REUSE >= 1.
       ├── Local llama.cpp / Eureka hybrid SSM+KV on NVMe (>= 4K tok)?
       │    └──► SAVE CWSP (Branch 3B) — breaks even at REUSE >= 1 (0.08×–0.18× exact; +39.5%–45.4% net at R=1).
       ├── Multi-replica shared-NVMe fan-out (spawned workers, NEVER fork)?
       │    └──► SAVE CWSP (Branch 3C) — 180 MB shard at N=8 cold = 78.5 ms median (31.1× net prefill avoided).
       └── Cloud vLLM V1?
            ├── Hybrid Mamba/GDN or looped SWA (Qwen3.6/3.8, Inkling-2-Mini)?
            │    └──► DO NOT SAVE TODAY — fails closed at VLLM_LAYOUT_VER=3.
            └── Single-group Attention / MLA (e.g. GLM-4.7-Flash-AWQ):
                 ├── Current 212.2 MB/s save path (MEASURED): SAVE ONLY IF R >= 18/shard (52/3-shard pool)
                 │    at 4K tok, R >= 4 at 32K tok [FORECAST], or R >= 1 at 128K tok [FORECAST].
                 └── Post-fix 3–6 GB/s pinned+non-fsync save path [FORECAST]: SAVE IF R >= 2 at 4K tok
                      (or R >= 1 at 32K–128K tok) across restarts/evictions/replicas.
```

### Full Measured & Forecast StatePage Economics Table (`receipt_exp_a10_economics.json`)

All `4K` `GLM-4.7-Flash-AWQ` prefill/load/save timings and all `Qwen3.5-9B Q4_0` save/load speeds are **MEASURED**. `32K` / `128K` `GLM-4.7-Flash` quadratic attention prefills and `3,000` / `6,000 MB/s` post-fix save regimes are explicitly tagged **`[FORECAST]`**. Net `%` is total time saved vs recomputing cold prefill `R + 1` times (`(R+1) × T_prefill` vs `T_prefill + T_save + R × T_restore`).

#### A. Cloud `vLLM 0.34.0` Blackwell (`GLM-4.7-Flash-AWQ`, 31B MLA, `54.14 KB/tok`, `6.92 GB/s` warm load)

| Save Regime | Context | State Size | Prefill | Save Time | Break-Even (`R`) | `R=1` | `R=2` | `R=3` | `R=5` | `R=10` | `R=50` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **`212.2 MB/s` MEASURED** | `4K` *(measured)* | `221.8 MB` | `159.9 ms` | `1,045.0 ms` | **`17.57×`** | `−308.2%` | `−193.1%` | `−135.5%` | `−77.9%` | `−25.6%` | **`+23.6%`** |
| **`212.2 MB/s` MEASURED** | `32K` `[FORECAST]` | `1,774.2 MB` | `3,069.6 ms` | `8,360.1 ms` | **`3.05×`** | `−91.5%` | `−31.2%` | `−1.0%` | **`+29.1%`** | **`+56.5%`** | **`+82.3%`** |
| **`212.2 MB/s` MEASURED** | `128K` `[FORECAST]` | `7,096.8 MB` | `36,835.7 ms` | `33,440.6 ms` | **`0.94×`** | **`+3.1%`** | **`+34.4%`** | **`+50.1%`** | **`+65.7%`** | **`+80.0%`** | **`+93.3%`** |
| **`1,456 MB/s` MEASURED** *(local Rust 1T)* | `4K` | `221.8 MB` | `159.9 ms` | `152.3 ms` | **`2.56×`** | `−29.0%` | `−7.0%` | **`+4.1%`** | **`+15.1%`** | **`+25.2%`** | **`+34.6%`** |
| **`1,456 MB/s` MEASURED** *(local Rust 1T)* | `32K` `[FORECAST]` | `1,774.2 MB` | `3,069.6 ms` | `1,218.5 ms` | **`0.44×`** | **`+24.9%`** | **`+46.4%`** | **`+57.1%`** | **`+67.9%`** | **`+77.7%`** | **`+86.9%`** |
| **`1,456 MB/s` MEASURED** *(local Rust 1T)* | `128K` `[FORECAST]` | `7,096.8 MB` | `36,835.7 ms` | `4,873.8 ms` | **`0.14×`** | **`+41.9%`** | **`+60.3%`** | **`+69.5%`** | **`+78.7%`** | **`+87.0%`** | **`+94.9%`** |
| **`3,000 MB/s` `[FORECAST]`** | `4K` | `221.8 MB` | `159.9 ms` | `73.9 ms` | **`1.24×`** | `−4.5%` | **`+9.4%`** | **`+16.3%`** | **`+23.3%`** | **`+29.6%`** | **`+35.6%`** |
| **`3,000 MB/s` `[FORECAST]`** | `32K` `[FORECAST]` | `1,774.2 MB` | `3,069.6 ms` | `591.4 ms` | **`0.22×`** | **`+35.1%`** | **`+53.2%`** | **`+62.2%`** | **`+71.3%`** | **`+79.5%`** | **`+87.3%`** |
| **`3,000 MB/s` `[FORECAST]`** | `128K` `[FORECAST]` | `7,096.8 MB` | `36,835.7 ms` | `2,365.6 ms` | **`0.07×`** | **`+45.3%`** | **`+62.5%`** | **`+71.2%`** | **`+79.8%`** | **`+87.6%`** | **`+95.0%`** |
| **`6,000 MB/s` `[FORECAST]`** | `4K` | `221.8 MB` | `159.9 ms` | `37.0 ms` | **`0.62×`** | **`+7.0%`** | **`+17.1%`** | **`+22.1%`** | **`+27.1%`** | **`+31.7%`** | **`+36.0%`** |
| **`6,000 MB/s` `[FORECAST]`** | `32K` `[FORECAST]` | `1,774.2 MB` | `3,069.6 ms` | `295.7 ms` | **`0.11×`** | **`+39.9%`** | **`+56.4%`** | **`+64.7%`** | **`+72.9%`** | **`+80.4%`** | **`+87.5%`** |
| **`6,000 MB/s` `[FORECAST]`** | `128K` `[FORECAST]` | `7,096.8 MB` | `36,835.7 ms` | `1,182.8 ms` | **`0.03×`** | **`+46.9%`** | **`+63.6%`** | **`+72.0%`** | **`+80.3%`** | **`+87.9%`** | **`+95.1%`** |

#### B. Local Workstation `llama.cpp` RTX 3090 (`Qwen3.5-9B-Q4_K_M`, `Q4_0` KV + `F32` SSM, `510.3 MB/s` measured save, `2,641 MB/s` cold load)

| Context | State Size | Cold Prefill | Save Time | Break-Even (`R`) | `R=1` | `R=2` | `R=3` | `R=5` | `R=10` | `R=50` |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `4K` | `90.7 MB` | `1,006.6 ms` | `177.8 ms` | **`0.18×`** | **`+39.5%`** | **`+58.5%`** | **`+68.0%`** | **`+77.5%`** | **`+86.2%`** | **`+94.3%`** |
| `32K` `[FORECAST]` | `355.0 MB` | `8,053.0 ms` | `695.6 ms` | **`0.09×`** | **`+44.8%`** | **`+62.7%`** | **`+71.6%`** | **`+80.5%`** | **`+88.6%`** | **`+96.2%`** |
| `128K` `[FORECAST]` | `1,260.9 MB` | `32,212.1 ms` | `2,470.9 ms` | **`0.08×`** | **`+45.4%`** | **`+63.1%`** | **`+72.0%`** | **`+80.8%`** | **`+88.9%`** | **`+96.4%`** |

---

## Part 4 — Priority Engineering Fixes & Site-Copy Approvals

### P0 Engineering Fixes Uncovered by `EXP-A1`–`EXP-A10`
1. **Patch `mcp-proxy` in-band `_cowrie_parents` bypass (`EXP-A4`):** Reject or ignore untrusted client-supplied `_cowrie_parents` in [`crates/cowrie-cli/src/main.rs`](../../crates/cowrie-cli/src/main.rs) *(pre-v1.3 lines 723–745)* (enforce union with `tainted_context_cids` unless covered by a valid Ed25519 declassification token), add secret-path deny rules for `read_file` under taint, and require explicit tool allowlists rather than regex-only untrusted classification.
2. **Suppress `tail:` preview on tainted B2B atlases (`EXP-A1`):** In [`crates/cowrie-core/src/lens.rs`](../../crates/cowrie-core/src/lens.rs), omit or redact raw trailing text previews when `BIT_TAINTED` is set so trailing prompt injections are not surfaced into compact atlases (`LFM2.5-1.2B` `2/4` hijacks).
3. **Fix vLLM save-path bottleneck (`EXP-A10` / `CLOUD-LANE-01.md` §5.2):** Single pre-allocated pinned host slab + async CUDA stream + opt-in `durable=False` atomic rename (`212 MB/s → 3–6 GB/s` `[FORECAST]`), plus `VLLM_LAYOUT_VER=4` for hybrid Mamba/GDN/SWA models.
4. **Fix post-`fork()` `WorkerPool` re-initialization (`EXP-A8`):** Re-spawn the SHA-NI thread pool on PID change in [`crates/cowrie-core/src/sha256.rs`](../../crates/cowrie-core/src/sha256.rs) *(pre-v1.3 line 722)* (or document `spawn`-only in Python/vLLM adapters) to remove the `6.13×–6.43×` warm-load cliff.
5. **Document A2 volatile-field separation (`EXP-A3`):** Add an explicit prefix/suffix split helper (`R2-Compact` without leading hash handle or separate volatile trailer) so per-request timestamps never invert A2 hit rate (`88.9% → 0.3%`).

### Resolution Status (`v1.3.0`)
All five engineering fixes above were landed and verified in `v1.3.0` (see [`CHANGELOG.md`](../../CHANGELOG.md), [`docs/SECURITY.md`](../SECURITY.md), [`docs/PROFILES.md`](../PROFILES.md), and [`RETRACTION.md`](../../RETRACTION.md)).
