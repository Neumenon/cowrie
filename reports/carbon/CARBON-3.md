# CARBON-3 — Economics Critic: Is There a Real Business at 212 MB/s — or 3.7 GB/s?

## Verdict

**FATAL**

At measured `212.22 MB/s`, Plane C (`CWSP`) is strictly value-destroying for cloud inference, and even if **F1** hits its unverified `3–6 GB/s` target, real Blackwell end-to-end latency drops only `1.009×` (`−21.83 ms`), collapsing modeled GPU savings by more than an order of magnitude. Meanwhile, the proposed **B2B** commercial wedge suffers `3.2×–3.9×` output-token inflation at `5×` frontier API output pricing, turns cost-negative against prompt-cached inline contexts, and lacks any defensible monetization moat as an Apache-2.0 zero-dependency proxy/format.

---

## Strongest Objection

**Cowrie confuses microbenchmark token/TTFT percentages with capturable customer dollars.** Its two commercial pillars fail from opposite ends of real unit economics: Plane C only accelerates the tiny fraction of requests that both spill/restart out of GPU HBM and are prefill-dominated (measured `0.86%` E2E gain on Blackwell `GLM-4.7-Flash-AWQ`), while Plane B (`B2B`) trades cheap, cacheable input tokens (`$0.10–$2.00/MTok`) for `5×`-priced output tokens (`$10.00/MTok`) and serial `371.7–624.5 ms` LLM turns — all packaged in an Apache-2.0 library whose highest-value ideas are already shipped free by upstream runtimes (`vLLM`, `LMCache`, `NVIDIA NIXL`) and MCP clients.

---

## Exact Number(s) or Assumption(s) Attacked

1. **Plane C post-fix viability (`reports/NEXT-LEVEL-DRAFT.md` F1 & §3.2; `receipts/receipt_exp_a10_economics.json`):** Claims local `durable=False` preview (`182.20 ms` / `3,727.8 MB/s` I/O+Merkle + `75.97–110.1 ms` slab gather) unlocks `[FORECAST]` `3–6 GB/s` datacenter saves and `0.62×–1.24×` 4K break-even, implicitly rescuing cloud KV offload economics (`docs/ECONOMIC-IMPACT-AND-OUTREACH.md` models `$50.5k–$162.2k/yr` neocloud and `$129.7k–$417.2k/yr` hyperscaler savings per `8×H100` node at `$3.50` / `$9.00/GPU-hr`, range `$1.79–$12.29/hr`).
2. **Blackwell paired A/B E2E reality (`receipts/receipt_exp04_rtx_pro_6000_blackwell_glm47_awq_2026-11-28.json`):** While post-restart `warm_ttft_ms` fell `162.92 → 101.36 ms` (`−61.56 ms`, `1.607×`), **`warm_decode_e2e_ms` (64 output tokens) fell only `2,526.85 → 2,505.02 ms` (`−21.83 ms`, `1.009×`)** and `new_suffix_warm_e2e_ms` fell `−3.72 ms` (`1.001×`), while `warm_decode_only_tokens_per_s` regressed `26.65 → 26.21 tok/s` (`0.983×`).
3. **B2B as "primary commercial wedge" (`reports/NEXT-LEVEL-DRAFT.md` §3.1; `receipts/receipt_exp_a1_b2b_token_and_latency.json`; `docs/USES-DEEP-DIVE.md`):** Claims `−89.4%` gross / `−94.8%` net-new tokens drives immediate commercial spend compression on `$2/$10` frontier APIs (`0.05×–0.10×` cached reads, `1.25×` cache writes; `docs/ECONOMIC-IMPACT-AND-OUTREACH.md`) and supports "MCP gateway SaaS vs on-prem Rust binary vs enterprise plugin license."

---

## Detailed Stress-Test

### 1. Plane C at `212.22 MB/s` Has Zero Cloud Buyers — and `3.73 GB/s` Still Fails Real GPU P&L
At measured `212.22 MB/s` (`3,200.3 ms` for `679.18 MB`), saving is `6.54×` slower than Blackwell recompute (`489.6 ms`), loses `−308.2%` (`−985.6 ms`) at `R=1` (4K), requires `17.57` reuses/shard (`51.99` single-prompt restores across 3 shards; `8.18` linear asymptotic floor), and fails closed on `3/4` frontier models (`receipt_exp04_*`, `receipt_exp_a10_economics.json`). Even on faster local NVMe (`767.9 MB/s`), `225.3 MB` GLM-4.7 multi-replica fan-out still loses net time at `N=1` (`0.46×`), `N=2` (`0.75×`), and `N=4` (`0.99×`), barely clearing break-even at `N=8` (`1.26×`) before GPU H2D and NFS overhead (`receipt_exp_a8_multi_replica.json`).

Now assume **F1** ships. First, `3.73 GB/s` is an uncommitted CPU-only `durable=False` page-cache microbenchmark (`NEXT-LEVEL-DRAFT.md` F1): adding its own `75.97–110.1 ms` slab gather sequentially to `182.20–185.4 ms` I/O+Merkle yields `258.2–295.5 ms` for `679.18 MB` = **`2.30–2.63 GB/s`** *(arithmetic derivation)* before real PCIe D2H transfers; physical `O_DIRECT` 4T topped out at `1,408.6 MB/s` (`receipt_exp_a10_economics.json`), and sustained post-SLC consumer NVMe falls to `~300 MB/s` (NF6). Second, even at `[FORECAST]` `3,000 MB/s`, 4K still loses `−4.5%` at `R=1` (`R*=1.24`). Third, plug the real Blackwell E2E delta (`−21.83 ms / 2,526.85 ms = 0.864%`, `1.009×`) into the documented `8×H100` node cost (`$245.3k/yr` neocloud / `$630.7k/yr` hyperscaler): even if **100%** of fleet requests were cross-restart hits with zero save overhead, maximum theoretical savings are **`$2,119/yr` neocloud / `$5,449/yr` hyperscaler per 8-GPU node** *(arithmetic derivation)* — `24×–77×` below `ECONOMIC-IMPACT-AND-OUTREACH.md`'s `$50.5k–$162.2k/yr` neocloud (`$129.7k–$417.2k/yr` hyperscaler) claims. Because Blackwell's `63.3 GiB` KV headroom (`receipt_exp04_*`) holds `~300` `4K` (`221.8 MB`) or `~38` `32K` (`1,774.2 MB`) prefixes directly in free HBM (`~0 ms`, NF3), Plane C only touches the evicted/restarted tail — far too small to fund a standalone enterprise connector business.

### 2. B2B Token Percentages Collapse Under Real `$2/$10` API Pricing (`5×` Output & `0.05×` Cached Reads)
Headline token cuts ignore asymmetric API billing (`$2.00` input, `$0.10` cached read, `$2.50` cache write, **`$10.00` output**; `docs/ECONOMIC-IMPACT-AND-OUTREACH.md`). Extra `cowrie_get` turns inflate output tokens `3.24×` in historical `orig16` (`324 → 1,050`, `receipt_v1_2_b2_live_paired.json`) and `3.90×` in clean `orig16` (`1,262` = `12,863 − 11,601`, `receipt_exp_a1_b2b_token_and_latency.json`). Exact dollar arithmetic *(arithmetic derivations on committed token counts)*:
- **Clean `orig16` (`Qwen3.5-9B`):** B2B (`11,002` cached, `11,601` uncached, `1,262` output) costs **`$0.0369`** (`$0.0427` at `1.25×` write), with `5×`-priced output tokens absorbing **`34.2%`** of spend. Against `90%`-cached inline coding traffic (`M(0.90) = 0.17×` = `$0.34/MTok`, `ECONOMIC-IMPACT-AND-OUTREACH.md`; historical `orig16` split `218,569` in / `324` out = `$0.0776`), dollar savings shrink from `−94.1%` net tokens to **`44.9%–52.4%`**. Against `100%`-cached multi-turn inline prefixes (`$0.10/MTok` = `$0.0251`), B2B is **`+47.1%` to `+70.2%` MORE expensive**.
- **Pooled 80 standard tasks (`receipt_exp_a1_*`):** B2B emits `5,608` output tokens (`62,430 − 56,822`), costing `$0.0561` out of `$0.1762` total (`31.8%` output share) while burning `371.7 ms/get` (`624.5 ms/get` on `9B`, `36.7%–50.2%` of B2B wall time).
- **Edge regimes (`receipt_exp_a1_*`, `receipt_exp_a2_*`):** On `32` pooled edge tasks (`1.02×` wall, `574.3 ms/get`), B2B's `3,616` output tokens (`25,756 − 22,140`) consume **`43.2%`** of its `$0.0837` bill (`$0.0948` w/ `1.25×` write), exceeding the `90%`-cached inline input floor (`205,945` tok @ `$0.34/MTok` = `$0.0700`) by **`+19.6%` to `+35.4%`**. On `edge_untrusted_global_agg` (`9B`), B2B costs `$0.0142–$0.0161` vs `$0.0147` uncached inline input floor (`7,339` tok @ `$2/MTok`; `0.39×` wall, `0/4` accuracy) despite claiming `40.5%` net-new token reduction; `<4 KB` payloads blow up `+110.1%–111.2%` tokens and slow wall `0.52×–0.56×`.

### 3. Zero Value-Capture Moat Under Apache-2.0 and Free Incumbents
`Cowrie v1.2` is Apache-2.0 (`docs/ai-data-format.draft.md`). Every layer in the `$669.3k/yr` reference enterprise rollup (`ECONOMIC-IMPACT-AND-OUTREACH.md`) faces free native substitution or broken prerequisites:
- **A2** inverts `5.0×` slower (`88.9% → 0.3%` hit) on a single `"request_ts"` (`receipt_exp_a3_*`) and requires schema discipline that teams solve natively with canonical JSON serializers.
- **B2B** virtualization (preview + `grep`/slice handle) is trivial for coding agents, MCP clients, and frontier APIs to bundle natively at `$0` — without adding a third-party proxy hop or risking `EXP-A4`'s 4 host-boundary bypasses.
- **Plane C** faces continuous upstream vLLM V1 churn (`0.15 → 0.34 → 0.35`, F2) against free native HBM caching, `LMCache`, `Mooncake`, and `NVIDIA Dynamo/NIXL`.
- **L4 (`CWIV`) & L5 (`Trust`)** cannot carry enterprise ACV today: `10M` CUDA IVF is an unshipped missing-receipt prototype (`USES-DEEP-DIVE.md`), and Trust Membrane requires host-enforced lineage (NF7).

---

## What Would Change My Mind

1. **Live post-F1/F2 GPU E2E receipt:** A committed `vLLM 0.35+` Blackwell/H100 paired A/B receipt at `>=32K` context (with realistic `>=128`-token decode and hybrid `Qwen3.6/3.8` or `Inkling-2-Mini`) demonstrating sustained `>=3.0 GB/s` GPU-to-NVMe writes (`O_DIRECT` or sustained-load verified, not single-shot page cache) and `>=20%` **end-to-end** GPU-hour reduction on an actual eviction/autoscaling workload — after subtracting `1–4 GiB` pinned RAM and enterprise NVMe TCO.
2. **Real-billing B2B multi-turn proof:** A paired benchmark on a live frontier `$2/$10` API (with real prompt caching enabled across `>=5`-turn agent trajectories, not single-shot local `llama-server`) showing `>=35%` net **dollar** reduction (including `5×` output tokens and `1.25×` cache writes) without regressing E2E wall latency or task accuracy.
3. **Defensible paid control plane:** A concrete monetization wedge that free Apache-2.0 libraries, MCP clients, and `LMCache`/vLLM cannot trivially replicate (e.g., paid compliance/audit SaaS with host-enforced multi-tenant policy governance after closing all `EXP-A4` seams and validating willingness-to-pay with real design partners).
