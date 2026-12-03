# Public Claims Retraction & Correction Record

**Date:** 2026-11-30  
**Scope:** Earlier `v1.2.0` README, roadmap, and site copy published on 2026-11-27 / 2026-11-28 (pre-`v1.3.0` reframe)  
**Repository:** `OmenWorks/cowrie`

This file places Cowrie's own falsification and security-scope corrections in the public repository record alongside the benchmark receipts that produced them.

---

## 1. Retracted Headline Claims

### A. Retracted: "`16/16` vs `11/16` accuracy lift" and "`0` hijacks" for MCP virtualization (`B2-b`)
- **What was previously claimed:** `cowrie mcp-proxy --virtualize` + `R2-Compact` achieved `16/16` vs `11/16` inline (+5 Context-Rot wins, `0` hijacks) and `3.27×` E2E speedup as a general headline.
- **Why it is retracted:**
  - The `16/16` vs `11/16` figure came from a 16-payload run after an in-run fix; the clean 16-task prompt reads `15/16` vs `12/16` (`p = 0.375`).
  - Our own larger paired 50-task, 5-model, 2-engine large-payload audit ([`receipts/receipt_exp_b1_b2b_multi_engine.json`](receipts/receipt_exp_b1_b2b_multi_engine.json)) measured inline **`43/50` (`86.0%`)** vs `B2-b` virtualized **`17/50` (`34.0%`)** (exact McNemar `p = 6×10⁻⁶`). Token savings held (`−78.0%` gross, `−90.5%` net-new), but unguided `B2-b` virtualization degraded accuracy because `project_virtual_atlas` omitted `grep` recipes and `query_frame_slice` returned byte 0 rather than centering nested matches.
  - The clean 80-task re-test ([`receipts/receipt_exp_a2_accuracy_confidence.json`](receipts/receipt_exp_a2_accuracy_confidence.json)) measured **`70/80` (`87.5%`)** vs **`62/80` (`77.5%`)** (`p = 0.1338` — not statistically significant) and recorded **`2` B2-b hijacks vs `0` inline** in that suite.
- **Replacement rule:** Do **not** claim an accuracy win or global `"0 hijacks"` for `B2-b` virtualization. State accuracy honestly as **"parity under test (`70/80` vs `62/80`, `p = 0.13`)"**, and gate `B2-b` strictly to fresh, uncached large payloads in grammar-constrained local loops (`Profile E`), turned **OFF** on prompt-cached cloud APIs (`Profile C`).

### B. Retracted: `"prompt-injection firewall"` / `"taint firewall"` phrasing
- **What was previously claimed:** Earlier README banners and docs described `cowrie mcp-proxy` as a "taint firewall" or "prompt-injection firewall."
- **Why it is retracted:** Cowrie does not inspect natural language semantics, detect jailbreaks, replace OS/container sandboxes, or stop an LLM from obeying adversarial text inside already-allowed tool channels.
- **Replacement rule (in force in [`docs/SECURITY.md`](docs/SECURITY.md)):** Cowrie is a **verified container, provenance ledger, and capability-gated proxy boundary** (`COWRIE_CAP_V2\0`, durable `CWNL0002` / `StatelessChallengeVerifier`, pinned `tools/list`, symlink-resolved secret-path blocking, `.cwwal` audit logs, offline `cowrie verify-bundle`).

### C. Retracted: Unbounded Cloud KV StatePage & Cross-Model Raw-KV Adapter Claims
- **What was previously claimed / explored:** General cloud KV offloading at arbitrary context lengths (`4K`+) and lightweight neural cross-model KV adapters (`S1`/`S2`).
- **Why it is retracted:**
  - Across 73 empirical runs ([`receipts/RUN-INDEX.md`](receipts/RUN-INDEX.md)), cloud StatePages at `4K` hit the Amdahl trap (`0.995×` E2E64 on `GLM-4.7-Flash`) and `overlayfs` with `durable=True` collapsed to `324 MB/s` vs `8,709 MB/s` on `/dev/shm` (`26.9×`). Cloud `StatePage` (`Profile C`) is now **hard-gated OFF below `32K` tokens (`64K` dense 8B) and OFF on `overlayfs`**.
  - Hybrid `MambaSpec` / GDN models in vLLM (`Qwen3.8-27B-FP8`, `Qwen3.5-35B-A3B`) scored `0/64` parity because vLLM does not yet expose exact recurrent-state slot layouts — now **fail-closed** in `CowrieKVConnectorV1`.
  - Neural raw-KV/latent adapters (`S1_POST_ROPE`, `S1_PRE_ROPE`, `S2_LATENT_MLP`, `S2+S3`) scored `0%–50%` accuracy and are **permanently dropped** in favor of **`S3` Cowrie Semantic Capsules**.

---

## 2. Verified, Defensible Claims & Receipts (`v1.3.1`)

| Claim | Measured Result | Conditions & Caveat | Receipt |
|---|---|---|---|
| **Canonical Prefix (`A2-Split`)** | **`98.2%–100.0%`** syntactic KV prefix hit (**`85.1%–99.1%`** with volatile `request_ts` trailer split) across 5 models (`llama.cpp` + `vLLM 0.34.0`); single-model baseline lift **`0.2% → 85.0%`**, **`7.0–12.4×`** faster prefill, **`−27.6%`** prompt tokens, **`0 B`** KV written, **`0`** extra turns | Volatile field inside canonical body inverts unsplit hit rate to `0.3%` (`5.0×` slower) — always split volatile keys into the trailer | [`receipts/receipt_exp_b2_a2_multi_engine.json`](receipts/receipt_exp_b2_a2_multi_engine.json), [`receipts/receipt_exp_a3_canonical_prefix.json`](receipts/receipt_exp_a3_canonical_prefix.json) |
| **Edge Long-Context `StatePage` (`Profile E`)** | `Qwen3.5-9B` (`llama.cpp`, RTX 3090, `32K → 250K`): TTFT **`76.7× → 175.6×`**, E2E-64 **`12.09× → 58.98×` cold (`73.01×` warm)**, `KL=0.00`, `100%` parity | Local durable `btrfs`/NVMe (`durable=True`, `>= 4K`) | [`receipts/RUN-INDEX.md`](receipts/RUN-INDEX.md) |
| **Cloud `≥32K` Pure-Attention `StatePage` (`Profile C`)** | Blackwell 95 GiB (`vLLM 0.34.0` V4, `/dev/shm`): `Llama-3.3-70B-AWQ` `32K` TTFT **`15.37×`** / E2E64 **`5.91×`** (`64/64`); `GLM-4.5-Air-AWQ` `32K` E2E64 **`3.30×`** (`3/3` QA; `46/64` AWQ nondet, native `1/64`); `Mixtral-46.7B-AWQ` `32K` TTFT **`7.01×`** / E2E64 **`3.15×`** (`64/64`); `Qwen3.5-35B-A3B` `1.30×` at 32K and **fail-closed** (`MambaSpec`); `Llama-3.1-8B-FP8` `32K/64K` E2E64 **`1.60×`/`2.79×`** (`64/64`) | Hard-gated OFF `<32K` (`<64K` dense 8B), OFF on `overlayfs`, fail-closed on `MambaSpec` hybrids; `TP>=2` untested (2-GPU quota blocked) | [`receipts/RUN-INDEX.md`](receipts/RUN-INDEX.md) |
| **`S3` Semantic Capsules** | `~2 KB` wire vs `907 MB` raw KV: **`100%`** on `Qwen2.5-14B → Qwen2.5-1.5B` (`4K` & `32K`); **`−8.3 pp`** at 4K in-window `SmolLM2-1.7B` (`95.8% → 87.5%`), **`0 pp` to `+33.3 pp`** on 32K–64K in-window edge workers, and **`0% → 100%` (+100 pp)** when context exceeds the worker's native window (`SmolLM2-1.7B` 32K, `Qwen2.5-1.5B` 64K); `100%` `0x80` taint preserved | Query-blind distillation ablation still open | [`receipts/RUN-INDEX.md`](receipts/RUN-INDEX.md) |
| **Token Reduction (`B2-b`, clean 80-task)** | **`−89.4%`** gross total / **`−94.8%`** net-new tokens, **`2.48×`** wall time | Accuracy `70/80` vs `62/80` (`p = 0.13`, parity under test; no accuracy win claimed) | [`receipts/receipt_exp_a2_accuracy_confidence.json`](receipts/receipt_exp_a2_accuracy_confidence.json) |
| **Security V2, Audit Hardening & Autonomy Leases** | **`12/12` attack classes (`SEC-01`..`SEC-12`), `205/205` attacks refused (`100.0%`)**; audit regressions **`9/9`**; Rust **`31/31`**; offline `cowrie verify-bundle` (`7/7`); T0/T1/T2 Autonomy Leases ([`docs/AUTONOMY-LEASES.md`](docs/AUTONOMY-LEASES.md)) | Scoped to integrity, provenance, capability/lease binding, and audit — NOT a prompt-injection firewall | [`receipts/receipt_security_v1_3_summary.json`](receipts/receipt_security_v1_3_summary.json) |
| **Formal & Differential Verification** | **40 Lean 4 theorems** (26 Lean kernel mutants `LM01`–`LM26` + 16 constructive refutations `R1`–`R16`; 18 bugs `F1`–`F18` fixed in [`formal/AUDIT.md`](formal/AUDIT.md)); **753-case differential harness** (0 disagreements) + 4 `cargo-fuzz` targets | Guarantees apply strictly to formalized codec/policy laws and verified container paths | [`docs/laws-plain-english.md`](docs/laws-plain-english.md), [`formal/README.md`](formal/README.md), [`receipts/receipt_v1_2_formal_lean.json`](receipts/receipt_v1_2_formal_lean.json), [`harness/PHASE2.md`](harness/PHASE2.md) |

## SUMMARY
Retracted the refuted `16/16 vs 11/16` accuracy headline, `"0 hijacks"`, `"prompt-injection firewall"` phrasing, cloud `<32K`/`overlayfs` StatePages, and `S1`/`S2` neural KV adapters; replaced all public copy with receipt-anchored `v1.3.0` Profile E/C, `A2-Split`, `S3`, Security V2, and formal/differential verification results.
