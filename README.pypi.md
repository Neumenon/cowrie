<p align="center">
  <a href="https://omenworks.dev/">
    <img alt="Cowrie v1.3.1 — Binary infrastructure for live AI by OmenWorks" src="https://raw.githubusercontent.com/OmenWorks/cowrie/v1.3.1/docs/assets/cowrie-banner-dark.svg" width="100%">
  </a>
</p>

<p align="center">
  <a href="https://omenworks.dev/"><strong>omenworks.dev</strong></a> &nbsp;&middot;&nbsp;
  <a href="https://github.com/OmenWorks/cowrie/releases/tag/v1.3.1">Release v1.3.1</a> &nbsp;&middot;&nbsp;
  <a href="https://omenworks.dev/benchmarks">Benchmarks &amp; Receipts</a> &nbsp;&middot;&nbsp;
  <a href="https://github.com/OmenWorks/cowrie/blob/main/SPEC.md">Wire Spec</a> &nbsp;&middot;&nbsp;
  <a href="https://github.com/OmenWorks/cowrie/blob/main/docs/PROFILES.md">Profiles (E/C)</a> &nbsp;&middot;&nbsp;
  <a href="https://github.com/OmenWorks/cowrie/blob/main/docs/SECURITY.md">Security Model</a> &nbsp;&middot;&nbsp;
  <a href="https://github.com/OmenWorks/cowrie/blob/main/docs/AUTONOMY-LEASES.md">Autonomy Leases</a> &nbsp;&middot;&nbsp;
  <a href="https://github.com/OmenWorks/wshard">W-SHARD (Physical AI)</a> &nbsp;&middot;&nbsp;
  <a href="https://github.com/OmenWorks/cowrie/blob/main/RETRACTION.md">Claim Corrections</a>
</p>

---

# Cowrie (`v1.3.1`)

**16 KB-aligned content-addressed binary container, fail-closed KV & feature StatePages (`vLLM V4` / `llama.cpp` / `W-SHARD`), `S3` semantic capsules, Capability V2 provenance runtime, tiered Autonomy Leases (`COWRIE_LEASE_V1`), and offline `cowrie verify-bundle` auditor — one zero-dependency Rust/WASM core split cleanly into Edge (`Profile E`) and Cloud (`Profile C`).**

> **Package & publish note:** **`cowrie-ai==1.3.1` is published on PyPI** (Apache-2.0, sdist + `manylinux_2_39_x86_64` wheel; older Linux glibc, `aarch64`, macOS, and Windows install cleanly from the sdist with Rust `cargo` installed) and on [GitHub Releases (`v1.3.1`)](https://github.com/OmenWorks/cowrie/releases/tag/v1.3.1): install with `pip install cowrie-ai==1.3.1`. The npm `cowrie-ai` package and crates.io `cowrie-core`/`cowrie-cli` are **not published** — build from source for those. Do **not** install bare `cowrie` (unrelated SSH/Telnet honeypot) or retired legacy codec packages (`Neumenon/cowrie-legacy`).

---

## Measured Proof Scorecard

Every headline metric below maps directly to a committed JSON receipt alongside its measured boundary condition:

| Capability & Hardware | Measured Win | Honest Boundary / Gate | Receipt |
|---|---|---|---|
| **Canonical `COWR` Wire & `A2-Split`** *(Ryzen 7700X · 5 LLMs, `llama.cpp` + `vLLM 0.34.0`)* | **`169.8 ns`** zero-alloc C verify (`184 B` frame); **`98.2%–100.0%`** syntactic KV hit (**`85.1%–99.1%`** w/ volatile `request_ts` split), **`0 B`** KV written, **`0`** extra turns | Requires canonicalizing unstable key order and isolating volatile timestamps into a trailer | [`hardening`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_v1_1_hardening.json) · [`a2-multi`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_exp_b2_a2_multi_engine.json) · [`a3-prefix`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_exp_a3_canonical_prefix.json) |
| **Edge KV StatePages (`Profile E`)** *(RTX 3090, `llama.cpp`, `32K → 250K`)* | **`12.1× → 59.0×`** cold E2E-64 (**`73×`** warm; **`76.7× → 175.6×`** TTFT), `KL=0.00`, **`100%`** parity | `durable=True` on local NVMe/`btrfs`; gated at `>= 4K` tokens | [`edge-32k-250k`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_reframe_edge_32k_250k_3090.json) |
| **Cloud KV StatePages (`Profile C`)** *(Blackwell, `vLLM 0.34.0` V4, `32K`)* | **`5.91×`** `Llama-3.3-70B-AWQ` (`64/64`), **`3.30×`** `GLM-4.5-Air` (`3/3` QA; `46/64` AWQ nondet, native `1/64`), **`3.15×`** `Mixtral-46.7B` (`64/64`) | Gated **OFF `< 32K`** (`64K` dense 8B) and **OFF on `overlayfs`**; **fail-closed** on `MambaSpec` hybrids (`1.30×` Qwen3.5-35B-A3B) | [`cloud-big-moe`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_reframe_cloud_big_moe_blackwell.json) |
| **Physical-AI NVMe Feature Cache & Audit** *(NVIDIA H100 80GB · [`OmenWorks/wshard`](https://github.com/OmenWorks/wshard))* | **`1,790.0×`** verified `CWSP` reads vs live H.264 decode (**`31.47×`** warm Stage 1 rerun); **`3/3`** tamper/drift probes blocked; **`10/10`** DataComp-VLM transfer gates (`+0.0308` $R^2$); **`16.6 KB`** offline `CWRF` audit | Unverified `.npy` reads `0.29 ms/ep` faster and writes cold caches `15%–28%` faster, while silently accepting 1-byte bit-rot | [`W-SHARD Guide`](https://github.com/OmenWorks/wshard/blob/main/docs/WHY_WSHARD_AND_COWRIE_ROBOTICS.md) |
| **`S3` Semantic Capsules** *(Cross-model transfer)* | **`~2 KB`** wire vs `907 MB` raw KV; **`100%`** on `Qwen2.5-14B → 1.5B` (`4K`/`32K`); **`+100 pp`** (`0% → 100%`) beyond worker native window; `0x80` taint preserved | `−8.3 pp` on `4K` in-window `SmolLM2-1.7B` (`95.8% → 87.5%`); `0` to `+33.3 pp` on `32K–64K` in-window | [`RUN-INDEX.md`](https://github.com/OmenWorks/cowrie/blob/main/receipts/RUN-INDEX.md) |
| **Security V2 & Autonomy Leases** *(`COWRIE_CAP_V2`, `COWRIE_LEASE_V1`)* | **`12/12`** attack classes, **`205/205`** attacks refused; **`9/9`** audit regressions; **`31/31`** Rust tests | Integrity, provenance, audit, and capability boundary only — **not** a prompt-injection firewall or OS sandbox | [`security-v1.3`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_security_v1_3_summary.json) · [`SECURITY.md`](https://github.com/OmenWorks/cowrie/blob/main/docs/SECURITY.md) |
| **Formal, Differential & WASM Core** *(`v1.3.1`, zero-dependency)* | **`40`** Lean 4 theorems (`26` kernel mutants + `16` refutations; `18` bugs `F1–F18` fixed); **`753`**-case differential harness (`0` disagreements); **`135.2 KiB`** gzipped zero-import WASM (`0.98 ms` cold / `0.42 ms` warm, `1.91 µs` verify+CID) | Standalone native core; npm/crates.io registries unpublished (build from source) | [`formal-lean`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_v1_2_formal_lean.json) · [`wasm-binaries`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_v1_3_wasm_and_binaries.json) |

---

## Architecture at a Glance

Cowrie `v1.3.1` keeps **one shared canonical core** (`libcowrie_core`, `cowrie` CLI, `cowrie_core.wasm`) and splits runtime policies cleanly across two profiles instead of forcing one setting onto both local workstations and cloud clusters:

### Shared Core (Always On, Apache-2.0, 100% Offline-Verifiable)
- **Canonical `COWR` Wire & Dual-Tree `CWRF` Shards (`canonical.rs`, `shard.rs`):** Bijective, key-order-invariant binary frames, 34-byte SHA-256 multihash CIDs, and 16 KB-aligned RFC 6962 Merkle shards.
- **Canonical Prefix Splitting (`A2-Split`):** Normalizes unstable tool/schema key ordering and splits volatile metadata trailers so upstream KV caches (`llama.cpp`, `vLLM`, cloud prompt caches) hit cleanly with zero extra turns and zero KV writes.
- **Fail-Closed Verified StatePages (`CWSP`):** `verify_hash=True` always on; empty `expected_doc_cid`, empty `expected_runtime_id`, empty `expected_model_sha`, and `verify_hash=False` are rejected unconditionally at the C-ABI boundary (`ERR_INVALID_CONTRACT`). Works identically for LLM KV pages (`vLLM V4`, `llama.cpp`), diffusion latents (`Diffusers`, `ComfyUI`), and robotics backbone feature caches (`W-SHARD`).
- **Sticky Provenance, Capability Tokens V2 (`COWRIE_CAP_V2\0`), Autonomy Leases (`COWRIE_LEASE_V1`) & Offline Evidence (`verify-bundle`):** Out-of-band `0x80` taint; single-use Ed25519 capabilities bound to `(cid, action, tool, canonical_args_hash, destination, session_id, issued_at, expiry <= 300s, nonce)` with durable `CWNL0002` nonce ledgers & `StatelessChallengeVerifier`; tiered autonomy leases (T0 observe, T1 reversible workspace writes, T2 irreversible/external with optional `<= 300s` co-signature, budgets, checkpoint digest, content-addressed rollback); secret-path blocking (including symlinks); pinned MCP `tools/list` rug-pull detection (`-32025`); and **100% offline `cowrie verify-bundle`** verification of `.cwwal` chains, root-signed `TrustBundle` key lifecycles, and V2 signatures.
- **Honest security scope:** Cowrie enforces **integrity, provenance, audit, and capability binding** — it is **not** a prompt-injection firewall, host-boundary replacement, or OS sandbox. Read [`docs/SECURITY.md`](https://github.com/OmenWorks/cowrie/blob/main/docs/SECURITY.md) and [`RETRACTION.md`](https://github.com/OmenWorks/cowrie/blob/main/RETRACTION.md).

### Two Deployment Profiles ([`docs/PROFILES.md`](https://github.com/OmenWorks/cowrie/blob/main/docs/PROFILES.md))

| Plane / Feature | Profile E (`edge`) — Local Workstation | Profile C (`cloud`) — Single-Node Multi-Tenant Serving |
|---|---|---|
| **StatePage Durability** | `durable=True` (`fsync` on local `btrfs`/NVMe) | `durable=False` (`/dev/shm` restart/swap or dedicated local NVMe) |
| **StatePage Context Gate** | `>= 4K` tokens (`llama.cpp` / Eureka / local vLLM) | **Gated OFF `< 32K`** (`64K` recommended for dense 8B) |
| **`overlayfs` Gate** | Local persistent NVMe recommended | **Gated OFF on `overlayfs`** |
| **vLLM `MambaSpec` Hybrid** | **Fail-closed** | **Fail-closed** |
| **MCP Virtualization (`B2-b`)** | Scoped to sparse needle-finding & `>= 64 KB` overflow safety valve (OFF for multi-file coding / full-doc synthesis) | **OFF on cached cloud APIs** (use `A2-Split` instead) |
| **`A2-Split` & `S3` Capsules** | Enabled (`0x80` taint preserved) | Enabled (`0x80` taint preserved) |
| **Security & `verify_hash`** | **Always ON** (durable `CWNL0002` nonce ledger) | **Always ON** (stateless challenge-nonce or Durable Object) |

### What Ships, What Is Gated, What Is Dropped
- **Ships now:** Canonical `COWR`/`CWRF` core, fail-closed verified `CWSP` StatePages (`V4` vLLM connector + `llama.cpp` + `W-SHARD` + Diffusers/ComfyUI), `A2-Split`, `S3` semantic capsules, Capability Tokens V2 (`COWRIE_CAP_V2`), Autonomy Leases (`COWRIE_LEASE_V1`), Profile E/C presets, `.cwwal` audit logs, offline `cowrie verify-bundle`, and zero-import `cowrie_core.wasm` (`135.2 KiB` gzipped in `v1.3.1`, [`receipt_v1_3_wasm_and_binaries.json`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_v1_3_wasm_and_binaries.json)).
- **Gated (not default-on):** Cloud KV StatePages below `32K` tokens (`64K` dense 8B) and on `overlayfs`; hybrid `MambaSpec` StatePages in vLLM (fail-closed pending exact recurrent-state slot export); MCP virtualization (`B2-b`) narrowed away from multi-file coding and full-document summarization toward sparse log/needle retrieval and `>= 64 KB` context-overflow protection; multi-GPU `TP >= 2` StatePage benchmarks (pending 2-GPU cloud quota).
- **Dropped:** Legacy blank-check `COWRIE_DECLASSIFY_V1` runtime authorization, in-band `_cowrie_parents` trust overrides, trusting server-claimed `readOnlyHint: true` annotations, `B2-b` virtualization against prompt-cached cloud APIs, cross-architecture raw KV adapter translation (`S1`/`S2` — replaced by `S3` semantic capsules), and "prompt-injection firewall" marketing claims.

---

## Physical AI & Robotics Integration ([`OmenWorks/wshard`](https://github.com/OmenWorks/wshard))

Cowrie pairs orthogonally with **[W-SHARD](https://github.com/OmenWorks/wshard)** across a single verbatim 64-character SHA-256 identity seam (**`W-SHARD episode_identity ≡ Cowrie doc_cid`**) with **zero core runtime coupling**:

- **Plane 1 (`OmenWorks/wshard`):** Sealed single-file `.wshard` trajectories and `.wpack` cloud bundles with short-GOP `WVID` random access, strict `int64` nanosecond causal alignment (`54.711% → 0%` future leaks vs raw LeRobot Parquet), zero-duplication parent-bound overlays, and calibrated parallel QA.
- **Plane 2 (`OmenWorks/cowrie`):** 16 KB hardware SHA-NI `CWSP` NVMe feature caches pinned to `episode_identity` + `model_sha64` (`1,790×` faster than live decode, `31.47×` warm Stage 1 rerun, `3/3` tamper/drift probes blocked), sticky `0x84` taint & `EPI_ESTIMATED` tags for mixed web+robot pretraining (`10/10` DataComp-VLM H100 gates PASS), and `16.6 KB` offline-verifiable `CWRF` EvidenceBundles.

See [`WHY_WSHARD_AND_COWRIE_ROBOTICS.md`](https://github.com/OmenWorks/wshard/blob/main/docs/WHY_WSHARD_AND_COWRIE_ROBOTICS.md) and [`ARCHITECTURE_AND_WINS_GUIDE.md`](https://github.com/OmenWorks/wshard/blob/main/docs/ARCHITECTURE_AND_WINS_GUIDE.md) for the full 6-run H100 receipts and production recipes.

---

## Independent Source Audit, Hardening & Autonomy Leases (`v1.3.1`)

An independent three-reviewer source audit reviewed `v1.3.0` line by line against the code, not the claims. Seven external findings were triaged — **4 real, 3 partial** — and follow-up release verification resolved every P0/P1 packaging, CLI, WASM, and claim-accuracy defect in `v1.3.1`:

- **Session taint root (`COWRIE_TAINT_SET_V1`)** — one capability and one signature cover a whole multi-read tainted snapshot without deadlocking stateless verifiers.
- **Secret-path normalization & bounded framing** — interior quotes, backslash escapes, `file://localhost/`, allowlist `"/"`, dangling/multi-level symlinks, `_cowrie_*` smuggling, 64 MiB decoded JSON cap, and O(1) drain of oversized MCP lines.
- **Nonce ledger, vLLM connector & `EvidenceBundle` hardening** — expiry pruning, fail-closed ABI/path checks, `3× → 1×` Merkle verification per vLLM hit, TP>1/PP>1 CID parity, pinned-slab & async D2H lifecycle fixes, and `lens.rs` UTF-8 boundary + O(N) search fixes.
- **Autonomy leases (`COWRIE_LEASE_V1`)** — bounded autonomy instead of per-call approval modals: **T0** observe (free) · **T1** reversible workspace writes · **T2** shell, network, credentials, deletes, publishing (never covered by a normal lease). Supports single-use or time/action/byte/spend-bounded long leases, host-pinned workspace roots, content-addressed snapshots with `cowrie lease rollback`, checkpoint digests, revocation lists, and optional high-risk T2 co-signature (`<= 300 s`). CLI: `cowrie lease issue|verify|revoke|digest|rollback`; proxy flags `--lease`, `--lease-pubkey`, `--workspace-root`, `--lease-state-dir`, `--require-lease`.

**Verified:** `tests/test_carbon_audit_regressions.py` **9/9**, security **12/12 classes / 205/205 attacks refused**, Rust **31/31**, full connector, evidence, WASM (`135.2 KiB` gzipped), and 753-case differential suites green. Reports: [`reports/CARBON-AUDIT-TRIAGE.md`](https://github.com/OmenWorks/cowrie/blob/main/reports/CARBON-AUDIT-TRIAGE.md) · [`reports/CARBON-AUDIT-SUMMARY.md`](https://github.com/OmenWorks/cowrie/blob/main/reports/CARBON-AUDIT-SUMMARY.md) · [`reports/LEASE-IMPLEMENTATION.md`](https://github.com/OmenWorks/cowrie/blob/main/reports/LEASE-IMPLEMENTATION.md) · [`reports/ASTRA-FIX-REPORT.md`](https://github.com/OmenWorks/cowrie/blob/main/reports/ASTRA-FIX-REPORT.md).

---

## Documentation, Formal Proofs & Receipts

- **Quickstart:** [`docs/QUICKSTART.md`](https://github.com/OmenWorks/cowrie/blob/main/docs/QUICKSTART.md) — install `cowrie-ai==1.3.1`, CLI, Python `COWR`/`S3`/Capability V2, vLLM plugin check
- **Profiles (Edge vs Cloud):** [`docs/PROFILES.md`](https://github.com/OmenWorks/cowrie/blob/main/docs/PROFILES.md) — exact `Profile E` & `Profile C` presets, env vars, and admission gates
- **Security Model (Honest):** [`docs/SECURITY.md`](https://github.com/OmenWorks/cowrie/blob/main/docs/SECURITY.md) — exact guarantees, non-guarantees, and adversarial suite receipts
- **Autonomy Leases (`COWRIE_LEASE_V1`):** [`docs/AUTONOMY-LEASES.md`](https://github.com/OmenWorks/cowrie/blob/main/docs/AUTONOMY-LEASES.md) — T0/T1/T2 risk tiers, single-use & long leases, budgets, checkpoint digest, rollback
- **Retractions & Claim Discipline:** [`RETRACTION.md`](https://github.com/OmenWorks/cowrie/blob/main/RETRACTION.md) — public falsification log and defensible replacements
- **Security Summary Receipt:** [`receipts/receipt_security_v1_3_summary.json`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_security_v1_3_summary.json) (`12/12` attack classes, `205/205` attacks refused; audit regressions `9/9`; Rust `31/31`)
- **Full Empirical Run Index (72 Runs + 1 Security Summary):** [`receipts/RUN-INDEX.md`](https://github.com/OmenWorks/cowrie/blob/main/receipts/RUN-INDEX.md) — RTX 3090 `32K–250K`, Blackwell `32K/64K` Big/MoE, `S3` capsules, and security receipts
- **WASM & Binary Receipt (`v1.3.1`):** [`receipts/receipt_v1_3_wasm_and_binaries.json`](https://github.com/OmenWorks/cowrie/blob/main/receipts/receipt_v1_3_wasm_and_binaries.json) — `135.2 KiB` gzipped zero-import `cowrie_core.wasm`, Node v22 timings (`0.98 ms` cold / `0.42 ms` warm median instantiate, `1.91 µs` verify+CID), native `.so` & CLI hashes
- **Formal & Differential Verification:** [`docs/laws-plain-english.md`](https://github.com/OmenWorks/cowrie/blob/main/docs/laws-plain-english.md) · [`formal/README.md`](https://github.com/OmenWorks/cowrie/blob/main/formal/README.md) (**40 Lean 4 theorems**, 26 Lean kernel mutants + 16 constructive refutations, 18 bugs `F1`–`F18` fixed in [`formal/AUDIT.md`](https://github.com/OmenWorks/cowrie/blob/main/formal/AUDIT.md)) · [`harness/PHASE2.md`](https://github.com/OmenWorks/cowrie/blob/main/harness/PHASE2.md) (**753-case differential harness** + 4 `cargo-fuzz` targets) · [`harness/FINDINGS.md`](https://github.com/OmenWorks/cowrie/blob/main/harness/FINDINGS.md)
- **Long-Form Report & Executive Summary:** [`reports/COWRIE-BOOK.md`](https://github.com/OmenWorks/cowrie/blob/main/reports/COWRIE-BOOK.md) · [`reports/FINAL-SUMMARY.md`](https://github.com/OmenWorks/cowrie/blob/main/reports/FINAL-SUMMARY.md) · [`CHANGELOG.md`](https://github.com/OmenWorks/cowrie/blob/main/CHANGELOG.md)
- **Citation & Release:** [`CITATION.cff`](https://github.com/OmenWorks/cowrie/blob/main/CITATION.cff) · [GitHub Release `v1.3.1`](https://github.com/OmenWorks/cowrie/releases/tag/v1.3.1)

---

## Quick Install & Verification

```bash
pip install cowrie-ai==1.3.1
cowrie --help
python3 -c "import cowrie; print(cowrie.__version__)"
```

Release sdist and `manylinux_2_39_x86_64` wheel assets are published on [PyPI (`cowrie-ai==1.3.1`)](https://pypi.org/project/cowrie-ai/1.3.1/) and [GitHub Releases (`v1.3.1`)](https://github.com/OmenWorks/cowrie/releases/tag/v1.3.1). On older Linux glibc (`< 2.39`), `aarch64`, macOS, or Windows, `pip install cowrie-ai==1.3.1` builds automatically from the sdist (requires Rust `cargo`, compiles offline in `<10 s` with zero external crates). npm `cowrie-ai` and crates.io `cowrie-core`/`cowrie-cli` are not published; build those targets from source below.

### Build From Source & Run All Test Suites
Builds default to `/tmp/cowrie-cargo-target` so the source tree stays clean:

```bash
make test                                       # Rust core release unit tests (31/31)
make conformance                                # C-ABI + 150 golden/fuzz vectors + independent Python oracle
make wasm                                       # Zero-import cowrie_core.wasm + V8 conformance
make abi-check && make adversarial              # 753-case differential harness
make connectors                                 # LangGraph, PydanticAI, OpenAI Agents, ComfyUI, Diffusers, LanceDB, Cloudflare Workers
python3 tests/test_vllm_kv_connector_unit.py    # vLLM V1/V4 connector + Profile E/C admission gates
python3 tests/test_security_v1_3_adversarial.py # Stateful multi-turn cross-restart security fuzz suite (12/12 classes, 205/205 attacks)
python3 tests/test_carbon_audit_regressions.py  # Audit regression suite (9/9)
python3 tests/test_autonomy_leases.py           # Tiered Autonomy Leases (T0/T1/T2, budgets, snapshots, digest, rollback)
python3 tests/test_evidence_bundle.py           # Offline cowrie verify-bundle + TrustBundle + CAP_V2 + .cwwal replay
```

---

## Ecosystem Connectors

See [`adapters/README.md`](https://github.com/OmenWorks/cowrie/blob/main/adapters/README.md) and [`ROADMAP.md`](https://github.com/OmenWorks/cowrie/blob/main/ROADMAP.md) for integration guides covering **vLLM V1/V4 (`CowrieKVConnectorV1`)**, **`llama.cpp`**, **W-SHARD (Physical AI)**, **MCP (`cowrie mcp-proxy`)**, **LangGraph**, **PydanticAI**, **OpenAI Agents SDK**, **ComfyUI**, **Hugging Face Diffusers**, **LanceDB**, **Cloudflare Workers**, and **Eureka Engine (LLM & Creative)**.

---

## OmenWorks Ecosystem

Built by **[Femi Adeniran](https://femiadeniran.com/)** at **[OmenWorks](https://omenworks.dev/)** (`Apache-2.0`):

- **OmenWorks Repositories:** [`OmenWorks/cowrie`](https://github.com/OmenWorks/cowrie) · [`OmenWorks/wshard`](https://github.com/OmenWorks/wshard) · [`OmenWorks/shard`](https://github.com/OmenWorks/shard) · [`phenomenon0/eureka-engine`](https://github.com/phenomenon0/eureka-engine) ([live browser WebGPU runtime](https://phenomenon0.github.io/eureka-engine/))
- **Proof Hub & Estimator:** [omenworks.dev](https://omenworks.dev/) · [omenworks.dev/benchmarks](https://omenworks.dev/benchmarks) · [omenworks.dev/estimator](https://omenworks.dev/estimator) · [omenworks.dev/log](https://omenworks.dev/log)
- **Visual Essays:** [Mostly Quantized](https://mostlyquantized.com/)
