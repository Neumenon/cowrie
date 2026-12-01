<p align="center">
  <a href="https://omenworks.dev/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="docs/assets/cowrie-banner-dark.svg">
      <source media="(prefers-color-scheme: light)" srcset="docs/assets/cowrie-banner-light.svg">
      <img alt="Cowrie v1.3 — Binary infrastructure for live AI by OmenWorks" src="docs/assets/cowrie-banner-dark.svg" width="100%">
    </picture>
  </a>
</p>

<p align="center">
  <a href="https://omenworks.dev/"><strong>omenworks.dev</strong></a> &nbsp;&middot;&nbsp;
  <a href="https://omenworks.dev/benchmarks">Benchmarks &amp; Receipts</a> &nbsp;&middot;&nbsp;
  <a href="https://omenworks.dev/estimator">Token Estimator</a> &nbsp;&middot;&nbsp;
  <a href="SPEC.md">Wire Spec</a> &nbsp;&middot;&nbsp;
  <a href="docs/PROFILES.md">Profiles (E/C)</a> &nbsp;&middot;&nbsp;
  <a href="docs/SECURITY.md">Security Model</a> &nbsp;&middot;&nbsp;
  <a href="RETRACTION.md">Claim Corrections</a>
</p>

---

# Cowrie (`v1.3.0`)

**16 KB-aligned content-addressed binary container, verified KV StatePages (vLLM V4 / `llama.cpp`), `S3` semantic capsules, Capability V2 provenance runtime, and offline `cowrie verify-bundle` auditor — one zero-dependency Rust/WASM core split cleanly into Edge (`Profile E`) and Cloud (`Profile C`).**

> **Package name note:** Install as **`cowrie-ai`** on PyPI and npm (`Neumenon/cowrie`, Apache-2.0). Bare `cowrie` on PyPI belongs to the unrelated SSH/Telnet honeypot.

---

## Architecture at a Glance

Cowrie `v1.3.0` keeps **one shared canonical core** (`libcowrie_core`, `cowrie` CLI, `cowrie_core.wasm`) and splits runtime policies cleanly across two profiles instead of forcing one setting onto both local workstations and cloud clusters:

### Shared Core (Always On, Apache-2.0, 100% Offline-Verifiable)
- **Canonical `COWR` Wire & Dual-Tree `CWRF` Shards (`canonical.rs`, `shard.rs`):** Bijective, key-order-invariant binary frames (`169.8 ns` zero-alloc verify), 34-byte SHA-256 multihash CIDs, and 16 KB-aligned RFC 6962 Merkle shards.
- **Canonical Prefix Splitting (`A2-Split`):** Lifts KV prefix-cache hit rate from **`0.2% → 85.0%`** (`98.2%–100%` across 5 models with volatile trailer split), **`7.0–12.4×`** faster prefill, **`−27.6%`** prompt tokens, **`0 B`** KV written ([`receipt_exp_a3_canonical_prefix.json`](receipts/receipt_exp_a3_canonical_prefix.json)).
- **Fail-Closed Verified StatePages (`CWSP`):** `verify_hash=True` always on; empty `expected_doc_cid`, empty `expected_runtime_id`, empty `expected_model_sha`, and `verify_hash=False` are rejected unconditionally at the C-ABI boundary (`ERR_INVALID_CONTRACT`).
- **Sticky Provenance, Capability Tokens V2 (`COWRIE_CAP_V2\0`) & Offline Evidence (`verify-bundle`):** Out-of-band `0x80` taint surviving payloads under 16 KB, `B2-b` slices, `A2-Split`, and `S3` capsules; single-use Ed25519 capabilities bound to `(cid, action, tool, canonical_args_hash, destination, session_id, issued_at, short expiry <= 300s, nonce)` with durable `CWNL0002` nonce ledgers & `StatelessChallengeVerifier`; secret-path blocking (including symlinks); pinned MCP `tools/list` rug-pull detection (`-32025`); and **100% offline `cowrie verify-bundle`** verification of `.cwwal` chains, root-signed `TrustBundle` key lifecycles, and V2 signatures.
- **Honest security scope:** Cowrie enforces **integrity, provenance, audit, and capability binding** — it is **not** a prompt-injection firewall, host-boundary replacement, or OS sandbox. Read [`docs/SECURITY.md`](docs/SECURITY.md) and [`RETRACTION.md`](RETRACTION.md).

### Two Deployment Profiles ([`docs/PROFILES.md`](docs/PROFILES.md))

| Plane / Feature | Profile E (`edge`) — Local Workstation | Profile C (`cloud`) — Single-Node Serving |
|---|---|---|
| **StatePage Durability** | `durable=True` (`fsync` on local `btrfs`/NVMe) | `durable=False` (`/dev/shm` restart/swap or dedicated local NVMe) |
| **StatePage Context Gate** | `>= 4K` tokens (`llama.cpp` / Eureka / local vLLM) | **Gated OFF `< 32K`** (`64K` recommended for dense 8B) |
| **`overlayfs` Gate** | Local persistent NVMe recommended | **Gated OFF on `overlayfs`** |
| **vLLM `MambaSpec` Hybrid** | **Fail-closed** | **Fail-closed** |
| **MCP Virtualization (`B2-b`)** | On (`16 KB` threshold, grammar-gated local loops) | **OFF on cached cloud APIs** |
| **`A2-Split` & `S3` Capsules** | Enabled (`0x80` taint preserved) | Enabled (`0x80` taint preserved) |
| **Security & `verify_hash`** | **Always ON** (durable `CWNL0002` nonce ledger) | **Always ON** (stateless challenge-nonce or Durable Object) |

### What Ships, What Is Gated, What Is Dropped
- **Ships now:** Canonical `COWR`/`CWRF` core, fail-closed verified `CWSP` StatePages (`V4` vLLM connector + `llama.cpp` + Diffusers/ComfyUI), `A2-Split`, `S3` semantic capsules, Capability Tokens V2 (`COWRIE_CAP_V2`), Profile E/C presets, `.cwwal` audit logs, offline `cowrie verify-bundle`, and zero-import `cowrie_core.wasm`.
- **Gated (not default-on):** Cloud KV StatePages below `32K` tokens (`64K` dense 8B) and on `overlayfs`; hybrid `MambaSpec` StatePages in vLLM (fail-closed pending exact recurrent-state slot export); multi-GPU `TP >= 2` StatePage benchmarks (pending 2-GPU cloud quota).
- **Dropped:** Legacy blank-check `COWRIE_DECLASSIFY_V1` runtime authorization, in-band `_cowrie_parents` trust overrides, trusting server-claimed `readOnlyHint: true` annotations, `B2-b` virtualization against prompt-cached cloud APIs, cross-architecture raw KV adapter translation (`S1`/`S2` — replaced by `S3` semantic capsules), and "prompt-injection firewall" marketing claims.

---

## Documentation, Formal Proofs & Receipts

- **Quickstart:** [`docs/QUICKSTART.md`](docs/QUICKSTART.md) — install `cowrie-ai`, CLI, Python `COWR`/`S3`/Capability V2, vLLM plugin check
- **Profiles (Edge vs Cloud):** [`docs/PROFILES.md`](docs/PROFILES.md) — exact `Profile E` & `Profile C` presets, env vars, and admission gates
- **Security Model (Honest):** [`docs/SECURITY.md`](docs/SECURITY.md) — exact guarantees, non-guarantees, and adversarial suite receipts
- **Retractions & Claim Discipline:** [`RETRACTION.md`](RETRACTION.md) — public falsification log and defensible replacements
- **Security Summary Receipt:** [`receipts/receipt_security_v1_3_summary.json`](receipts/receipt_security_v1_3_summary.json) (`12/12` attack classes, `205/205` attacks refused)
- **Full Empirical Run Index (73 Runs):** [`receipts/RUN-INDEX.md`](receipts/RUN-INDEX.md) — RTX 3090 `32K–250K`, Blackwell `32K/64K` Big/MoE, `S3` capsules, and security receipts
- **Formal & Differential Verification:** [`formal/README.md`](formal/README.md) (**37 Bend laws + 40 Lean 4 theorems**, 60 mutants rejected, 18 bugs `F1`–`F18` fixed) · [`harness/PHASE2.md`](harness/PHASE2.md) (**753-case 4-oracle differential harness** + 4 `cargo-fuzz` targets) · [`harness/FINDINGS.md`](harness/FINDINGS.md)
- **Long-Form Report & Executive Summary:** [`reports/COWRIE-BOOK.md`](reports/COWRIE-BOOK.md) · [`reports/FINAL-SUMMARY.md`](reports/FINAL-SUMMARY.md) · [`CHANGELOG.md`](CHANGELOG.md)
- **Citation:** [`CITATION.cff`](CITATION.cff)

---

## Quick Install & Verification

```bash
pip install cowrie-ai
cowrie --help
python3 -c "import cowrie; print(cowrie.__version__)"
```

### Build From Source & Run All Test Suites
Builds default to `/tmp/cowrie-cargo-target` so the source tree stays clean:

```bash
make test                                       # Rust core release unit tests (21/21)
make conformance                                # C-ABI + 150 golden/fuzz vectors + independent Python oracle
make wasm                                       # Zero-import cowrie_core.wasm + V8 conformance
make abi-check && make adversarial              # 753-case 4-oracle differential harness (rust, py, wasm, bend)
make connectors                                 # LangGraph, PydanticAI, OpenAI Agents, ComfyUI, Diffusers, LanceDB, Cloudflare Workers
python3 tests/test_vllm_kv_connector_unit.py    # vLLM V1/V4 connector + Profile E/C admission gates
python3 tests/test_security_v1_3_adversarial.py # Stateful multi-turn cross-restart security fuzz suite (12/12 classes, 205/205 attacks)
python3 tests/test_evidence_bundle.py           # Offline cowrie verify-bundle + TrustBundle + CAP_V2 + .cwwal replay
```

---

## Ecosystem Connectors

See [`adapters/README.md`](adapters/README.md) and [`ROADMAP.md`](ROADMAP.md) for drop-in integration guides covering **vLLM V1/V4 (`CowrieKVConnectorV1`)**, **`llama.cpp`**, **MCP (`cowrie mcp-proxy`)**, **LangGraph**, **PydanticAI**, **OpenAI Agents SDK**, **ComfyUI**, **Hugging Face Diffusers**, **LanceDB**, **Cloudflare Workers**, and **Eureka LLM / Creative**.

---

## OmenWorks & Related Links

Built by **[Femi Adeniran](https://femiadeniran.com/)** at **[OmenWorks](https://omenworks.dev/)** (`Apache-2.0`).

- **Proof Hub & Estimator:** [omenworks.dev](https://omenworks.dev/) · [omenworks.dev/benchmarks](https://omenworks.dev/benchmarks) · [omenworks.dev/estimator](https://omenworks.dev/estimator) · [omenworks.dev/log](https://omenworks.dev/log)
- **Visual Essays:** [Mostly Quantized](https://mostlyquantized.com/)
- **Video:** [YouTube (@omenworksdev)](https://www.youtube.com/@omenworksdev)
- **Models & Social:** [Hugging Face (OmenWorks)](https://huggingface.co/OmenWorks) · [X (@Phenomenon_One)](https://x.com/Phenomenon_One) · `hello@omenworks.dev`
