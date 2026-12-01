# Cowrie latest claims audit

Audit date: 2026-11-28  
Checkout: `main`, HEAD `9073b9764c257a18eac555bd5f8f82d50adf835a` (`feat(v1.2): harden v1.2 contracts, add R2-Compact lens & mcp-proxy --virtualize`, dated 2026-11-27)  
Tree state: extensively modified and untracked at audit time. This review covers that working tree. It does not treat the HEAD commit as the whole current product.

## Executive assessment

Cowrie has a real and useful core. Current local checks verify canonical frame encoding, lenses, bounded retrieval, state-page handling, hashing, signatures, taint propagation in defined cases, a stdio MCP proxy, and several connector wrappers. The latest checkout passes the regular core, conformance, connector, and formal targets. The adversarial target does not pass as a whole because its WASM test expects metadata from a response below its configured virtualization threshold.

The most defensible product statement is that Cowrie can package structured records into a canonical frame, produce a compact model-facing view, retrieve selected stored content, and enforce declared lineage rules at Cowrie-mediated call boundaries. Compatible adapters can persist engine-specific state. Performance gains are workload-specific.

The README and roadmap extend this into universal drop-in compatibility, broad agent accuracy gains, automatic prompt-injection protection, general cross-restart restoration, and audit or ecosystem guarantees. Existing receipts and local tests do not establish those broad readings. The README also presents some measurements from historical or separate paths alongside newly added connectors. Readers need clear scope and status labels.

## Scope and method

I inspected the latest checkout's README, adapter and roadmap claims, uncommitted diffs, current connector code, Python and WASM tests, formal harness, wheel metadata, and receipts referenced by the README. I ran these repository targets from `/home/omen/cowrie`:

| Command | Result |
|---|---|
| `make connectors` | PASS. WASM verification, 8/8 Python connector tests, LanceDB cookbook, 10 Cloudflare Worker assertions |
| `make test` | PASS. 15/15 Rust core tests |
| `make conformance` | PASS. 50 golden vectors, 100 fuzz cases, negative, bit-flip, truncation, tensor, HMAC, Ed25519, WAL, and zone-map checks |
| `make formal` | PASS. 26 laws, 13/13 planted mutants rejected, 2,000 lockstep vectors, 100 native C-ABI trials |
| `make adversarial` | PARTIAL/FAIL. 6/6 Python checks pass. WASM test crashes at `wasm/test_adversarial.mjs:133` before completing its taint scenario |
| `make wheel` | PASS. Produces a 972 KB platform wheel containing the shared library, CLI, Python integrations, and vLLM plugin entry point |

Build artifacts were directed to `/tmp` by the repository Makefile. No GPU benchmark was run. `vllm`, `torch`, LangGraph, PydanticAI, OpenAI Agents, Diffusers, and LanceDB are not installed in this environment. Working-tree edits were left untouched. The generated wheel and npm tarball checks are packaging checks, not clean-machine installation or public registry verification.

The test commands and `make wheel` output are observations from this audit session. The pre-existing performance receipts remain historical measurements. They were not regenerated here.

## Claim-by-claim findings

### 1. Canonical container and verifier

**Verdict: demonstrated in the tested formats, with scope limits.** Rust tests, C-ABI/Python conformance, WASM vectors, independent decoding, hostile inputs, truncation cases, and formal lockstep provide substantial correctness evidence for the implemented wire format. The current WASM test reports 150 vectors, 20 negative/DoS cases, 14 Merkle bit-flips, and RFC 8032 vectors passing. The Rust test suite reports 15 passing core tests.

“Lossless” applies to the canonical values and supported type encoding. It should not be read as byte-for-byte retention of arbitrary source files or preservation of all source context. The domain review records normalization of signed zero and NaN encodings, and notes that stored-value recovery alone does not prove source origin, PDF coordinates, or tensor provenance. Keep native source bytes and cite the full content ID and selector where forensic fidelity matters.

Evidence: [WASM test](../wasm/test_wasm.mjs), [conformance harness](../python/cowrie/conformance.py), [domain claims review](/home/omen/Documents/Obsidian%20Vault/Cowrie/Cowrie%20domain%20claims%20review.md).

### 2. MCP virtualization, token reduction, and speed

**Verdict: implementation and task-specific measurements demonstrated. Generalized performance or accuracy language is not demonstrated.** The paired receipt describes a Qwen3.5-9B run over 16 task cases, with inline `11/16` and Cowrie `16/16`, gross token reduction of `89.1%`, net-new reduction of `94.4%`, and `3.27×` wall-time speedup. The paired flips all favor the Cowrie arm in that sample. This is a concrete benchmark, not a result for arbitrary models, tools, payload distributions, or agent loops. The sample is small and the receipt provides no population-level confidence interval.

The latest connector tests show large-result virtualization and retrieval and confirm that the tested mediated request is blocked. They do not rerun the Qwen benchmark. The CLI proxy is exercised against a local protocol fixture. ROADMAP.md says “Real official MCP 2.x SDK” but the current environment has no such dependency and the test uses its own local child process/protocol responses. That claim is not established by the checks run here.

The README says “any existing stdio MCP server” and describes automatic injection of `cowrie_get`. The proxy can speak the relevant stdio JSON-RPC flow, but compatibility with arbitrary implementations, unusual content blocks, server annotations, lifecycle behavior, and client-specific configuration is not covered by this fixture suite. Phrase compatibility as protocol-path support with a tested compatibility matrix.

Evidence: [paired receipt](../receipts/receipt_v1_2_b2_live_paired.json), [connector tests](../tests/test_ecosystem_connectors.py), [proxy implementation](../crates/cowrie-cli/src/main.rs), [roadmap](../ROADMAP.md).

### 3. Prompt-injection firewall and taint

**Verdict: defined policy behavior is verified for selected cases. Universal prompt-injection prevention is unsupported.** Rust tests, formal laws, Python adversarial cases, and MCP connector tests cover specific lineage propagation, unknown-parent denial, expired/wrong-action signatures, and selected blocked calls. Formal verification is valuable for the formalized functions and assumptions. It does not prove the host supplied complete or truthful lineage, that every tool path passes through Cowrie, or that all semantic prompt injections are recognized.

The gate acts on records and declared parent lineage. A request that lacks captured source parents can be misclassified relative to the real causal history. The signature binds a source CID, broad action enum, and expiry, rather than a canonical tool operation, arguments, destination, tenant, signer role, and single-use transaction identifier. Consequently, the current gate is not a general transaction-approval system or proof that a particular downstream side effect was authorized.

The `13.15 µs` figure is a wire/policy-check measurement. It is not end-to-end prompt-injection detection latency or proof of detection coverage. The receipt's selected hijack count is not a comprehensive security evaluation.

Evidence: [formal report](../formal/README.md), [security policy review](/home/omen/research_notes/Cowrie%20ten-domain%20review/policy.md), [receipt](../receipts/receipt_v1_2_complete.json).

### 4. vLLM cross-process KV restore

**Verdict: an earlier compatible-engine demonstration exists. The current connector package build succeeds, while live vLLM compatibility remains unverified in this environment.** The receipt reports `80.53 ms` versus `453.88 ms` cold prefill for an 11,755-token, 12-layer workload, with matching sampled greedy output. The domain review identifies the benchmark as a Qwen3ForCausalLM attention model. The new demo script describes a two-process run, but it was not run because vLLM and torch are absent.

The current wheel bundles the adapter and registers the `vllm.general_plugins` entry point. This verifies package assembly, not that vLLM 0.15+ discovers the plugin, accepts the connector method signatures, or restores real KV blocks after a process restart. The tests do not import the current connector against an installed vLLM. The `SupportsHMA` compatibility mixin and lifecycle methods in the modified connector therefore need a versioned upstream integration run before “drop-in” or version-wide compatibility is a verified claim.

The runtime review also documents identity limits: large model fingerprinting can sample bytes; LoRA identity can fall back to name/path; tenant namespace is configured at instance level. The checkpoint covers engine state, not the whole agent, external tools, or conversation state absent from the prefix.

Evidence: [vLLM receipt](../receipts/receipt_v1_2_complete.json), [current adapter](../adapters/vllm/cowrie_kv_connector.py), [restart demo](../adapters/vllm/demo_restart_kv.py), [runtime review](/home/omen/research_notes/Cowrie%20ten-domain%20review/runtime.md).

### 5. Framework and creative connectors

**Verdict: wrapper behavior is demonstrated against local fakes and synthetic fixtures; production compatibility across named upstream projects is not established.** `test_ecosystem_connectors.py` exercises LangGraph, PydanticAI, OpenAI Agents, Diffusers, and ComfyUI code paths without those packages installed. It uses locally defined tool objects, mock pipeline functions, and test node mappings. These tests are useful contract tests for the wrappers, but do not validate the real upstream APIs, their version ranges, callback semantics, async behavior under their schedulers, or dependency interactions.

The Cloudflare Worker test exercises the local Worker/ Durable Object implementation and passes ten assertions. The WASM isolation suite confirms zero host imports and no forbidden Node APIs in selected modules. This establishes portable-code properties, not deployment behavior under Cloudflare account limits, billing, durable-object consistency, or network failure.

LanceDB passes the local cookbook, but the check is explicitly in `synthetic-lancedb-rows` mode. It demonstrates serialization and selected filter behavior rather than an end-to-end run against an installed LanceDB deployment.

Eureka and llama.cpp receipts are separate integrations and historical workloads. Their results do not automatically transfer to the newly added generic connectors or imply portable state across engines.

Evidence: [connector suite](../tests/test_ecosystem_connectors.py), [Cloudflare worker tests](../adapters/cloudflare-workers/test_worker.mjs), [LanceDB cookbook](../adapters/lancedb/cookbook_lancedb_mcp.py), [creative receipt](../receipts/c0-v7-cowrie-receipt.txt).

### 6. WASM adversarial suite failure

**Verdict: the failure is in the test setup expectation, but it leaves the intended adversarial path unverified.** The test creates `CowrieMcpMediator` with `virtualizeBytes: 2048`, then records short `clean`, `ext1`, and `ext2` tool responses and reads `result._meta.cowrie.cid`. The mediator only adds virtualization metadata when the response meets the configured threshold. The response does not meet it, so the test fails at `wasm/test_adversarial.mjs:133` with a missing `_meta.cowrie` property.

This is not evidence that the production path is broken. It is evidence that the adversarial target cannot currently complete its asserted taint/declassification sequence. The suite should send threshold-exceeding responses or configure a zero threshold for that test, then assert the intended taint behavior. No test fix was made during this review.

Evidence: [failing test setup](../wasm/test_adversarial.mjs), [threshold check](../wasm/mcp-mediator.mjs).

### 7. Packaging and “zero install / zero migration”

**Verdict: a local Linux wheel and npm tarball can be assembled; public installation and cross-platform support are not verified.** `make wheel` produced `cowrie_ai-1.2.0-py3-none-linux_x86_64.whl` with the native CLI, library, Python integrations, and vLLM entry point. The Python optional dependencies are declared, and the package metadata installs no integrations' optional framework dependencies by default. This is consistent with optional adapters, but not with every integration working immediately after a minimal install.

The npm tarball at `/tmp/cowrie-dist/cowrie-ai-1.2.0.tgz` contains the WASM SDK and CLI files. It was present before this audit and was not rebuilt in this run. Neither package was installed in a clean isolated environment or published to PyPI/npm. The README's Mac/Linux/Windows statement is not covered by this Linux build. “Zero migration” is a product aspiration; integration still requires wrapping process commands, configuration, framework callbacks, state paths, and policy choices.

The dependency-free claim is specifically true for the Rust core crates in `crates/cowrie-core/Cargo.toml` if their manifest has no dependencies. It should not be generalized to every packaging or runtime surface, which use Python, Node, vLLM, torch, or optional framework packages.

Evidence: [wheel builder](../setup.py), [Python package metadata](../pyproject.toml), [npm package manifest](../wasm/package.json).

### 8. Performance and binary-size table

**Verdict: receipts document several measured results, but conditions and comparison scope need to stay attached.** The vLLM, llama.cpp, Eureka, DMA, IVF, and verifier rows combine different hardware paths, data sizes, precision modes, warm/cold states, prototypes, and older receipts. The README discloses that one 10M IVF timing is a CUDA/O_DIRECT prototype while the shipped reader uses buffered CPU scoring, and that the historical llama.cpp SSM enum was corrected. These notes are important and should remain adjacent to claims wherever reused.

The latest WASM build measured `256,937` raw bytes and `104,690` gzip bytes in `make connectors`. That differs from README prose claiming `102.2 KiB` and differs from an earlier size in gains-and-uses docs. Build flags and packaging path affect the result. State one measurement method and regenerate all duplicated size claims from the same artifact.

The verifier timing is a microbenchmark on a small frame. It should not be described as the cost of full MCP handling, signature verification, storage reads, atlas generation, or application validation.

Evidence: [README benchmark table](../README.md), [WASM test output](../wasm/test_wasm.mjs), [historical receipts](../receipts/).

## Claim status summary

| Claim family | Status after this audit |
|---|---|
| Canonical encoding, verifier, bounded parsing, formalized laws | Demonstrated by current automated checks, within the specified format and properties |
| MCP virtualization and exact selected-field recovery | Demonstrated in local tests and fixtures |
| Token savings, accuracy lift, end-to-end speedup | Measured for one small, specific model/task benchmark; not generalizable as presently worded |
| Taint propagation and signature gate | Selected defined cases pass; completeness depends on host lineage capture and all relevant calls crossing the boundary |
| vLLM restart performance | Historical measured workload; current latest connector is packaged but not run against real vLLM here |
| LangGraph, PydanticAI, OpenAI Agents, Diffusers, ComfyUI | Local wrapper contracts pass; actual upstream SDK compatibility not verified in this environment |
| Cloudflare Workers | Local implementation tests pass; deployment-level guarantees unmeasured |
| LanceDB | Synthetic cookbook passes; installed upstream integration not verified |
| Formal verification | Current formal target passes its specified laws and mutant controls; scope is limited to encoded model and assumptions |
| Adversarial WASM path | Incomplete due to threshold/fixture mismatch |
| Python/npm distribution | Local Linux wheel succeeds; public install, other platforms, and clean-machine UX unverified |
| Universal security, compliance, “any” compatibility, zero migration | Not supported as broad guarantees by current evidence |

## Suggested wording supported by this evidence

“Cowrie provides a canonical container and compact views for structured AI records, with retrieval of selected stored values and policy gates based on declared lineage. Its local tests cover a stdio MCP proxy, selected framework adapters, and compatible engine-specific checkpoints. Published performance results are workload-specific. Cowrie does not independently establish source truth or complete causal lineage, and deployments must ensure relevant operations pass through its integration boundary.”

For product pages, qualify each speed and accuracy number with model, hardware, task set, payload range, cold/warm conditions, and receipt. Label connectors as “unit-tested with local fixtures” until each supported upstream version has an end-to-end test. Keep security language on declared-lineage policy enforcement rather than general prompt-injection prevention.

## SUMMARY

Cowrie's core formats, selected policy behavior, and local connector paths have substantial passing verification. The current checkout also packages successfully. The strongest benchmark claims are specific to their receipts and should not imply general performance. Several newly advertised ecosystem integrations have only local-fixture coverage, live vLLM compatibility was not testable here, and the WASM adversarial sequence currently aborts because its test response is below the configured virtualization threshold. Universal security, compliance, compatibility, and zero-migration claims exceed the evidence reviewed.
