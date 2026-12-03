# Cowrie Ecosystem Connectors & Runtime Adapters (`v1.3.1`)

Runtime adapters connecting one zero-dependency Rust/WASM core (`libcowrie_core`, `cowrie` CLI, `cowrie_core.wasm`) into inference engines, agent frameworks, creative pipelines, vector stores, and edge platforms.

> **Install (`v1.3.1`):** **`cowrie-ai==1.3.1` is published on PyPI** (`pip install cowrie-ai==1.3.1`, sdist + `manylinux_2_39_x86_64` wheel) and on [GitHub Releases (`v1.3.1`)](https://github.com/OmenWorks/cowrie/releases/tag/v1.3.1). npm `cowrie-ai` and crates.io `cowrie-core`/`cowrie-cli` are **not published** — build those targets from source with `make wasm` / `cargo build --release`.

## Quick Matrix

| Target | Install / Path | Entrypoint | Core Capability |
|---|---|---|---|
| **MCP / Claude Code / Cursor** | `pip install cowrie-ai==1.3.1` | `cowrie mcp-proxy --virtualize -- <cmd>` · `cowrie mcp-config` · `cowrie lease` | Local virtualization (`cowrie_get`), `0x80` provenance & taint gate, Capability V2 (`COWRIE_CAP_V2`), Autonomy Leases (`COWRIE_LEASE_V1`), secret-path blocking, `.cwwal` audit |
| **vLLM 0.15+ (V1 Engine)** | `pip install cowrie-ai==1.3.1` (auto plugin) · [`vllm/`](vllm/) | `CowrieKVConnectorV1` · [`demo_restart_kv.py`](vllm/demo_restart_kv.py) | V4 self-describing KV StatePages, Profile E/C admission gates (`>=32K` cloud, no `overlayfs`, Mamba fail-closed), `0600` HMAC/SHA-NI |
| **`llama.cpp`** | Header-only C++17 · [`llama-statepage/`](llama-statepage/) | `LlamaPrefixStateCache` · `LlamaCowrieMemory` | Verified hybrid `Q4_0` KV + `F32` SSM StatePage resume on local NVMe (Profile E) |
| **LangGraph / LangChain** | `pip install cowrie-ai==1.3.1` · [`langgraph.py`](../python/cowrie/integrations/langgraph.py) | `CowrieLangGraphGuard`, `wrap_tools()`, `wrap_tool_call()`, `CowrieAuditRecorder` | Virtual atlas + `cowrie_get`, `R2-Compact`, causal `0x80` + Capability V2 gate, `.cwwal` step log |
| **PydanticAI** | `pip install cowrie-ai==1.3.1` · [`pydantic_ai.py`](../python/cowrie/integrations/pydantic_ai.py) | `CowriePydanticAIGuard`, `@guard.tool`, `register_cowrie_get(agent)` | Preserves `RunContext` signatures; virtualizes oversized tool results & blocks tainted exec |
| **OpenAI Agents SDK** | `pip install cowrie-ai==1.3.1` · [`openai_agents.py`](../python/cowrie/integrations/openai_agents.py) | `CowrieOpenAIAgentsGuard`, `wrap_tools()`, `CowrieRunHooks` | Wraps `FunctionTool.on_invoke_tool`, auto-injects `cowrie_get`, strips `_cowrie_*` control params |
| **ComfyUI** | `pip install cowrie-ai==1.3.1` · symlink [`comfyui/`](comfyui/) to `custom_nodes/` | `CowrieCanonicalConditioningCache`, `CowrieWorkflowTrustGate`, `CowriePromptLens` | Key-order-invariant `CWSP` conditioning cache, `0x80` + Capability V2 workflow gate |
| **Hugging Face Diffusers** | `pip install cowrie-ai==1.3.1` · [`diffusers/`](diffusers/README.md) | `wrap_pipeline_encode_prompt(pipe)` · `CowrieDiffusersCache` | 1-line `CWSP` NVMe cache for `encode_prompt` (`FLUX` / `SD3` / `Wan`), HMAC + `mmap` |
| **Cloudflare Workers** | Build from source · [`cloudflare-workers/`](cloudflare-workers/README.md) | `createCowrieWorker(wasmModule)` (`POST /mcp`, `/v1/verify`, `/v1/lens`, `/v1/declassify/challenge`) | Zero-import V8 Isolate MCP gateway + Durable Object nonce/taint persistence + stateless V2 challenge |
| **LanceDB → Sealed MCP** | `pip install cowrie-ai==1.3.1` · [`lancedb/`](lancedb/README.md) | `query_lancedb_sealed()`, `seal_lancedb_hits()`, [`cookbook_lancedb_mcp.py`](lancedb/cookbook_lancedb_mcp.py) | Hoists float vectors to `$tensor`, seals 16 KB Merkle `CWRF`, emits Mealy-fenced MCP result |
| **Eureka LLM & Creative v7** | [`eureka/`](eureka/) | `llb_cowrie.h`, `cowrie_route.h`, `ec_cowrie.{h,c}` | Edge StatePages, encoder/DAG caching, and S3 semantic capsules |
| **Browser / Node WASM** | Build from source (`make wasm`, npm `cowrie-ai` not published) · [`wasm/`](../wasm/) | `createCowrieWasm` · `CowrieMcpMediator` | Zero host imports (`135.2 KiB` gzipped in `v1.3.1`, [`receipt_v1_3_wasm_and_binaries.json`](../receipts/receipt_v1_3_wasm_and_binaries.json)), Capability V2 + `StatelessChallengeVerifier`, `706/706` WASM-applicable cases in the `753`-case differential harness |

---

## Symmetric `v1.3.1` Core Guarantees Across Every Adapter

1. **Fail-Closed Verified `StatePages` (`CWSP`):** `verify_hash=True` always on; empty `expected_doc_cid`, empty `expected_runtime_id`, empty `expected_model_sha`, and `verify_hash=False` are unconditionally rejected at the C-ABI boundary.
2. **Taint-Preserving Lenses, `A2-Split`, and `S3` Capsules:** Taint metadata (`_meta.cowrie` + `BIT_TAINTED = 0x80`) survives payloads under 16 KB, B2-b virtualization, `cowrie_get` slices, `A2-Split` canonicalization, and `S3` semantic capsules.
3. **Capability Tokens V2 (`COWRIE_CAP_V2`) & Host Lineage Hardening:** Replaces blank-check V1 tokens with Ed25519 tokens bound to `(target_cid, action, tool, canonical_args_hash, destination, session_id, issued_at, expiry, single-use nonce)`. V1 downgrades, in-band `_cowrie_parents`, secret-path reads (including symlinks), and lying/mutated MCP `tools/list` responses are refused and logged. See [`docs/SECURITY.md`](../docs/SECURITY.md).
4. **Crash-Safe `.cwwal` Audit & Durable Nonce Persistence:** `0600` SHA-256 hash-chained write-ahead log (`cowrie.Wal`) and `CWNL0002` durable nonce ledger (`fsync`'d across restarts).
