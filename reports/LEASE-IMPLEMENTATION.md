# Carbon Autonomy Leases — Implementation Report

- **Branch:** `feat/autonomy-leases` (branched from `feat/carbon-audit-fixes` @ `f94c2c3`, worktree `/tmp/cowrie-lease`, `CARGO_TARGET_DIR=/tmp/lease-cargo-target`)
- **Constraints honored:** Zero external Rust dependencies added; frozen 33-variant `CowrieError` C-ABI intact (`33/33`); `formal/` untouched; no push; no merge.

---

## 1. What Shipped

### 1.1 `crates/cowrie-core` (`src/lease.rs`, `src/ffi.rs`, `include/cowrie.h`)
- **Tiered Autonomy Model (`LeaseTier::T0 | T1 | T2`):**
  - **T0 (Observe):** Local reads/search always allowed without a lease; secret paths remain unconditionally blocked.
  - **T1 (Reversible workspace writes):** Enforced inside a host-pinned canonical `workspace_root`; refuses secret paths, `..` traversal, existing and dangling symlink escapes, intra-workspace symlink aliasing, `denied_path_globs`, and executable/config surfaces (`build.rs`, `Makefile`, `*.mk`, `.git/hooks/**`, `.git/config`, `.mcp.json`, `.claude/**`, `setup.py`, `Cargo.toml`, `.cargo/config*`). Files/writes exceeding `max_snapshot_bytes` are marked non-reversible and automatically escalated to **T2**.
  - **T2 (Irreversible or external):** Default deny; never auto-covered by a T1 lease. Covered only by an explicit `high_risk` T2 lease (`high_risk` flag, hard-capped TTL ≤ 300 s, named actions & non-wildcard tool globs, separate domain-separated `COWRIE_LEASE_V1_HIGH_RISK\0` co-signature, and zero new tainted reads since `taint_root_at_issue`) or a fresh per-call `COWRIE_CAP_V2` approval.
- **Signed Lease Token (`COWRIE_LEASE_V1`):**
  - Deterministic, length-prefixed, domain-separated Ed25519 preimage (`COWRIE_LEASE_V1\0`) covering all 17 fields (`lease_id`, `subject`, `workspace_root`, `tier`, `allowed_actions[]`, `allowed_tool_globs[]`, `denied_path_globs[]`, `taint_root_at_issue`, `max_actions`, `max_bytes_written`, `max_external_calls`, `max_spend_units`, `issued_at`, `expires_at`, `checkpoint_every_s`, `nonce`, `flags`).
  - Separate Ed25519 co-signature over `COWRIE_LEASE_V1_HIGH_RISK\0 || SHA-256(preimage)` for `high_risk` T2 leases (with optional distinct `--high-risk-pubkey` dual-control key).
  - Hard TTL caps (`28,800 s` / 8 h for T0/T1; `300 s` for `high_risk` T2); mutually exclusive `single_use` (`max_actions == 1`, burns after 1 action) vs `long_lease` flags.
- **Replay & Revocation Defense:**
  - Single-activation replay protection reusing V2's durable `CWNL0002` `NonceLedger` (`0600`, `O_NOFOLLOW`, `fsync`).
  - `StatelessLeaseChallengeVerifier` reusing V2's monotonic-epoch HMAC challenge pattern (`COWRIE_LEASE_CHAL_V1\0`).
  - Local `RevocationList` (`0600` atomic writes, `O_NOFOLLOW` fail-closed reads, checked on every leased call with zero network I/O).
- **Content-Addressed Reversibility, Durable Budgets & Checkpoint Digests:**
  - `LeaseStateStore` (refuses living inside `workspace_root`) persists atomic `0600` budget state and SHA-256-verified CAS pre-image/post-image blobs under `<state-dir>/blobs/`.
  - `rollback_lease_to_seq` verifies every target path and pre-image blob SHA-256 before atomically restoring modified files (with original mode) and removing newly created files in reverse sequence order.
  - `build_checkpoint_digest` emits compact `COWRIE_LEASE_DIGEST_V1` JSON (`files_changed`, `external_calls`, `tainted_reads_since_checkpoint`, `actions_remaining`, `budget_burn`, `flagged_actions`) with a deterministic content-addressed 34-byte multihash `digest_cid`.
- **Policy Schema (`LeasePolicy` / `LeaseIssueRules`):**
  - Small, explicit `"leases"` section in `--policy` JSON (`require_lease`, `allow_high_risk`, `max_tier`, default/max TTLs, `default_checkpoint_every_s`, `max_snapshot_bytes`, `allowed_workspace_roots`, `allowed_path_globs`, `denied_path_globs`, and `issue_rules` budget ceilings + `require_separate_high_risk_key`).
- **Additive C-ABI (`ffi.rs`, `cowrie.h`):**
  - Added `cowrie_lease_v1_sign_json`, `cowrie_lease_v1_verify_json`, and `cowrie_lease_check_path` (all `catch_unwind`-guarded, zero changes to frozen `CowrieError` codes `1..=33`).

### 1.2 `crates/cowrie-cli` (`src/main.rs`, `src/lease_cmd.rs`)
- **Local `mcp-proxy` enforcement:**
  - Added `--lease <lease.json>`, `--lease-pubkey <64-hex|path.pub>`, `--high-risk-pubkey`, `--workspace-root`, `--lease-state-dir`, `--revocations`, `--require-lease`, and `--max-snapshot-bytes`.
  - Verifies lease at startup and on renewal (both atomic file hot-reload and `cowrie/lease_renew` JSON-RPC), resolves paths against host-pinned `workspace_root` (ignoring child CWD), checks budgets atomically, appends `lease_id` to `.cwwal` on activation/renewal/action/completion/refusal, preserves `--mode observe` without a lease, and preserves 100% backward compatibility for non-lease v1.3 V2 mode.
- **`cowrie lease` subcommands:**
  - `cowrie lease issue`
  - `cowrie lease verify`
  - `cowrie lease revoke`
  - `cowrie lease digest --lease <id> --since <seq>`
  - `cowrie lease rollback --lease <id> --to <seq>`

### 1.3 Python Bindings & Guard (`python/cowrie/__init__.py`, `python/cowrie/integrations/guard.py`)
- Added `cowrie.sign_lease_v1`, `cowrie.verify_lease_v1`, and `cowrie.check_lease_path` backed directly by audited Rust `libcowrie_core`.
- Extended `CowrieToolGuard` with optional `lease`, `lease_pubkey_hex`, `high_risk_pubkey_hex`, `require_lease`, `revoked_lease_ids`, `renew_lease()`, `revoke_lease()`, and `lease_digest()`.

### 1.4 Documentation
- [`docs/AUTONOMY-LEASES.md`](../docs/AUTONOMY-LEASES.md) — full model, binary/JSON token layout, state machine, policy schema, checkpoint digest, rollback, threat model, and 3 worked examples (single-use fix, 4-hour refactor lease, high-risk deploy lease).

---

## 2. What Was Deferred

1. **WASM / Cloudflare Workers Mediator lease enforcement (`wasm/mcp-mediator.mjs`):** Core `LeaseTokenV1` verification compiles cleanly to `wasm32-unknown-unknown`, while filesystem snapshotting/rollback is host-only; wiring `COWRIE_LEASE_V1` into the JS/Workers mediator is deferred to a follow-up PR.
2. **Control-Plane remote CRL/keyset sync & OIDC approver attribution:** Local file revocation and dual-key Ed25519 co-signing shipped in Apache-2.0 Core; fleet-wide signed CRL streaming and OIDC/KMS issuance remain in the enterprise Control Plane layer (`reports/CONTROL-PLANE.md`).
3. **Directory-tree / permission-only / rename-pair snapshotting:** First cut reversibly snapshots regular files under `max_snapshot_bytes` (edits, creates, deletes) and fails closed by escalating non-regular targets and files above `max_snapshot_bytes` to T2.
4. **Formal Bend / Lean 4 proofs for lease invariants:** `formal/` was intentionally left untouched per task scope; lease state-machine laws can be added to `formal/` in a dedicated formal verification pass.

---

## 3. Verification & Test Counts

All suites executed on `/tmp/cowrie-lease` with `CARGO_TARGET_DIR=/tmp/lease-cargo-target`:

| Suite | Result | Details |
| :--- | :--- | :--- |
| Rust Release + WASM32 Build | **PASS** | 0 warnings (native `cowrie-core` + `cowrie-cli` + `wasm32-unknown-unknown`) |
| `harness/check_err_codes.py` | **PASS** | `33/33` frozen `CowrieError` variants verified |
| `cargo test --release` | **PASS** | `31/31` Rust unit tests (`27` existing + `4` new comprehensive lease test suites) |
| `tests/test_autonomy_leases.py` | **PASS** | `7/7` E2E test suites (live `cowrie mcp-proxy`, `cowrie lease` CLI, `.cwwal`, rollback, hot-reload, Python `CowrieToolGuard`) |
| `tests/test_security_v1_3_adversarial.py` | **PASS** | `12/12` attack classes, **`205/205` attacks refused** (`SECURITY_DONE`) |
| `tests/test_carbon_audit_regressions.py` | **PASS** | `9/9` Carbon v1.3.0 audit regression tests |
| `tests/test_evidence_bundle.py` | **PASS** | `7/7` offline evidence bundle scenarios |
| `python/cowrie/conformance.py` | **PASS** | `100%` (50 golden + 100 fuzz + 12 neg + bitflips + DoS + 99 truncations + CWAL + CWZM) |
| `tests/test_ecosystem_connectors.py` | **PASS** | `8/8` connectors (LangGraph, PydanticAI, OpenAI Agents, Diffusers, LanceDB, Native/WASM CLI) |
| `tests/test_adversarial_and_legacy.py` | **PASS** | `6/6` (zero-dep audit, Python 3.10 AST, strict C99 ABI, hostile proxy/guard) |
| `tests/test_vllm_kv_connector_unit.py` | **PASS** | `7/7` vLLM KV connector unit tests |
| `node wasm/test_wasm.mjs` & `test_adversarial.mjs` | **PASS** | 150 vectors + 20 neg/DoS + 14 Merkle + Ed25519 + `4/4` WASM/Workers adversarial |

---

## 4. Residual Risk

1. **Userspace Proxy vs. Malicious Child MCP Server (TOCTOU & Side-Channel Writes):** `cowrie mcp-proxy` enforces path canonicalization, pre-image snapshotting, and post-image reconciliation at the MCP JSON-RPC boundary, but does not provide kernel/OS sandboxing. A compromised child MCP server could ignore JSON-RPC arguments or race a symlink swap between check and write. **Mitigation:** Pair `cowrie mcp-proxy` with an OS sandbox (container, Landlock, seccomp, or microVM) restricted to `workspace_root`; Cowrie flags post-write anomalies (unexpected symlinks or post-write cap overruns) in the checkpoint digest.
2. **File-Path Extraction Coverage for Custom Tools:** Standard MCP path keys (`path`, `file_path`, `target`, `dest`, `source`, `edits[]`, etc.) are extracted and T1 write tools without an explicit path key fail closed (`missing_target_path`). Custom MCP servers using non-standard path keys should declare explicit `--policy` mappings or adopt standard keys.
3. **Host Key & Clock Custody:** Lease security depends on keeping Ed25519 signing seeds (especially the high-risk co-signer seed) off agent-accessible hosts and maintaining a trustworthy host clock (failing closed if clock precedes `UNIX_EPOCH`).
4. **Local Revocation File Scope:** Local `revocations.json` provides zero-network instant revocation on a single host; multi-host fleets require Control-Plane revocation sync.
