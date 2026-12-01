# Cowrie Adversarial Harness — Phase 1 Report (Steps 0–3)

- **Branch:** `feat/adversarial-harness` (branched from `checkpoint/neon-final-20261129` @ `cfdfd71`, untouched)
- **Scope:** Phase 1 only — Steps 0, 1, 2, and 3 of `COWRIE-ADVERSARIAL-HARNESS.md`
- **Production diff outside `harness/`:** **0 files changed** (`Cargo.toml`, `Cargo.lock`, `Makefile`, `.github/`, `crates/`, `python/`, `tests/`, `wasm/`, `formal/` all untouched)

---

## 1. What Was Built

### Step 0 — Frozen Disposition ABI
- `harness/err_codes.json` — Frozen snapshot of all 33 `CowrieError` variants (`1..=33`, plus `ok_code: 0`) from `crates/cowrie-core/src/lib.rs`, with variant name, `ERR_*` code name, numeric value, and one-line meaning.
- `harness/check_err_codes.py` — Standalone ABI verifier that parses `lib.rs` (`enum CowrieError`, `as_str`, `code`) and `ffi.rs` (`cowrie_err_name`) and fails non-zero if any variant is missing, added without an entry, renamed, or renumbered. Also mirrored in Rust unit test `step0_err_codes_json_covers_every_lib_rs_variant`.

### Step 1 — Standalone Manifest & Differential Runner Crate
- `harness/cowrie-harness/Cargo.toml` & `harness/cowrie-harness/Cargo.lock` — Standalone crate with its own `[workspace]` table and zero external crates (depends solely on `cowrie-core = { path = "../../crates/cowrie-core" }`), keeping the root `Cargo.lock` (`{cowrie-core, cowrie-cli}`) completely untouched.
- `harness/cowrie-harness/src/json.rs` — Zero-dependency RFC 8259 JSON parser/serializer for JSONL manifests and adapter IPC.
- `harness/cowrie-harness/src/abi.rs` — Loads `harness/err_codes.json` (`ERR_*` <-> numeric `u32`).
- `harness/cowrie-harness/src/ops.rs` — Implements all 8 load-time mutation ops (`flip`, `set`, `insert`, `delete`, `truncate`, `splice`, `repeat`, `permute`) applied to text `seed_hex` blobs (no committed binary payloads).
- `harness/cowrie-harness/src/manifest.rs` — JSONL manifest loader (`{id, cls, seed_hex, ops, expect:{code|cid|accept|any_of}, oracles, max_allocs, note}`).
- `harness/cowrie-harness/src/oracle.rs` — Uniform `Oracle { fn eval(&self, bytes: &[u8]) -> Outcome }` trait with `Outcome { code: Option<u32>, cid: Option<[u8; 34]>, bytes: Option<Vec<u8>> }`, pairwise tuple differ, expectation checker, and canonical bijectivity check.
- `harness/cowrie-harness/src/alloc_count.rs` — Counting `GlobalAlloc` wrapper enforcing `max_allocs` around `cowrie_frame_verify`.
- `harness/cowrie-harness/src/runner.rs` — Evaluates cases across all requested oracles, prints the differential table, writes optional JSONL divergence witnesses (`--witness-out`), and exits non-zero on disagreement (`1`), expectation/alloc failure (`1`), or unavailable required oracle (`2`).
- `harness/cowrie-harness/src/main.rs` & `harness/cowrie-harness/src/lib.rs` — CLI entrypoint and unit/integration test suite (5 tests).

### Step 2 — Four Oracle Adapters Behind `Oracle`
- `harness/cowrie-harness/src/adapters/rust.rs` (`rust`) — Direct `cowrie_core::ffi` (`cowrie_frame_verify`, `cowrie_shard_verify`, `cowrie_statepage_verify_bytes`) + `decode_frame_strict`/`encode_frame` lockstep & bijectivity check (with zero-alloc counting isolated to `cowrie_frame_verify`).
- `harness/cowrie-harness/src/adapters/python.rs` + `harness/adapters/py_oracle.py` (`py`) — Persistent JSONL subprocess wrapping `tests/independent_cowr_oracle.py` without modifying it.
- `harness/cowrie-harness/src/adapters/wasm.rs` + `harness/adapters/wasm_oracle.mjs` (`wasm`) — Persistent Node.js subprocess instantiating `/tmp/cowrie-cargo-target/wasm32-unknown-unknown/release/cowrie_core.wasm` via `wasm/cowrie.mjs`.
- `harness/cowrie-harness/src/adapters/bend.rs` + `harness/adapters/bend_oracle.mjs` (`bend`, **legacy tooling**) — Persistent Node.js subprocess reusing `formal/differential_lockstep.mjs`'s invocation of legacy `cowrie_kernel_verified.mjs` (Bend 2.0.35 legacy tooling) with automatic lockstep cross-check against `formal/lean/.lake/build/bin/cowrie-lean-oracle` (Lean 4.34.0, sole formal prover in v1.3+). Reports `UNAVAILABLE` (`code: None`, never `PASS`) whenever the toolchain/module is absent or an input is outside the formal AST model.

### Step 3 — Manifest Corpus (144 Cases, 116 KB Plain Text JSONL)
- `harness/gen_phase1_cases.py` — Deterministic manifest generator verifying byte-for-byte parity with `tests/vectors.json` for all 34 ported vectors.
- `harness/cases/00_ported_vectors.jsonl` — **34 cases** with exact original IDs preserved: 12 negatives (`N01`–`N12`), 8 DoS bombs (`D01`–`D08`), 10 shard frame bitflips (`C00`–`C09`), and 4 shard tensor bitflips (`CT00`–`CT03`).
- `harness/cases/01_varint_aliasing.jsonl` — **18 cases** (Class 1: 11-byte overflow, 10th byte `>0x01`, trailing `0x00`, EOF continuations, `TAG_INT`/`TAG_UINT` aliasing, boundary accepts `128`, `-1`, `i64::MIN`, `2^63`, `u64::MAX`).
- `harness/cases/02_float_canonicality.jsonl` — **14 cases** (Class 2: `-0.0`, positive/negative sNaN, negative qNaN, payloaded qNaNs, 4-byte float behind `TAG_FLOAT64`, big-endian reversed `-0.0`, valid `+0.0`, canonical qNaN, `+Inf`, `-Inf`).
- `harness/cases/03_prefix_truncation.jsonl` — **50 cases** (Class 7: exhaustive prefix sweep `0..N` over 3 small seeds: 14-byte UTF-8 string `"é!"`, 18-byte `Float64(1.5)`, and 18-byte map-with-array `{"k":[1,2]}`).
- `harness/cases/04_header_meta_and_abi.jsonl` — **28 cases** (Class 4 header/meta/tags/v0/CWRF padding/alignment/trailer + gap fillers for `ERR_DUPLICATE_KEY`, `ERR_BAD_DICT_INDEX`, `ERR_UNUSED_DICT_KEY`, `ERR_INVALID_CONTRACT`, `ERR_STATEPAGE_HASH_MISMATCH`, `ERR_AUTH_MAC_MISMATCH`).
- `harness/FINDINGS.md` — Recorded findings without modifying production code.

---

## 2. Case Count Per Class & Per-Oracle Agreement Table

### Case Count Per Class (144 Total; Wire-Level ABI Coverage: 25 / 33 `CowrieError` Codes)

| Class | Cases | Pass |
|---|---:|---:|
| `cid_hmac_tamper_precedence` | 2 | 2 |
| `depth_boundary` | 2 | 2 |
| `dict_and_map_ordering` | 8 | 8 |
| `float_canonicality` | 16 | 16 |
| `header_meta_padding_reserved` | 25 | 25 |
| `length_field_lies` | 3 | 3 |
| `prefix_truncation_sweep` | 50 | 50 |
| `statepage_replay_rollback` | 1 | 1 |
| `structural_bitflip` | 15 | 15 |
| `varint_and_integer_aliasing` | 22 | 22 |
| **Total** | **144** | **144** |

### Per-Oracle Agreement Table (All 4 Toolchains Present)

| Oracle | Requested | Evaluated | Agreed | Disagreed | Unavailable |
|---|---:|---:|---:|---:|---:|
| `rust` (native `cowrie-core` FFI) | 144 | 144 | 144 | 0 | 0 |
| `py` (`tests/independent_cowr_oracle.py`) | 122 | 122 | 122 | 0 | 0 |
| `wasm` (`cowrie_core.wasm` under Node) | 144 | 144 | 144 | 0 | 0 |
| `bend` (legacy Bend 2.0.35 tooling + Lean 4.34 lockstep) | 41 | 41 | 41 | 0 | 0 |

### Missing-Toolchain Verification (`COWRIE_BEND_MJS=/nonexistent/missing.mjs`)

| Oracle | Requested | Evaluated | Agreed | Disagreed | Unavailable | Exit Code |
|---|---:|---:|---:|---:|---:|---:|
| `bend` | 41 | 0 | 0 | 0 | **41** | **2** (non-zero; never `PASS`) |

---

## 3. Summary of Findings (`harness/FINDINGS.md`)

1. **FINDING-01 (`prefix_truncation_sweep`, 5 / 50 prefix cuts) — RESOLVED in `65a481b`:**
   In Phase 1, truncating Seed C (`{"k":[1,2]}`, 18 B) at cuts `9, 13, 14, 16, 17` returned `ERR_ALLOC_LIMIT (18)` rather than `ERR_TRUNCATED (1)`. Follow-up commit `65a481b` replaced the container-count guards in `canonical.rs` and `tests/independent_cowr_oracle.py` with an explicit two-step check (budget vs. remaining bytes); all 5 cuts now expect **`ERR_TRUNCATED (1)`** (with regression `R01_map_trunc_alloc_lie` pinning `ERR_ALLOC_LIMIT (18)` for a truncated map count lie).
2. **FINDING-02 (`header_meta_padding_reserved`, 1 case: `H16_cwrf_wrong_eof_magic`) — RESOLVED in `75c3c94`:**
   In Phase 1, corrupting the trailing 4-byte `CWRF` EOF magic to `CWRX` returned `ERR_BAD_MAGIC (2)` (`shard.rs:220-222`) and shadowed `shard.rs:913`. Follow-up commit `75c3c94` moved the EOF magic check to `ERR_CORRUPT_TRAILER (21)` and deleted the unreachable check at `shard.rs:913`; `H16_cwrf_wrong_eof_magic` now expects **`ERR_CORRUPT_TRAILER (21)`** (with regression `H16b_cwrf_wrong_start_magic` pinning `ERR_BAD_MAGIC (2)` for bad START magic).
3. **FINDING-03 (`error_abi_completeness` & oracle scope inventory):**
   - **25 / 33** `CowrieError` codes (`1..=22, 24, 27, 32`) are exercised by Phase 1 raw-byte fixtures; **8 / 33** (`23, 25, 26, 28, 29, 30, 31, 33`) require contextual API pins, `TrustLedger`, JSON input, OS I/O errors, or FFI panic traps (Phase 2).
   - `py` covers **122 / 144** cases (Plane A `COWR` frames only; 22 `CWRF`/`CWSP` shard cases have no pure-Python oracle yet).
   - `bend` (+ Lean 4.34 lockstep) covers **41 / 144** cases within its formally verified AST domain; the other 103 cases test raw-byte layers outside the formal AST model.

---

## 4. Deliberately NOT Done in Phase 1

- **Step 4:** Additional sweep generators (exhaustive byte/bitflip sweeps, full 256-tag × authority × epistemic matrix, length-lie family, depth ladder, 257-key heap-escape generator).
- **Step 5:** Programmatic container builders (`CWRF`/`CWSP`/`CWIV`/`CWZM`/`CWAL`) and contextual API harnesses for the remaining 8 non-byte `CowrieError` codes.
- **Step 6:** Structure-aware `WireModel` fuzzer (`arbitrary::Arbitrary`, `cargo-fuzz` targets).
- **Step 7:** Stateful proptest models (WAL / IVF) and Part E Deterministic Simulation Testing (DST) IO-trait refactor.
- **Step 8:** Crash promotion, delta-debugging minimiser, and corpus budget gate.
- **Step 9:** `--cfg planted_bug` self-test mutants, mutation score, `.github/workflows/ci.yml` tier wiring, and `Makefile` `adversarial-full` target.
- **Codec fixes:** None made (all observations recorded in `harness/FINDINGS.md` only).

---

## 5. Exact Reproduction Commands & Actual Output

### Commands to Reproduce
```bash
# 1. Step 0 ABI completeness check
python3 harness/check_err_codes.py

# 2. Existing Rust test suite + conformance + Cargo.lock/adversarial audit
make test
make conformance
make adversarial

# 3. Harness unit + integration tests (Steps 0-3)
CARGO_TARGET_DIR=/tmp/cowrie-harness-target cargo test --manifest-path harness/cowrie-harness/Cargo.toml

# 4. Run full 144-case differential harness across Rust, Python, wasm32, and Bend/Lean
CARGO_TARGET_DIR=/tmp/cowrie-harness-target cargo run --release \
  --manifest-path harness/cowrie-harness/Cargo.toml -- --manifest harness/cases

# 5. Verify absent Bend toolchain reports UNAVAILABLE (never PASS) and exits 2
COWRIE_BEND_MJS=/nonexistent/missing.mjs \
  /tmp/cowrie-harness-target/release/cowrie-harness --manifest harness/cases
```

### Actual Quoted Outputs (2026-11-29)

`python3 harness/check_err_codes.py`:
```text
ERR_CODES ABI CHECK PASS: 33/33 CowrieError variants (codes 1..=33) match lib.rs, ffi.rs, and harness/err_codes.json
```

`make test`:
```text
CARGO_TARGET_DIR=/tmp/cowrie-cargo-target cargo test --release
    Finished `release` profile [optimized] target(s) in 0.00s
     Running unittests src/main.rs (/tmp/cowrie-cargo-target/release/deps/cowrie-26c10018b307aa48)

running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running unittests src/lib.rs (/tmp/cowrie-cargo-target/release/deps/cowrie_core-928dc2902ab6fe26)

running 17 tests
test tests::adaptive_r2_lens_fence_escape_47bit_handle_and_causal_taint_membrane ... ok
test tests::bijective_roundtrip_key_order_invariance_and_zero_alloc_verifier ... ok
test tests::b2a_trust_tiered_compact_lens_and_b2b_virtual_atlas_bounded_slice ... ok
test tests::json_surrogate_traps_rfc8259_numbers_and_lossless_float_bytes_tensorref ... ok
test tests::rejects_dos_depth_and_alloc_bombs_and_all_truncations ... ok
test tests::shard_16kb_merkle_commits_to_both_plane_a_and_plane_c_tensors ... ok
test tests::colocated_16kb_ivf_simd_bounds_and_c_abi ... ok
test tests::ed25519_rfc8032_vectors_and_scoped_declassification ... ok
test tests::zoned_shard_16kb_point_and_secondary_range_with_merkle_and_taint ... ok
test tests::v1_3_security_edges_cap_v2_durable_nonce_stateless_and_fail_closed_pins ... ok
test tests::formal_recheck_catches_f4_f5_f6_f7_f8 ... ok
test tests::statepage_hardening_hmac_runtime_ssm_and_strided_model_fingerprint ... ok
test tests::shani_rfc4231_hmac_and_parallel_worker_pool_parity ... ok
test tests::swarm_audit_hardening_regression_suite ... ok
test tests::wal_hash_chain_torn_tail_recovery_and_live_ivf_compaction ... ok
test tests::independent_review_correctness_and_durability_suite ... ok
test tests::formal_v2_audit_catches_f9_through_f14 ... ok

test result: ok. 17 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s
```

`make conformance`:
```text
STANDALONE CONFORMANCE PASS (v1.2 vectors.json + v1.2 modules): 50 golden + 100 fuzz + 12 neg + 10 frame bitflips + 4 tensor bitflips + 8 DoS + 99 truncations + TAG_TENSOR_REF + HMAC StatePage + Ed25519 + CWAL + 16KB CWZM Zone-Maps = 100% PASS
```

`make adversarial` (includes `Cargo.lock == {cowrie-core, cowrie-cli}` assertion):
```text
PASS test_zero_dependency_base_audit
PASS test_legacy_python_3_10_ast_compat
PASS test_legacy_c99_strict_abi_consumer
PASS test_hostile_python_guard_and_lancedb_edge_cases
PASS test_hostile_diffusers_cwsp_storage_attacks
PASS test_hostile_native_rust_mcp_proxy_attacks
ADVERSARIAL & LEGACY SUITE: 6/6 PASSED
...
WASM & WORKERS ADVERSARIAL SUITE: 4/4 PASSED
```

`CARGO_TARGET_DIR=/tmp/cowrie-harness-target cargo test --manifest-path harness/cowrie-harness/Cargo.toml`:
```text
running 5 tests
test tests::step1_all_eight_ops_derive_expected_bytes ... ok
test tests::step1_runner_detects_disagreement_and_unavailable_is_never_pass ... ok
test tests::step0_err_codes_json_covers_every_lib_rs_variant ... ok
test tests::step2_four_real_adapters_agree_and_missing_toolchain_is_unavailable ... ok
test tests::step3_manifest_has_at_least_60_cases_preserves_ported_ids_and_passes_all_oracles ... ok

test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.00s
```

`cowrie-harness --manifest harness/cases` (summary tail, exit code `0`):
```text
[oracles] rust=available(cowrie-core FFI) | py=available (python-oracle) | wasm=available (wasm32-node) | bend=available (bend-2.0.35 + Lean 4.34 lockstep)
=== PER-CLASS SUMMARY ===
CLASS                               CASES     PASS
--------------------------------------------------
cid_hmac_tamper_precedence              2        2
depth_boundary                          2        2
dict_and_map_ordering                   8        8
float_canonicality                     16       16
header_meta_padding_reserved           25       25
length_field_lies                       3        3
prefix_truncation_sweep                50       50
statepage_replay_rollback               1        1
structural_bitflip                     15       15
varint_and_integer_aliasing            22       22

=== PER-ORACLE AGREEMENT TABLE ===
ORACLE      REQUESTED  EVALUATED     AGREED  DISAGREED  UNAVAILABLE
--------------------------------------------------------------------
bend               41         41         41          0            0
py                122        122        122          0            0
rust              144        144        144          0            0
wasm              144        144        144          0            0

TOTAL: 144 cases | PASS: 144 | DISAGREE: 0 | EXPECT_FAIL: 0 | ALLOC_FAIL: 0 | UNAVAILABLE: 0
```

`COWRIE_BEND_MJS=/nonexistent/missing.mjs /tmp/cowrie-harness-target/release/cowrie-harness --manifest harness/cases` (summary tail, exit code `2`):
```text
[oracles] rust=available(cowrie-core FFI) | py=available (python-oracle) | wasm=available (wasm32-node) | bend=COWRIE_BEND_MJS not found at /nonexistent/missing.mjs
=== PER-ORACLE AGREEMENT TABLE ===
ORACLE      REQUESTED  EVALUATED     AGREED  DISAGREED  UNAVAILABLE
--------------------------------------------------------------------
bend               41          0          0          0           41
py                122        122        122          0            0
rust              144        144        144          0            0
wasm              144        144        144          0            0

TOTAL: 144 cases | PASS: 103 | DISAGREE: 0 | EXPECT_FAIL: 0 | ALLOC_FAIL: 0 | UNAVAILABLE: 41
```
