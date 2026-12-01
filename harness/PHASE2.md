# Cowrie Adversarial Harness — Phase 2 Report (Steps 4–6)

- **Branch:** `feat/adversarial-harness` (Phase 2 commits: `d48a397` Step 4, `8a4d42c` Step 5, `0e399b7` Step 6)
- **Scope:** Steps 4, 5, and 6 of `COWRIE-ADVERSARIAL-HARNESS.md`
- **Hard-limit compliance:**
  - Zero edits to `.github/workflows/ci.yml`, `tests/independent_cowr_oracle.py`, existing `Makefile` gate targets, existing Phase 1 manifests (`00_..04_*.jsonl`), or any file under `crates/`, `python/`, `wasm/`, `tests/`.
  - Root `Cargo.lock` untouched (`{cowrie-core, cowrie-cli}` verified by `test_zero_dependency_base_audit`); root `Cargo.toml` changed by only 1 line (`exclude = ["fuzz"]`).
  - Zero codec semantics modified; all Phase 2 findings recorded in `harness/FINDINGS.md` for dedicated fix / v1.3 spec lanes.

---

## 1. What Was Built

### Step 4 — Programmatic Sweep Generators (`d48a397`, 509 new cases → 655 total)
- **`harness/gen_step4_cases.py`** (zero external dependencies) generates four text-only JSONL manifests:
  - `harness/cases/05_step4_prefix_sweep.jsonl` (**147 cases**): Full prefix sweep (`0..=N`) over **8 new diverse Plane A seeds** (`S1_arr_scalars`, `S2_neg_int`, `S3_uint_max`, `S4_bytes`, `S5_utf8_emoji`, `S6_nested_map`, `S7_tensor_ref`, `S8_empty_nul_key`; **11 seeds total** with Phase 1). Every cut verifies outcome set `⊆ {ERR_TRUNCATED, OK}` with `max_allocs = 0`.
  - `harness/cases/06_step4_byteset_sweep.jsonl` (**66 cases**): Curated byte-set sweeps at documented structural offsets (not every bit of every byte):
    - Plane A seed `{"a":[1,2],"b":"hi"}` (25 B): `off=8` (`nkeys` dict length), `off=13` (`TAG_MAP` root tag), `off=14` (map count), `off=17` (nested array count), `off=18` (first element value; valid mutations pin exact delta-CID `!= seed_cid`), `off=24` (last string byte `'i'`; valid UTF-8 mutations pin delta-CID, invalid UTF-8 expects `ERR_INVALID_UTF8`).
    - CWRF `clean_shard` (33,742 B, offsets derived dynamically from header): footer `frame[0].offset` (`32768`), `frame[0].len` (`32776`), `frame[0].leaf[0]` (`32780`), `tensor[0].offset` (`33208`), `tensor[0].merkle[0]` (`33224`), stored shard Merkle root (`33690`), EOF trailer `footer_off` LSB/MSB (`33730`/`33737`), and EOF magic bytes 0 & 3 (`33738`/`33741`).
  - `harness/cases/07_step4_tag_boundaries.jsonl` (**256 cases**): Exhaustive coverage of **all 256 tag bytes** `0x00..=0xFF` (`TAG_00`..`TAG_ff`): 11 valid structured/scalar tags (`0x00..=0x0A`), 128 valid inline `FIXINT` tags (`0x40..=0xBF`), and all 117 reserved tags (`0x0B..=0x3F` and `0xC0..=0xFF`, explicitly covering `0x0B`, `0x3F`, `0xC0`, `0xFF`).
  - `harness/cases/08_step4_length_depth_keys.jsonl` (**40 cases**):
    - **Length-lie family (20 cases, `LL01`–`LL20`, all `max_allocs = 0`):** `nkeys=2^61` (EOF & trailing), `arr_cnt=2^60` (with 3B remaining), `map_cnt*2 > remaining` (both budget-safe `ERR_TRUNCATED` and over-budget/overflow `ERR_ALLOC_LIMIT`), `str`/`bytes`/`dict` len `0xFFFFFFFF`, `klen=65537`, `TENSOR_REF ndim=9`, dims product overflow (`f32`/`f64`/`q4_0`/`q8_0`), `space_len` `0`/`257`/`256`, `arena_idx` `2^32`/`u32::MAX`.
    - **Depth ladder (14 cases, `DL_*`, `max_allocs = 0`):** depths `63`, `64` (`OK`), `65`, `66`, `500` (`ERR_MAX_DEPTH`) for nested arrays and nested maps, plus alternating array/map depths `63/64/65/66`.
    - **Key-count escape (6 cases, `KE_*`):** `255`, `256`, `257` dictionary keys (both all-used `OK` and last-key-unused `ERR_UNUSED_DICT_KEY`).
- **Allocation counting upgrade (`harness/cowrie-harness`):**
  - Replaced global tracking flags in `alloc_count.rs` with thread-local `const { Cell::new(...) }` tracking gated by an atomic active-tracker count (safe in parallel `cargo test` and single-threaded CLI).
  - Added optional `min_allocs` enforcement alongside `max_allocs` in `manifest.rs`/`runner.rs`.
  - Unit test `step4_generators_and_key_count_escape_allocation_boundary` verifies exact counts on `cowrie_frame_verify`: **0 allocs at 255 keys**, **0 allocs at 256 keys**, and **2 allocs at 257 keys** (`KeyLenStore::Heap` + `KeyBitset::Heap`), plus failure on violated `min_allocs`/`max_allocs`.

### Step 5 — Programmatic Container Builders (`8a4d42c`, 98 new cases → 753 total)
- **`harness/cowrie-harness/src/builders.rs`** & **`src/bin/gen_step5.rs`** emit **7 valid container seeds** directly via `cowrie-core`'s real writers (zero hand-rolled container bytes), parse each emitted header/directory to derive every alignment/reserved slack range, compress long zero-padding runs via exact `repeat` ops (bit-identical roundtrip asserted), write structured provenance lines to `harness/container_provenance.jsonl`, and generate `harness/cases/09_step5_containers.jsonl` (**98 cases**):
  - `CWRF` multi-frame shard (tensors absent & tensors present) via `cowrie_core::shard::build_shard_16kb`
  - `CWSP` StatePage (unsigned & HMAC-SHA256 signed) via `cowrie_core::shard::save_statepage_atomic_ext_opts`
  - `CWIV` index (`k=2` clusters, `dim=8`) via `cowrie_core::ivf::write_colocated_ivf_shard`
  - `CWZM` zoned shard (4 sorted records) via `cowrie_core::zonemap::write_zoned_shard`
  - `CWAL` log (4 records: 3 frames + 1 tombstone) via `cowrie_core::wal::WalStore::{open,append_frame,append_tombstone}`
- Extended `harness/cowrie-harness` (`EvalContext { container, hmac_key }`) so `rust`, `wasm`, and `bend` (legacy Bend tooling + Lean 4.34 oracle lockstep) support explicit container routing and HMAC-keyed `CWSP` verification without changing Phase 1 auto-sniffing behavior.

### Step 6 — Structure-Aware Fuzzer in Separate Workspace (`0e399b7`)
- **`fuzz/` standalone workspace:** `[workspace] members = ["."]` in `fuzz/Cargo.toml`, `exclude = ["fuzz"]` in root `Cargo.toml`, and `fuzz/.gitignore` ignoring `/Cargo.lock`, `/target/`, `/corpus/`, `/artifacts/`, `/coverage/`.
- **`fuzz/src/wire_model.rs`:** `WireModel` (`arbitrary::Arbitrary`) with `CanonicalityKnobs` (`minimal_varint`, `sorted_dict`, `canonical_float`, `depth_limit`, `count_range`) and **16 dedicated single-rule post-processors** (`RuleViolation`), verified by `every_single_rule_post_processor_breaks_exactly_its_own_rule` (30 checks) to violate exactly one canonical rule each.
- **`fuzz/src/container_models.rs`:** Structure-aware `ShardModel`, `StatePageModel` (verified byte-for-byte identical to `save_statepage_atomic_ext_opts`), and `IvfModel`.
- **Four `cargo-fuzz` targets (`fuzz/fuzz_targets/`):** `frame`, `shard`, `statepage`, `ivf`.
- **Corpus discipline & tooling:**
  - `fuzz/seed_corpus.py` materializes the committed text seed corpus (`harness/cases/*.jsonl` + `fuzz/seeds/structured_seeds.jsonl`: **531,211 B**, **763 inputs** `≤ 1,000` and `≤ 10 MB`) into gitignored `fuzz/corpus/{frame,shard,statepage,ivf}/` obeying `-max_len=65536`.
  - `fuzz/promote_crash.py` promotes any crash artifact under `fuzz/artifacts/<target>/` into `harness/cases/10_fuzz_regressions.jsonl` with `"provenance": "fuzz-crash"` and exact hex seed + SHA-256.
  - `Makefile` adds manual/nightly `make fuzz-smoke` (`FUZZ_TIME ?= 300`, `FUZZ_MAX_LEN ?= 65536`, `FUZZ_RSS_MB ?= 512`, `ASAN_OPTIONS="detect_odr_violation=0:quarantine_size_mb=16"`), **not** in the PR gate.

---

## 2. Cases by Class & Per-Oracle Agreement (753 Total Cases)

### Manifest Breakdown (10 Text-Only JSONL Files, 528,963 B Total)

| File | Cases | Size (B) | Phase / Scope |
|---|---:|---:|---|
| `00_ported_vectors.jsonl` | 34 | 55,973 | Phase 1: ported `vectors.json` negatives, DoS, shard/tensor bitflips |
| `01_varint_aliasing.jsonl` | 18 | 5,582 | Phase 1: LEB128 varint & int/uint aliasing |
| `02_float_canonicality.jsonl` | 14 | 4,452 | Phase 1: `-0.0`, NaN spellings, canonical floats |
| `03_prefix_truncation.jsonl` | 51 | 14,349 | Phase 1: 3-seed prefix sweep + `R01_map_trunc_alloc_lie` |
| `04_header_meta_and_abi.jsonl` | 29 | 31,814 | Phase 1: header/meta/padding/reserved + ABI gap fillers |
| `05_step4_prefix_sweep.jsonl` | 147 | 46,731 | Step 4: 8 new diverse Plane A seeds (`0..=N` cuts; 11 seeds total) |
| `06_step4_byteset_sweep.jsonl` | 66 | 118,342 | Step 4: byte-set sweep at Plane A & CWRF structural offsets |
| `07_step4_tag_boundaries.jsonl` | 256 | 80,724 | Step 4: all 256 tag bytes `0x00..=0xFF` |
| `08_step4_length_depth_keys.jsonl` | 40 | 36,942 | Step 4: length lies (20), depth ladder (14), 255/256/257 key escape (6) |
| `09_step5_containers.jsonl` | 98 | 134,054 | Step 5: 7 container builders + header-derived padding & structural flips |
| **Total** | **753** | **528,963** | **All text-only JSONL; 0 committed binary blobs** |

### Cases by Class (753 / 753 PASS, 0.69 s Wall Time)

| Class | Cases | Pass |
|---|---:|---:|
| `cid_hmac_tamper_precedence` | 11 | 11 |
| `cwiv_index_poisoning` | 17 | 17 |
| `depth_boundary` | 16 | 16 |
| `dict_and_map_ordering` | 8 | 8 |
| `float_canonicality` | 16 | 16 |
| `header_meta_padding_reserved` | 318 | 318 |
| `length_field_lies` | 24 | 24 |
| `merkle_proof_forgery` | 7 | 7 |
| `prefix_truncation_sweep` | 202 | 202 |
| `statepage_replay_rollback` | 5 | 5 |
| `structural_bitflip` | 85 | 85 |
| `time_and_dos_bounds` | 6 | 6 |
| `varint_and_integer_aliasing` | 22 | 22 |
| `wal_replay_corruption` | 16 | 16 |
| **Total** | **753** | **753** |

### Per-Oracle Agreement Table (All 4 Toolchains Present)

| Oracle | Requested | Evaluated | Agreed | Disagreed | Unavailable |
|---|---:|---:|---:|---:|---:|
| `rust` (native `cowrie-core` FFI + readers) | 753 | 753 | 753 | 0 | 0 |
| `wasm` (`cowrie_core.wasm` under Node) | 706 | 706 | 706 | 0 | 0 |
| `py` (`tests/independent_cowr_oracle.py`) | 603 | 603 | 603 | 0 | 0 |
| `bend` (legacy Bend 2.0.35 tooling + Lean 4.34 lockstep) | 47 | 47 | 47 | 0 | 0 |

Wire-level ABI coverage: **25 / 33** `CowrieError` codes (`1..=22, 24, 27, 32`). The remaining 8 codes (`23, 25, 26, 28, 29, 30, 31, 33`) require contextual API expectations, `TrustLedger`, JSON parser input, OS I/O faults, or FFI panic traps.

---

## 3. Container Coverage Matrix (Step 5 Provenance & Coverage)

| Container | Builder Seed ID | Writer Function | Seed | Bytes | SHA-256 (prefix) | Header-Derived Padding Ranges | Manifest Cases (All / Step 5) | Oracles | Fuzz Target |
|---|---|---|---|---:|---|---|---:|---|---|
| `COWR` | Phase 1 + Step 4 seeds | `cowrie_core::canonical::encode_frame` | — | 10–1,941 | — | N/A (dense varint stream) | 603 / — | `rust`, `py`, `wasm`, `bend` | `frame` |
| `CWRF` (no tensors) | `cwrf_multi_no_tensors` | `cowrie_core::shard::build_shard_16kb` | `3227385857` | 16,562 | `de51fa838875abda` | `plane_a_pad [140..16384)` | 74 / 24 (`CWRF` total) | `rust`, `wasm` | `shard` |
| `CWRF` (with tensors) | `cwrf_multi_with_tensors` | `cowrie_core::shard::build_shard_16kb` | `3227385858` | 49,426 | `735fc9fa17e289bf` | `plane_a_pad [139..16384)`, `tensor0_pad [16448..32768)`, `tensor1_pad [32868..49152)` | ↑ (13 no-tens + 11 tens) | `rust`, `wasm` | `shard` |
| `CWSP` (unsigned) | `cwsp_unsigned` | `cowrie_core::shard::save_statepage_atomic_ext_opts` | `3227385859` | 32,862 | `c0a0abff5f6ba0b0` | `hmac_slot_unused [308..340)`, `page0_pad [340..16384)`, `plane_c_state_pad [16480..32768)` | 29 / 26 (`CWSP` total) | `rust`, `wasm`, `bend` | `statepage` |
| `CWSP` (HMAC-SHA256) | `cwsp_hmac` | `cowrie_core::shard::save_statepage_atomic_ext_opts` | `3227385860` | 32,862 | `e9e79b3d3a96636d` | `page0_pad [340..16384)`, `plane_c_state_pad [16480..32768)` | ↑ (16 unsigned + 10 HMAC) | `rust`, `wasm`, `bend` | `statepage` |
| `CWIV` (`k=2, dim=8`) | `cwiv_2cluster` | `cowrie_core::ivf::write_colocated_ivf_shard` | `3227385861` | 81,920 | `8674971a81618542` | `hdr_pad [32..16384)`, `cent_pad [16400..32768)`, `toc_pad [32816..49152)`, `cluster0_pad [49200..65536)`, `cluster1_pad [65608..81920)` | 18 / 18 | `rust` | `ivf` |
| `CWZM` (4 records) | `cwzm_zoned` | `cowrie_core::zonemap::write_zoned_shard` | `3227385862` | 49,152 | `6bd920e860381494` | `hdr_reserved [12..16)`, `hdr_pad [82..16384)`, `data_page0_pad [16576..32768)`, `zonemap_tail_pad [32832..49152)` | 13 / 13 | `rust` | — (Step 7+) |
| `CWAL` (4 recs + tombstone) | `cwal_4rec_tombstone` | `cowrie_core::wal::WalStore::{open,append_frame,append_tombstone}` | `3227385863` | 462 | `8132d97ae9689c7c` | `rec0..3_reserved` (`[37..40)`, `[141..144)`, `[245..248)`, `[363..366)`) | 16 / 16 | `rust` | — (Step 7 DST) |

Full provenance lines are committed in `harness/container_provenance.jsonl` and verified for determinism by unit test `step5_container_builders_are_deterministic_and_cover_all_five_formats`.

---

## 4. Fuzz Targets & Real Smoke Run Metrics (`cargo-fuzz` + ASan)

- **Toolchain:** `rustc 1.102.0-nightly (2be539647 2026-11-29)`, `cargo-fuzz 0.13.2`, `libfuzzer-sys 0.4.13`, `arbitrary 1.5.0`, AddressSanitizer + sancov inline-8bit-counters (`-max_len=65536`, `-timeout=2`, `ASAN_OPTIONS="detect_odr_violation=0:quarantine_size_mb=16"`).
- **Seed corpus:** `531,211 B` committed text (`763` inputs `≤ 1,000`, `≤ 10 MB`), materialized into gitignored `fuzz/corpus/`: `frame=489`, `shard=75`, `statepage=28`, `ivf=4` (`19` inputs `> 65536 B` skipped under `-max_len=65536`).

### Full `FUZZ_TIME=300` Smoke Run (5,532,927 Total Runs, 0 Crashes)

| Target | Wall Time | Iterations (`DONE`) | Throughput (`exec/s`) | Edge Cov (`cov`) | Features (`ft`) | Grown Corpus (gitignored) | Peak RSS (ASan) | Crashes |
|---|---:|---:|---:|---:|---:|---|---:|---:|
| `frame` | `301 s` | `1,649,418` | `5,479` | `2,059` | `8,020` | `1,137 / 152 KB` | `395 MB` | `0` |
| `shard` | `301 s` | `483,869` | `1,607` | `2,040` | `7,603` | `695 / 439 KB` | `103 MB` | `0` |
| `statepage` | `301 s` | `1,106,153` | `3,674` | `690` | `1,208` | `132 / 1,354 KB` | `79 MB` | `0` |
| `ivf` | `301 s` | `2,293,487` | `7,619` | `773` | `1,401` | `124 / 860 KB` | `111 MB` | `0` |
| **Total** | **1,204 CPU-s** | **5,532,927** | — | — | — | — | — | **0** |

*Operational note:* During initial smoke tuning with `-rss_limit_mb=256`, `statepage` tripped ASan's default 256 MB quarantine (`225 MB` quarantined vs `26 MB` live heap) and `frame` crossed `257 MB` RSS at run `#586,235` due to libFuzzer's entropic feature tables (`31 MB` live heap; artifact replayed in `2 ms`). Setting `ASAN_OPTIONS="detect_odr_violation=0:quarantine_size_mb=16"` and `FUZZ_RSS_MB ?= 512` in `Makefile`'s `fuzz-smoke` resolved ASan RSS overhead while still enforcing hard OOM detection; all four targets then completed the full 300-second run with zero crashes.

*(Additionally, an end-to-end sequential `FUZZ_TIME=20 make fuzz-smoke` run completed `440,197` runs across all four targets with exit code `0`.)*

---

## 5. Summary of Findings (`harness/FINDINGS.md`)

Phase 1 findings `FINDING-01` (`65a481b`) and `FINDING-02` (`75c3c94`) remain resolved and pinned. Phase 2 surfaced **three new open findings** (all left unfixed in codec code per Phase 2 rules):

1. **FINDING-04 (OPEN — `cwiv_index_poisoning`):** `ColocatedIvfReader::open` + `search_trusted` (`crates/cowrie-core/src/ivf.rs:529-617`) do not verify zero-padding in any of the 5 alignment slack regions (`hdr_pad`, `cent_pad`, `toc_pad`, `cluster0_pad`, `cluster1_pad`), silently accepting non-zero bytes in ~65 KB of unvalidated slack per 5-page index (unlike `CWRF`/`CWSP`/`CWZM`, which enforce `ERR_NON_ZERO_PAD` / `ERR_NON_CANONICAL_FLAGS` / `ERR_ROOT_MISMATCH`).
2. **FINDING-05 (OPEN — v1.3 spec, `wal_replay_corruption` / `statepage_replay_rollback`):** Clean prefix truncation of a 4-record `CWAL` log at the record-2 boundary (`S5_cwal_trailing_rollback_boundary`) drops a tombstone and silently resurrects the deleted frame under strict `WalStore::open(..., false)`. Demonstrates Open Decision #2: rollback detection requires an external/superblock monotonic generation or `head_seq` counter in wire-format v1.3.
3. **FINDING-06 (OPEN — `wal_replay_corruption`):** Corrupting the 24-byte `genesis_v1` digest prefix inside a valid v1 `CWAL` header (`S5_cwal_bad_genesis_prefix`, `wal.rs:291-293`) returns `ERR_UNSUPPORTED_VER (3)` instead of a header-integrity error (`ERR_CORRUPT_TRAILER` / `ERR_ROOT_MISMATCH`).

---

## 6. What Is Still Missing Before the Release Tier

Per `COWRIE-ADVERSARIAL-HARNESS.md` Parts C–E, three phases remain before release-tier sign-off:

1. **Step 7 — Stateful `proptest` models & Part E Deterministic Simulation Testing (DST):**
   - Refactor `WalStore` and `ColocatedIvfReader` behind a storage IO trait so power loss, torn writes, reordered flushes, lost fsyncs, and `ENOSPC`/`EIO` can be injected deterministically.
   - Add stateful `proptest` models for `CWAL` (`{append, tombstone, truncate, flip}`) and `CWIV` (`{insert, compact, recover}`) cross-checked against in-memory reference models across 20k+ seeded histories.
   - Add a contextual API harness covering the 8 non-byte `CowrieError` codes (`23, 25, 26, 28, 29, 30, 31, 33`) plus `CWZM` fuzz target coverage.
2. **Step 8 — Crash minimiser, dedup, & corpus budget gate:**
   - Implement disposition-preserving delta debugging (`(code, cid)`-preserving byte minimisation) and 4-gram Jaccard (>0.9) near-duplicate filtering on promoted crashes.
   - Wire automated corpus budget enforcement (`≤ 600` files / `≤ 2 MB` in `harness/cases/`, listing the top 10 largest contributors on violation).
3. **Step 9 — Self-test mutants (`--cfg planted_bug`), mutation score, & CI tiering:**
   - Implement the 12 planted bugs behind `--cfg planted_bug` and gate T0 on killing `12/12` (plus second-order permissive-oracle and mutated-kernel checks).
   - Wire diff-scoped mutation testing (`cargo mutants --in-diff`), nightly T1 CI workflows (`make fuzz-smoke` with persisted corpus + ASan/Miri + stateful models), and release T2 24-hour soak + cross-arch (`x86_64`, `aarch64`, `wasm32`) checks.
   - Land fix lanes for `FINDING-04` (`CWIV` zero-pad enforcement) and `FINDING-06` (`CWAL` genesis error code), and spec `FINDING-05` monotonic generation counters for v1.3.

---

## 7. Exact Reproduction Commands & Quoted Outputs (2026-11-30)

```bash
make abi-check
make test
make conformance
make adversarial-legacy
make kernel-verify
make adversarial
CARGO_TARGET_DIR=harness/cowrie-harness/target cargo test --manifest-path harness/cowrie-harness/Cargo.toml
cargo test --manifest-path fuzz/Cargo.toml --lib
python3 fuzz/seed_corpus.py
FUZZ_TIME=300 make fuzz-smoke   # manual / nightly (not in PR gate)
```

### Actual Quoted Outputs

`make abi-check`:
```text
ERR_CODES ABI CHECK PASS: 33/33 CowrieError variants (codes 1..=33) match lib.rs, ffi.rs, and harness/err_codes.json
```

`make adversarial` (summary tail, `real 0.69s`):
```text
[oracles] rust=available (cowrie-core FFI) | py=available (python-oracle) | wasm=available (wasm32-node) | bend=available (bend-2.0.35 + Lean 4.34 lockstep)
=== PER-CLASS SUMMARY ===
CLASS                               CASES     PASS
--------------------------------------------------
cid_hmac_tamper_precedence             11       11
cwiv_index_poisoning                   17       17
depth_boundary                         16       16
dict_and_map_ordering                   8        8
float_canonicality                     16       16
header_meta_padding_reserved          318      318
length_field_lies                      24       24
merkle_proof_forgery                    7        7
prefix_truncation_sweep               202      202
statepage_replay_rollback               5        5
structural_bitflip                     85       85
time_and_dos_bounds                     6        6
varint_and_integer_aliasing            22       22
wal_replay_corruption                  16       16

=== PER-ORACLE AGREEMENT TABLE ===
ORACLE      REQUESTED  EVALUATED     AGREED  DISAGREED  UNAVAILABLE
--------------------------------------------------------------------
bend               47         47         47          0            0
py                603        603        603          0            0
rust              753        753        753          0            0
wasm              706        706        706          0            0

TOTAL: 753 cases | PASS: 753 | DISAGREE: 0 | EXPECT_FAIL: 0 | ALLOC_FAIL: 0 | UNAVAILABLE: 0
```

`CARGO_TARGET_DIR=harness/cowrie-harness/target cargo test --manifest-path harness/cowrie-harness/Cargo.toml`:
```text
running 8 tests
test tests::step1_all_eight_ops_derive_expected_bytes ... ok
test tests::step0_err_codes_json_covers_every_lib_rs_variant ... ok
test tests::step1_runner_detects_disagreement_and_unavailable_is_never_pass ... ok
test tests::step9_failure_semantics_disagree_unavailable_and_every_failure_names_case ... ok
test tests::step4_generators_and_key_count_escape_allocation_boundary ... ok
test tests::step5_container_builders_are_deterministic_and_cover_all_five_formats ... ok
test tests::step2_four_real_adapters_agree_and_missing_toolchain_is_unavailable ... ok
test tests::step3_manifest_has_at_least_60_cases_preserves_ported_ids_and_passes_all_oracles ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.05s
```

`cargo test --manifest-path fuzz/Cargo.toml --lib`:
```text
running 2 tests
test tests::every_single_rule_post_processor_breaks_exactly_its_own_rule ... ok
test tests::in_memory_statepage_matches_disk_writer_byte_for_byte ... ok

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
```

`python3 fuzz/seed_corpus.py`:
```text
SEED CORPUS READY: text=531211B (763 inputs <= 1000, <= 10MB) | materialized: frame=489 shard=75 statepage=28 ivf=4 | skipped_gt_65536=19
```

`FUZZ_TIME=300` per-target smoke outputs (`DONE` lines):
```text
=== frame ===
#1649418	DONE   cov: 2059 ft: 8020 corp: 1137/152Kb lim: 10589 exec/s: 5479 rss: 395Mb
Done 1649418 runs in 301 second(s)
=== shard ===
#483869	DONE   cov: 2040 ft: 7603 corp: 695/439Kb lim: 49666 exec/s: 1607 rss: 103Mb
Done 483869 runs in 301 second(s)
=== statepage ===
#1106153	DONE   cov: 690 ft: 1208 corp: 132/1354Kb lim: 42507 exec/s: 3674 rss: 79Mb
Done 1106153 runs in 301 second(s)
=== ivf ===
#2293487	DONE   cov: 773 ft: 1401 corp: 124/860Kb lim: 65536 exec/s: 7619 rss: 111Mb
Done 2293487 runs in 301 second(s)
```

`make adversarial-legacy` (excerpt proving root `Cargo.lock == {cowrie-core, cowrie-cli}`):
```text
PASS test_zero_dependency_base_audit
PASS test_legacy_python_3_10_ast_compat
PASS test_legacy_c99_strict_abi_consumer
...
ADVERSARIAL & LEGACY SUITE: 6/6 PASSED
...
WASM & WORKERS ADVERSARIAL SUITE: 4/4 PASSED
```
