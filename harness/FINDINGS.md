# Cowrie Adversarial Harness — Phase 1 Findings

Recorded during Phase 1 (steps 0–3) on branch `feat/adversarial-harness` (base `cfdfd71`).
Per Phase 1 constraints, **no production code, wire format, or error numbering was modified**.

---

## FINDING-01 — Container-count prefix truncations return `ERR_ALLOC_LIMIT (18)` instead of `ERR_TRUNCATED (1)` — **RESOLVED (`65a481b`)**

- **Status:** **RESOLVED** in commit `65a481b` (`fix(find-01): distinguish truncation from allocation-limit`).
- **Class:** `7. prefix_truncation_sweep`
- **Inputs (Seed C: `{"k":[1,2]}`, full hex `434f57520102010001016b08010007024142`, 18 bytes):**
  - `P_map_cut_09`: `434f57520102010001` (9 bytes — cut right after `nkeys = 1`)
  - `P_map_cut_13`: `434f57520102010001016b0801` (13 bytes — cut right after `TAG_MAP cnt = 1`)
  - `P_map_cut_14`: `434f57520102010001016b080100` (14 bytes — cut after `TAG_MAP cnt = 1, ki = 0`)
  - `P_map_cut_16`: `434f57520102010001016b0801000702` (16 bytes — cut right after `TAG_ARRAY cnt = 2`)
  - `P_map_cut_17`: `434f57520102010001016b080100070241` (17 bytes — cut after `TAG_ARRAY cnt = 2, elem0 = 1`)
- **Expected disposition (per `COWRIE-ADVERSARIAL-HARNESS.md` Part B Class 7):**
  `ERR_TRUNCATED (1)` (or `ACCEPT`); design states *"outcome set must be ⊆ {TRUNCATED, ACCEPT}; panic/hang/third code = failure"*.
- **Original Phase 1 observation:**
  All 3 oracles (`rust`, `py`, `wasm`) agreed on `ERR_ALLOC_LIMIT (18)` for all 5 cuts above.
- **Root cause:**
  In `crates/cowrie-core/src/canonical.rs` lines 488, 604, 614 (and `decode_frame_strict` lines 704, 821, 833; mirrored in `tests/independent_cowr_oracle.py` lines 114, 212, 221), the OOM guard checked `nkeys > remaining`, `arr_cnt > remaining`, and `map_cnt * 2 > remaining` and immediately returned `ERR_ALLOC_LIMIT (18)` rather than `ERR_TRUNCATED (1)`.
- **Resolution (`65a481b`):**
  Replaced all 6 container-count guards in `crates/cowrie-core/src/canonical.rs` (`verify_frame_with_tensor_hook_zero_alloc` + `decode_frame_strict`) with an explicit two-step helper `check_container_count(count, remaining, decoded_bytes, min_decoded_per_item, min_wire_per_item)`:
  1. **Allocation / decoded-byte budget check:** if `decoded_bytes + count * min_decoded_per_item` overflows `u64` or exceeds `MAX_DECODED_BYTES` (64 MiB), return `ERR_ALLOC_LIMIT (18)` (`min_decoded_per_item`: `16` per dict key, `32` per array element, `64` per map entry — exact per-item minimums charged by the decoder).
  2. **Wire-truncation check:** if `count * min_wire_per_item` overflows `u64` or exceeds `remaining`, return `ERR_TRUNCATED (1)` (`min_wire_per_item`: `1` for dict key, `1` for array element, `2` for map entry).
  - **Precedence note (`remaining == 0` when both rules apply):** Step 1 runs before Step 2 so the frozen v1.2 DoS vectors `D03_arr_oom_1B`, `D04_map_oom_500M`, and `D05_dict_oom_1B` (all of which have `remaining == 0` immediately after their 1B/500M count varint in `tests/vectors.json`, `lib.rs:217-221`, `conformance.py`, `wasm/test_wasm.mjs`, and `00_ported_vectors.jsonl`) continue to report `ERR_ALLOC_LIMIT (18)`, while every prefix cut of any valid frame satisfies Step 1 and reports `ERR_TRUNCATED (1)`.
  - **Oracle change (`tests/independent_cowr_oracle.py`, commit `65a481b`):** Added `_check_container_count` encoding the identical two-step rule (`budget + count * min_decoded_per_item > MAX_DECODED_BYTES -> ERR_ALLOC_LIMIT`, else `count * min_wire_per_item > remaining -> ERR_TRUNCATED`) at the 3 container-count sites (`nkeys`: `(16, 1)`, `TAG_ARRAY`: `(32, 1)`, `TAG_MAP`: `(64, 2)`). No other oracle behaviour was modified.
  - **Regression coverage:** Updated `P_map_cut_09, 13, 14, 16, 17` in `harness/cases/03_prefix_truncation.jsonl` to `ERR_TRUNCATED`, added `R01_map_trunc_alloc_lie` (truncated map with 4 bytes remaining after a `500M` count lie → `ERR_ALLOC_LIMIT`), and added Rust unit test `finding_01_distinguishes_truncation_from_alloc_limit`. Wire bytes and CIDs for all valid frames are unchanged.

---

## FINDING-02 — Corrupted `CWRF` EOF magic returns `ERR_BAD_MAGIC (2)` (and shadows `shard.rs:913` `ERR_CORRUPT_TRAILER`) — **RESOLVED (`75c3c94`)**

- **Status:** **RESOLVED** in commit `75c3c94` (`fix(find-02): CWRF EOF magic reports corrupt trailer`).
- **Class:** `4. header_meta_padding_reserved`
- **Input (`H16_cwrf_wrong_eof_magic`):**
  `clean_shard` (33,742 bytes) with final byte at offset `33741` changed from `0x46` (`'F'`) to `0x58` (`'X'`), producing EOF magic `"CWRX"`.
- **Expected disposition (per `COWRIE-ADVERSARIAL-HARNESS.md` Part B Class 4):**
  Part B Class 4 lists `wrong EOF magic` alongside `ERR_CORRUPT_TRAILER (21)`.
- **Original Phase 1 observation:**
  Both `rust` and `wasm` returned `ERR_BAD_MAGIC (2)`.
- **Root cause:**
  `crates/cowrie-core/src/shard.rs:220-222` (`parse_shard_header`) checked `&shard[shard.len() - 4..] != MAGIC_SHARD` and returned `CowrieError::BadMagic` (2), whereas `shard.rs:245-247` returned `CowrieError::CorruptTrailer` (21) only when `trailer_foff` disagreed with `header.footer_off`.
  Additionally, in `parse_statepage_meta_with_hmac` (`shard.rs:844-845`), `parse_shard_header` was invoked on `hdr_snap[0..64] || buf[len-12..len]` *before* `shard.rs:913` checked `&footer[90..94] != MAGIC_SHARD => Err(CowrieError::CorruptTrailer)`. Since `pad_end + 94 == buf.len()` is asserted at line 884, `&footer[90..94]` was always `&buf[len-4..]`, making the branch at `shard.rs:913` unreachable.
- **Resolution (`75c3c94`):**
  - Updated `crates/cowrie-core/src/shard.rs::parse_shard_header`: `&shard[0..4] != MAGIC_SHARD` remains `ERR_BAD_MAGIC (2)`, while `&shard[shard.len() - 4..] != MAGIC_SHARD` is now validated alongside `trailer_foff != footer_off` as part of the 12-byte EOF trailer, returning `ERR_CORRUPT_TRAILER (21)`.
  - Deleted the dead `f_foff != hdr.footer_off || &footer[90..94] != MAGIC_SHARD` check in `parse_statepage_meta_with_hmac` (`shard.rs:913`), leaving an explicit comment that `parse_shard_header` already validates the 12-byte EOF trailer.
  - **Regression coverage:** Updated `H16_cwrf_wrong_eof_magic` in `harness/cases/04_header_meta_and_abi.jsonl` to `ERR_CORRUPT_TRAILER`, added `H16b_cwrf_wrong_start_magic` (`"CWRX"..."CWRF"` → `ERR_BAD_MAGIC`, routed through `cowrie_shard_verify`/`W.verifyShard` in `rust.rs` and `wasm_oracle.mjs`), and added Rust unit test `finding_02_cwrf_eof_magic_corrupt_trailer_vs_start_bad_magic` covering both `CWRF` shards and `CWSP` StatePages. Wire bytes and Merkle roots for all valid shards are unchanged.

---

## FINDING-03 — Coverage boundaries of raw-byte wire fixtures and secondary oracles (inventory note)

- **Class:** `16. error_abi_completeness` & `14. cross_runtime_divergence`
- **Observed ABI coverage in Phase 1 (raw-byte `Oracle::eval(&[u8])`):**
  - **25 / 33** `CowrieError` variants (`1..=22`, `24`, `27`, `32`) are directly triggered by Phase 1 byte-level fixtures.
  - **8 / 33** variants cannot be triggered by a pure raw-byte `eval(&[u8])` wire verifier and require stateful/contextual API harnesses (Phase 2 / Steps 5+):
    - `23` (`ERR_MODEL_MISMATCH`), `29` (`ERR_KV_QUANT_MISMATCH`), `30` (`ERR_SSM_DTYPE_MISMATCH`), `31` (`ERR_RUNTIME_MISMATCH`) — require caller-pinned expectations on `MappedStatePage::open_verified_full`.
    - `25` (`ERR_TAINTED_EXECUTION_BLOCKED`) — requires `TrustLedger::check_tool_call`.
    - `26` (`ERR_INVALID_JSON`) — requires JSON input to `parse_json_to_value` / `cowrie_encode_json`.
    - `28` (`ERR_IO`) — requires OS filesystem / `mmap` error injection.
    - `33` (`ERR_INTERNAL`) — FFI `catch_unwind` panic-guard trap (unreachable on bug-free code).
- **Oracle domain boundaries observed:**
  - `rust` and `wasm`: evaluate **144 / 144** cases (Plane A `COWR`, Plane C/D `CWRF` shards, and `CWSP` StatePages) with **0** disagreements.
  - `py` (`tests/independent_cowr_oracle.py`, untouched): evaluates **122 / 144** cases (all Plane A `COWR` frames) with **0** disagreements; does not implement `CWRF`/`CWSP` shard verification (22 cases).
  - `bend` (legacy Bend 2.0.35 `cowrie_kernel_verified.mjs` tooling + Lean 4.34 `cowrie-lean-oracle` lockstep): evaluates **41 / 144** cases (every case inside the formally verified AST domain: header metadata `L26`, canonical int/uint `L10/L11`, IEEE-754 float64 `L31`, map key sorting/unused-dict-key `L22`, and StatePage HMAC-first precedence `L36/F13`) with **0** disagreements; returns `UNAVAILABLE` (never `PASS`) on the 103 cases outside its formal AST model (raw LEB128 wire bytes, UTF-8 byte validation, depth/alloc limits, truncations, CWRF SHA-256 Merkle proofs) or whenever the legacy Bend toolchain/module is absent.

---

# Phase 2 Findings (Steps 4–6)

Recorded during Phase 2 (steps 4–6) on branch `feat/adversarial-harness`.
Per Phase 2 constraints, **no production code under `crates/`, `python/`, `wasm/`, or `tests/` was modified**; all findings below are left for dedicated fix / v1.3 spec lanes.

---

## FINDING-04 — `CWIV` (`ColocatedIvfReader::open` / `search_trusted`) did not validate zero-padding in alignment slack regions — **RESOLVED**

- **Status:** **RESOLVED** in v1.3.0 release-prep lane (`crates/cowrie-core/src/ivf.rs`).
- **Class:** `13. cwiv_index_poisoning` & `4. header_meta_padding_reserved`
- **Container seed:** `cwiv_2cluster` (`cowrie_core::ivf::write_colocated_ivf_shard`, `seed=3227385861`, `bytes=81920`, `sha256=8674971a8161854234990c9b50c9bafe74fb335c219a79b2b561356b2d14eb0e`).
- **Affected cases (`harness/cases/09_step5_containers.jsonl`):**
  - `S5_cwiv_hdr_pad_slack_flip` — flip byte at `off=32` inside header slack `[32..16384)` → now `ERR_NON_ZERO_PAD (20)`
  - `S5_cwiv_cent_pad_slack_flip` — flip byte at `off=16400` inside centroid slack `[16400..32768)` → now `ERR_NON_ZERO_PAD (20)`
  - `S5_cwiv_toc_pad_slack_flip` — flip byte at `off=32816` inside TOC slack `[32816..49152)` → now `ERR_NON_ZERO_PAD (20)`
  - `S5_cwiv_cluster0_pad_slack_flip` — flip byte at `off=49200` inside cluster 0 tail slack `[49200..65536)` → now `ERR_NON_ZERO_PAD (20)`
  - `S5_cwiv_cluster1_pad_slack_flip` — flip byte at `off=65608` inside cluster 1 tail slack `[65608..81920)` → now `ERR_NON_ZERO_PAD (20)`
- **Resolution:**
  - `ColocatedIvfReader::open` now reads the full 16 KB header page and rejects any non-zero byte in `[32..PAGE_ALIGN)`, `[PAGE_ALIGN..off_cent)`, `[cent_end..off_toc)`, and `[toc_end..first_cluster_off)` via bounded 16 KB stack-chunked `verify_zero_range`, returning `ERR_NON_ZERO_PAD (20)`.
  - `ColocatedIvfReader::search_trusted` validates zero-padding on `[vec_count * (dim + 16) .. disk_len)` of every probed cluster block without additional disk I/O, returning `ERR_NON_ZERO_PAD (20)`.
  - All 5 `S5_cwiv_*_slack_flip` manifest cases updated to expect `ERR_NON_ZERO_PAD` + Rust regression test `finding_04_cwiv_rejects_non_zero_alignment_slack`. Wire bytes for valid `CWIV` shards are unchanged.

---

## FINDING-05 — Silent trailing rollback on `CWAL` (and stale replay on `CWSP`) without monotonic generation / `head_seq` anchor — **MITIGATED (Anchored API) / OPEN (Unanchored Wire v3)**

- **Status:** **MITIGATED** for anchored callers via `WalStore::open_anchored(path, recover_torn_tail, min_next_seq, expected_head_hash_if_exact)` + Control Plane WORM / `cowrie verify-bundle` external anchor; **OPEN** for unanchored standalone `WalStore::open` pending wire-format v3 monotonic superblock (`COWRIE-ADVERSARIAL-HARNESS.md` Open Decision #2).
- **Class:** `12. wal_replay_corruption` & `10. statepage_replay_rollback`
- **Container seed:** `cwal_4rec_tombstone` (`cowrie_core::wal::WalStore::{open,append_frame,append_tombstone}`, `seed=3227385863`, `bytes=462`, `sha256=8132d97ae9689c7c555970bb857ff8e638250d7a95e3074820943e15f3b9f710`).
- **Affected case (`harness/cases/09_step5_containers.jsonl`):**
  - `S5_cwal_trailing_rollback_boundary` — truncates the 4-record log (`frame0`, `frame1`, `tombstone(frame0)`, `frame2`) cleanly at byte offset `240` (exact start of record 2), dropping the tombstone and record 3.
- **Observed disposition:** Unanchored `WalStore::open(path, false)` still accepts a clean prefix (fundamental property of hash chains without external state). Anchored `WalStore::open_anchored(path, false, 4, Some(head_hash))` rejects the truncated prefix with `ERR_ROOT_MISMATCH (22)`.

---

## FINDING-06 — Corrupted `CWAL` v1/v2 header genesis prefix reported `ERR_UNSUPPORTED_VER (3)` — **RESOLVED**

- **Status:** **RESOLVED** in v1.3.0 release-prep lane (`crates/cowrie-core/src/wal.rs`).
- **Class:** `12. wal_replay_corruption`
- **Affected case (`harness/cases/09_step5_containers.jsonl`):**
  - `S5_cwal_bad_genesis_prefix` — 1-bit flip at offset `8` (first byte of the 24-byte `genesis_v1` digest prefix) in a valid v1 `CWAL` header (`version = 1` intact at `[4..8)`).
- **Resolution:**
  - Updated `crates/cowrie-core/src/wal.rs` (`ver = 1` and `ver = 2` genesis digest prefix checks) to return `CowrieError::RootMismatch (22)` instead of `CowrieError::UnsupportedVer (3)`, preserving `ERR_UNSUPPORTED_VER (3)` strictly for unknown version integers.
  - Updated `S5_cwal_bad_genesis_prefix` in `harness/cases/09_step5_containers.jsonl` to `ERR_ROOT_MISMATCH` + Rust regression test `finding_06_cwal_bad_genesis_prefix_reports_root_mismatch`.
