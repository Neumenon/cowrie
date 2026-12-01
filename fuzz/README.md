# Cowrie Structure-Aware Fuzzer (`fuzz/`)

`fuzz/` is a **standalone Cargo workspace** (`[workspace] members = ["."]`, excluded by the root workspace `Cargo.toml`) with its own gitignored `Cargo.lock`, `/corpus/`, `/artifacts/`, and `/coverage/` so the shipped root `Cargo.lock` stays strictly `{cowrie-core, cowrie-cli}`.

## Architecture

- **`fuzz/src/wire_model.rs`** — `WireModel` (`arbitrary::Arbitrary`) with `CanonicalityKnobs` (`minimal_varint`, `sorted_dict`, `canonical_float`, `depth_limit`, `count_range`) and 16 dedicated single-rule post-processors (`RuleViolation`), each breaking **exactly one** canonical wire rule.
- **`fuzz/src/container_models.rs`** — Structure-aware `ShardModel`, `StatePageModel`, and `IvfModel` generating valid containers via `cowrie-core`'s writers plus targeted structural mutations.
- **Four `cargo-fuzz` targets** (`fuzz/fuzz_targets/`):
  - `frame` — Plane A `COWR` lockstep (`verify_frame_zero_alloc` == `decode_frame_strict` == `cowrie_frame_verify` + bijective re-encode + `value_to_json` no-panic).
  - `shard` — `CWRF` 16 KB Merkle shard (`verify_shard_and_localize` == `cowrie_shard_verify` + `resolved_frame_cid`).
  - `statepage` — `CWSP` StatePage (`verify_statepage_bytes` == `cowrie_statepage_verify_bytes` + fail-closed `verify_hash=false` + L36/F13 HMAC-first precedence).
  - `ivf` — `CWIV` co-located IVF-INT8 index (`ColocatedIvfReader::open` TOC alignment/non-overlap invariants + `search_trusted` trust & finiteness invariants).

## Corpus Discipline

- **Committed seeds (text only):** `harness/cases/*.jsonl` + `fuzz/seeds/structured_seeds.jsonl` (≤10 MB total, ≤1,000 inputs).
- **Materialization:** `python3 fuzz/seed_corpus.py` derives binary seeds (`<= 65536` B) into gitignored `fuzz/corpus/<target>/`.
- **Grown corpus & crash artifacts:** gitignored (`fuzz/.gitignore`).

## Running

```bash
# Unit-test every single-rule post-processor and StatePage parity (stable Rust, no nightly needed)
cargo test --manifest-path fuzz/Cargo.toml

# Run smoke fuzzing across all 4 targets (default FUZZ_TIME=300s per target; manual/nightly, NOT in PR gate)
make fuzz-smoke

# Shorter local smoke run (e.g., 15s per target)
FUZZ_TIME=15 make fuzz-smoke

# Promote any crash artifact to a permanent regression case (`provenance: "fuzz-crash"`)
python3 fuzz/promote_crash.py <target> fuzz/artifacts/<target>/crash-<hash> <ERR_CODE> "<summary>"
```
