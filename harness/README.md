# Cowrie Adversarial Differential Harness

`harness/` is a standalone, zero-external-crate differential test runner and disposition ABI gate for Cowrie. It evaluates text-only JSONL wire-mutation manifests (`harness/cases/*.jsonl`, 146 cases) across up to four independent oracles behind a uniform `Oracle` trait:

- **`rust`** — native `cowrie-core` FFI (`cowrie_frame_verify`, `cowrie_shard_verify`, `cowrie_statepage_verify_bytes`) + strict decode/re-encode lockstep and `max_allocs` tracking.
- **`py`** — pure-Python reference oracle (`tests/independent_cowr_oracle.py`, Plane A `COWR` frames).
- **`wasm`** — `wasm32-unknown-unknown` build (`cowrie_core.wasm`) executed under Node.js via `wasm/cowrie.mjs`.
- **`bend`** — formally verified Bend 2.0.35 kernel (`cowrie_kernel_verified.mjs`) with optional Lean 4.34 lockstep.

`harness/cowrie-harness` has its own `[workspace]` and `Cargo.lock` so the shipped root `Cargo.lock` remains strictly `{cowrie-core, cowrie-cli}`.

## Running Locally

```bash
# 1. Verify frozen CowrieError disposition ABI (lib.rs <-> ffi.rs <-> harness/err_codes.json)
make abi-check

# 2. Build cowrie-harness (release) and run all 146 cases against all required oracles
make adversarial

# 3. CI-equivalent 3-oracle run (Rust + Python + WASM; no Bend toolchain required)
make wasm && HARNESS_ORACLES=rust,py,wasm make adversarial

# 4. Minimal 2-oracle run (cargo + python3 only)
HARNESS_ORACLES=rust,py make adversarial

# 5. Harness crate unit & integration tests
CARGO_TARGET_DIR=harness/cowrie-harness/target cargo test --manifest-path harness/cowrie-harness/Cargo.toml
```

CLI flags (invoked directly via `harness/cowrie-harness/target/release/cowrie-harness`):

```text
--manifest <path>       Manifest file or directory (default: harness/cases)
--err-codes <path>      Frozen ABI table (default: harness/err_codes.json)
--oracles <a,b,...>     Restrict active oracles (e.g. rust,py,wasm)
--witness-out <path>    JSONL witness output written on failure (default: harness/witnesses.jsonl)
--verbose               Print reasons even on passing cases
```

## Adding a Case

1. Pick the matching manifest file in [`harness/cases/`](cases/README.md) (or add a numbered `.jsonl` file).
2. Append one JSON object per line using a text `seed_hex` and deterministic `ops` (`flip`, `set`, `insert`, `delete`, `truncate`, `splice`, `repeat`, `permute`) — **never commit binary blobs**.
3. Set `expect` (`code`, `cid`, `accept`, or `any_of`) using error names from [`harness/err_codes.json`](err_codes.json), and list the applicable `oracles`.
4. Run `make abi-check && make adversarial` and confirm 0 disagreements and 0 unavailable oracles.

See [`harness/cases/README.md`](cases/README.md) for the frozen-ABI rule governing expectation edits.

## Exit Codes & Failure Semantics

| Exit Code | Meaning |
|---:|---|
| `0` | **PASS** — all cases passed every required oracle, agreed on `(code, cid, bytes)`, met expectations, and stayed within `max_allocs`. Any stale witness file is removed. |
| `1` | **DISAGREE / EXPECT_FAIL / ALLOC_FAIL** — oracle disagreement, disposition mismatch against frozen `expect`, canonical bijectivity failure, or heap allocation budget exceeded. |
| `2` | **UNAVAILABLE** (or CLI/manifest/ABI load error) — a required oracle was missing, crashed, or excluded from a case. **An unavailable required oracle is never a pass.** |

Every non-zero failure prints a `=== FAILURES ===` section (on both stdout and stderr) naming:
- the failing `case=<id>` (a non-zero exit with no case ID printed is treated as a harness bug),
- each oracle's full `(code, cid)` tuple,
- any unavailable required oracle name and diagnostic reason, and
- the written witness file path (`harness/witnesses.jsonl` by default).

## CI Merge Gate

The `adversarial` job in [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) runs `make abi-check` and `make adversarial` (with `HARNESS_ORACLES=rust,py,wasm`, timeout 10 minutes, no `paths:` filter) on every push to `main` and every pull request, uploading `harness/` triage artifacts (including `harness/witnesses.jsonl`) whenever the job fails. Mark `adversarial` alongside `verify` as a required status check in branch protection rules to enforce the merge gate.
