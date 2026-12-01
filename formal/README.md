# Cowrie Formal Verification (`Lean 4.34.0` Sole Formal Prover)

`formal/lean/` contains Cowrie's **sole formal verification suite** in **Lean 4.34.0** (zero external dependencies), cross-checked against the production Rust core (`libcowrie_core.so` & `cowrie_core.wasm`) via native differential lockstep.

> **Legacy tooling note:** The `formal/*.bend` files (`SPEC.bend`, `CowrieKernel.bend`, `LAWS.bend`, `PROOF.bend`) and `receipts/receipt_v1_2_formal_bend.json` are **legacy tooling** retained for archival reproducibility and historical lockstep reference only. As of `v1.3`, **Lean 4.34.0 is the sole formal prover** for Cowrie's public verification claims (`40` theorems, `26` Lean kernel mutants `LM01`–`LM26`, and `16` constructive refutations `R1`–`R16`).

1. **Lean 4.34.0 (`formal/lean/`) — Active Sole Formal Prover:**
   - Pure Lean 4 `Init` — **zero external Lake dependencies** (`external_dependencies: 0`), built cleanly with `lake clean && lake build --wfail` (`-DwarningAsError=true -DautoImplicit=false`).
   - Proves **`40/40` laws** (`L01`–`L39`, incl. `L06a`/`L06b`, covering all `37` core invariants plus `3` machine-word/universal/declarative-infix laws `L37`–`L39`) bundled into `Cowrie.Proofs.all_laws_proved : Cowrie.Laws.CowrieSpec`, explicitly type-bound and audited in [`Cowrie/AxiomAudit.lean`](lean/Cowrie/AxiomAudit.lean).
   - **100% pure constructive axioms:** `AXIOM_AUDIT_PASS laws=40 refutations=16 axioms=[propext, Quot.sound]` — **not even `Classical.choice`**, zero `sorry`, `admit`, `axiom`, `native_decide`, `bv_decide`, `unsafe`, `extern`, `implemented_by`, `set_option`, or `partial` in proof modules.
   - Independently re-checked from scratch by Lean's standalone kernel verifier **`leanchecker --fresh Cowrie`** (`PASS`).
   - Proves **`16/16` constructive semantic refutations (`R1`–`R16`)** in [`Cowrie/Refutations.lean`](lean/Cowrie/Refutations.lean), demonstrating inside Lean's logic that concrete broken kernels violate the frozen `Laws.lean` contract (plus proving precondition necessity for `L23`).
   - Mutation-tested against **`26/26` Lean kernel mutants (`LM01`–`LM26`)**, all rejected with genuine Lean proof typecheck failures.
   - **Native differential lockstep (`2,110` vectors):** compiles [`Main.lean`](lean/Main.lean) to a native Linux binary (`cowrie_lean_oracle`, `5.91 ms` runtime in `2026-12-01` receipt) and cross-checks **`1,544` 3-way vectors** (`Lean 4 native` × `Rust WASM` × legacy `.mjs` oracle, including all `16` unbiased `StatePage` HMAC/header states with real HMAC-SHA256) plus **`566` 2-way vectors** (`ZigZag64`, `CWZM`, `LiveIvfStore`, `MCP` classifier).
   - Receipt: [`receipts/receipt_v1_2_formal_lean.json`](../receipts/receipt_v1_2_formal_lean.json).

2. **Legacy Tooling — Bend 2.0.35 (`formal/{SPEC,CowrieKernel,LAWS,PROOF}.bend`, Archival Only):**
   - Historical pre-v1.3 companion suite (`37` laws, `34` legacy Bend mutants `M01`–`M34`, `564.06 ms` median in `2026-12-01` receipt, `2,600` lockstep vectors + `100` C-ABI trials). Kept strictly as **legacy tooling** for archival reproducibility and NOT counted in Cowrie's v1.3+ formal theorem or mutant headlines.
   - Archival receipt: [`receipts/receipt_v1_2_formal_bend.json`](../receipts/receipt_v1_2_formal_bend.json).

For the full multi-agent adversarial critique record, real Rust/oracle bug ledger (`F1`–`F18`), all `26` Lean kernel mutants (`LM01`–`LM26`), `16` Lean constructive refutations (`R1`–`R16`), and the archival `34` legacy Bend mutants (`M01`–`M34`), see [`formal/AUDIT.md`](AUDIT.md).

## Verified Subsystems (`40` Lean 4 Laws)

| Subsystem | Laws | Prover | Properties Proved |
|---|---|---|---|
| **Plane D Causal Taint, Sticky Ledger, Header Meta, `Ed25519` Gate & MCP Classifier** | `L01`–`L06b`, `L15`–`L19`, `L25`–`L27` (`15` laws) | Lean 4 | Non-circular bit-7 `tainted` + origin-bit preservation, irrevocable multi-hop propagation, multi-step stateful sticky ledger (`ledgerInsert`), unknown-parent & empty-args fail-closed, exact 5-arg `checkGateSigned` / 6-arg `checkGateSignedPk` biconditional, expiry/forged-sig/missing-pubkey rejection, $n$-th arg fail-closed, `is_valid_header_meta` boundaries, `Ed25519` action-code `0..=4` bijection, and full 6-arg MCP tool classification biconditional (override precedence + untrusted hint invariance). |
| **Plane B 6-Symbol Mealy Sanitizer, Multi-Cell `R2`, `R2-Compact`, Cell Markers & `extract_field`** | `L07`–`L08`, `L20`–`L21`, `L28`–`L30` (`7` laws) | Lean 4 | Universal elimination of `<<<`, `>>>`, `<\|`, `\|>`, and `Hidden` spoof chars across scalars, multi-cell `R2Table` (`F4`+`F9`), and `R2TensorRef` (`F8`); identity on safe inputs; `strip_esc` + order-preserving `Sublist`/`subseq` + `≤ 2×` expansion bound; `R2-Compact` / Virtual Atlas fail-closed to `FullMealyFence` on untrusted/tainted/synth/mixed authorities + truncation safety; universal `TableCell` marker injectivity & `Hidden` spoof invariance; strict lens tier `0..=3` bounds & universal `extract_field` composition/lookup/OOB/type-mismatch rules. |
| **Plane A Canonical Wire, `Float64`, Map/Dict, JSON Sentinels & `resolved_frame_cid`** | `L09`–`L11`, `L22`, `L31`–`L33` (`7` laws) | Lean 4 | Canonical int round-trip, `verify_zero_alloc == decode_strict` equivalence, canonical uniqueness, exact strictly-ascending map keys + universal `UnusedDictKey` rejection, de-circularized canonical `Float64` (`-0.0 → +0.0`, single quiet NaN), lossless `$map`/`$float`/`$bytes`/`$tensor` sentinel round-trip + malformed fail-closed (`F6`), universal `resolved_frame_cid` repack invariance across arbitrary `refs`/`ts ++ extra`, universal OOB rejection, and arbitrary-index tensor binding. |
| **Plane C–D `CWZM` Binary-Skip, Universal Merkle, `.cwwal`, `LiveIvfStore` & `CWSP`** | `L12`–`L14`, `L23`–`L24`, `L34`–`L36` (`8` laws) | Lean 4 | Single-page zero false-negative overlap, exact `CWZM` `partition_point`-skip + early-break equivalence with linear scan for disjoint zones (plus `hi < lo → []`), universal RFC 6962 `flatten_leaves` injectivity across all lengths `0..∞` + `0x02`/`0x04` count/tree binding + leaf/frame/tensor sensitivity, complete `.cwwal` recovery incl. rollback `bad_seq < exp_seq` and forward gap `bad_seq > exp_seq`, sequential tombstone/re-insert replay, `StatePage` `runtime_id` & all 9 HMAC-first precedence outcomes (`F13`), and `LiveIvfStore` `.cwgen` crash-safe compaction watermark (`F10`). |
| **Machine-Word, Universal Merkle & Declarative Infix Laws** | `L37`–`L39` (`3` laws) | Lean 4 | Exact `UInt8` authority/header-meta bitmasking + arithmetic `Int64` ZigZag `(i <<< 1) ^^^ (i >>> 63)` bijection + IEEE-754 `UInt64` float bit canonicalization (`L37`); universal structural RFC 6962 `flattenLeaves` injectivity & `odd-leaf ≠ duplicated-last` (`L38`); declarative `List.Infix` forbidden-pattern absence (zero shared FSM with sanitizer), prefix-closed truncation safety (`F17`), idempotence, and `≤ 2×` expansion bound (`L39`). |

## Running the Verification Suites

```bash
make formal-lean  # Active Lean 4.34.0 suite (~65 s incl. clean build + leanchecker --fresh + 26 mutants + 16 refutations + 2,110 lockstep)
make formal-bend  # Legacy Bend 2.0.35 tooling only (archival reproducibility)
make formal       # Runs both Lean 4 and legacy Bend tooling
```

## Honest Trust Boundary (What Is NOT Formally Proved)

The formal models in `formal/lean/` prove algebraic, state-machine, and machine-word invariants over clean functional reference models and bind them empirically to the production Rust binaries via `2,110` Lean differential lockstep vectors + `100` C-ABI trials (plus `753` differential wire harness cases). The following layers sit **outside** the mechanized proof boundary and rely instead on conformance vectors, fuzz/negative suites, and code review:

- **Hand-rolled cryptography & hardware SIMD:** `SHA-256` (`SHA-NI`, `ARMv8 SHA2`), `HMAC-SHA256`, `Ed25519` (`GF(2^255 - 19)` limb arithmetic), and `AVX2`/`NEON` dot-product kernels are verified by RFC 8032 / RFC 4231 test vectors and scalar-vs-SIMD parity tests, not formalized in Lean 4.
- **Rust `unsafe`, C-ABI pointer safety & OS durability:** Raw pointer dereferences in `ffi.rs`, `mmap` lifetime safety, `flock(2)` / `rename(2)` / `fsync(2)` crash semantics on real filesystems, and panic-unwinding boundaries are tested by Rust unit/negative suites (`F12`, `F15`, `F16`, `F17`) rather than a Rust-level verifier (e.g., Kani/Verus).
- **External runtime connectors:** Out-of-core adapters (`wasm/mcp-mediator.mjs`, `adapters/cloudflare-workers/`, `python/cowrie/integrations/`) consume the Rust/WASM core over FFI/WASM and are tested via integration suites rather than mechanized proofs.
