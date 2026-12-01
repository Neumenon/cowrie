# Cowrie Formal Laws in Plain English

A formal proof can be 100% mathematically true and still completely useless. A theorem that says "every output equals itself," or that checks a sanitizer using the same buggy state machine that wrote the sanitizer, or that allows a security gate to trivially reject every request, will pass a proof assistant while letting real production exploits slip through. Even worse, if the specification helpers live inside the same mutable file as the implementation, changing one helper can silently move the goalposts so a broken kernel still satisfies its own laws.

Cowrie's dual-prover suite (`Bend 2.0.35` with `37` laws and `Lean 4.34.0` with `40` laws, zero external dependencies, pure constructive `[propext, Quot.sound]` axioms, and standalone `leanchecker --fresh` replay) avoids those traps in four ways. First, every specification predicate lives in a frozen specification module (`formal/SPEC.bend` and `formal/lean/Cowrie/Laws.lean`) strictly separated from the executable kernels (`CowrieKernel.bend` and `Cowrie/{Trust,Fence,Canonical,Storage}.lean`). Second, core laws are written as exact biconditionals with liveness guarantees, so a degenerate "always deny" or "always wipe" implementation fails the proof. Third, `60` planted-false kernel mutations (`M01`–`M34` in Bend and `LM01`–`LM26` in Lean) and `16` internal constructive refutations (`R1`–`R16` in `Cowrie/Refutations.lean`) test that breaking the kernel genuinely breaks the proofs. Fourth, `4,710` differential lockstep vectors plus `100` native C-ABI trials execute the proven Bend `.mjs` and compiled Lean native binary against the production Rust/WASM binaries (`libcowrie_core.so` and `cowrie_core.wasm`).

This document translates all **40 machine-checked laws** (`L01`–`L36` including `L06a` and `L06b`, plus the three Lean-only laws `L37`–`L39`) into plain English, grouped by the five subsystems in [`formal/README.md`](../formal/README.md).

---

## 1. Plane D: Causal Taint, Sticky Ledger, Header Meta, `Ed25519` Gate & MCP Classifier (15 Laws)

### L01 — Exact Taint Classification & Propagation (`L01_propagate_iff`)
1. **Law:** A record is considered tainted if and only if either its external untrusted origin bit or its sticky taint bit is set, and propagating authority from a list of parent records sets the sticky taint bit if and only if the base record or at least one parent anywhere in the list is tainted.
2. **What it stops:** Ignoring untrusted external inputs when their sticky taint bit has not been explicitly raised yet, or scanning only the first parent while missing a tainted parent later in the list.
3. **Without it:** A web scrape or third-party tool output passed as the second or third parent of a derived record could quietly drop its taint in `taint.rs` (`propagate_authority`) and reach privileged tool execution unchecked.
4. **Evidence:** Bend mutants `M14` (`M14_smoking_gun_is_tainted_ignores_ext`) and `M15` (`M15_smoking_gun_head_only_any_tainted`), Lean mutants `LM06` and `LM07`, Lean refutations `R1` (`refute_M14_ignore_ext`) and `R2` (`refute_M15_head_only_anyTainted`), plus Rust catch `F12`.

### L02 — Irrevocable Multi-Hop Taint Propagation (`L02_taint_irrevocable_hops`)
1. **Law:** Across any chain of derivations of any length, the final authority is tainted if and only if the starting root record or at least one intermediate hop in the chain is tainted.
2. **What it stops:** Prompt-injection laundering where an attacker routes untrusted content through several benign summarization or formatting steps hoping the taint flag washes off.
3. **Without it:** Multi-step agent workflows in Rust/WASM could launder an untrusted document into a "clean" derived frame after two or three hops, bypassing the execution gate.
4. **Evidence:** Bend mutant `M16` (`M16_smoking_gun_noop_derive_chain`), Lean mutant `LM08`, and Lean refutation `R3` (`refute_M16_noop_deriveChain`).

### L03 — Sticky Taint Re-Registration (`L03_sticky_reregister`)
1. **Law:** Re-recording an existing content identifier in the ledger with a clean base authority and clean parents still yields a tainted authority whenever the previous ledger entry had either its external untrusted bit or its sticky taint bit set.
2. **What it stops:** Taint erasure by re-ingesting the same content hash under a trusted source label after it was first seen from an untrusted origin.
3. **Without it:** An attacker who causes the same payload CID to be re-registered through a verified pipeline could overwrite a tainted ledger record with a clean one in `TaintLedger::record`.
4. **Evidence:** Bend mutants `M07` (`M07_underspec_taint_all_ledger`) and `M14` (`M14_smoking_gun_is_tainted_ignores_ext`), Lean mutant `LM06`, and Lean refutation `R1` (`refute_M14_ignore_ext`).

### L04 — Unknown Parent Fails Closed (`L04_unknown_parent_fails_closed`)
1. **Law:** Whenever any parent content identifier at any position in the parent list is missing from an arbitrary ledger, recording the child frame fails closed by marking it tainted.
2. **What it stops:** Spoofing a fabricated or unregistered parent hash to sneak unverified lineage past the causal taint ledger.
3. **Without it:** A caller passing an unrecognized CID (or a corrupted parent slice in FFI) on a non-empty ledger would silently treat the missing ancestor as clean instead of tainted.
4. **Evidence:** Bend mutant `M17` (`M17_unknown_parent_fail_open_nonempty`), Lean mutant `LM09`, plus Rust C-ABI catch `F12` (null `parent_auths` with non-zero length).

### L05 — Privileged Actions & Empty-Args Fail-Closed (`L05_empty_args_fail_closed`)
1. **Law:** Only read-only actions are unprivileged while shell execution, credential reads, filesystem writes, and network exfiltration are all privileged, and calling any privileged action with an empty argument list is always denied.
2. **What it stops:** Accidentally downgrading a dangerous action like credential reads to unprivileged, or invoking a privileged tool with zero declared input CIDs so the taint loop vacuously passes.
3. **Without it:** An agent could call `shell_exec` or `cred_read` with an empty `arg_cids` slice in `check_gate_signed` and pass an `all()` check vacuously, or bypass gating on `CredRead` altogether.
4. **Evidence:** Bend mutants `M01` (`M01_empty_args_fail_open`) and `M18` (`M18_credread_unprivileged_bypass`), and Lean mutants `LM01` and `LM10`.

### L06a — Wrong-Action Declassification Token Rejected (`L06a_wrong_action_token_rejected`)
1. **Law:** A validly signed declassification token issued for one action never authorizes a different privileged action on a tainted argument.
2. **What it stops:** Cross-capability privilege escalation, such as reusing an owner's approval for a filesystem write to run a shell command or exfiltrate credentials.
3. **Without it:** Once an owner signed a narrow Ed25519 token for one benign write on a tainted document, a hijacked agent could replay that exact signature to authorize `ShellExec` or `NetExfil`.
4. **Evidence:** Bend mutant `M18` (`M18_credread_unprivileged_bypass`), Lean mutant `LM10`, plus exact frozen-spec `spec_tok_valid` / `specTokValid` action matching enforced in `L17` and verified by `cargo test` (`ed25519_rfc8032_vectors_and_scoped_declassification`).

### L06b — Partial & Cross-CID Declassification Rejected (`L06b_partial_declass_blocks`)
1. **Law:** A valid declassification token scoped to one tainted content identifier never authorizes a different tainted content identifier, whether that other identifier is passed alone or alongside the approved one.
2. **What it stops:** Piggybacking an unapproved tainted input next to an owner-approved argument in the same privileged call, or replaying a token onto a completely different payload CID.
3. **Without it:** A token matcher that ignored `target_cid` or accepted a call as soon as *any* argument had a valid token would let an attacker smuggle an unapproved prompt-injected string into `ShellExec`.
4. **Evidence:** Bend mutant `M19` (`M19_token_ignores_target_cid`), Lean mutant `LM11`, and Lean refutation `R4` (`refute_M19_token_ignores_cid`).

### L15 — Origin & External Bits Preserved (`L15_propagate_preserves_origin`)
1. **Law:** Both authority propagation and ledger recording preserve the base record's clean origin bits and external untrusted bit unchanged while touching only the sticky taint bit.
2. **What it stops:** Corrupting provenance metadata when taint spreads, which would erase whether a frame originally came from system policy, a verified tool, or an external source.
3. **Without it:** Setting taint in `propagate_authority` or `TaintLedger::record` could zero out origin flags, breaking downstream audit trails and trust-tiered rendering decisions like `R2-Compact`.
4. **Evidence:** Bend mutant `M34` (`M34_l15_tcb_clobber_origin_bits`), paired with Lean bit-level mutant `LM21` (`LM21_lean_uint8_propagate_clobbers_origin`) on `L37`.

### L16 — Deep Sticky Lookup, Clean Liveness & Stateful Ledger Monotonicity (`L16_sticky_deep_and_clean_liveness`)
1. **Law:** Sticky taint still triggers when the prior record sits behind an arbitrary prefix in the ledger, a clean record derived solely from clean parents stays untainted, and inserting new ledger records never clears taint from any existing identifier.
2. **What it stops:** Shallow head-only ledger scans that forget older tainted entries, over-aggressive "taint everything" bugs that break legitimate clean workflows, and stateful updates that un-taint prior records.
3. **Without it:** Either old tainted CIDs would be forgotten after new entries were appended, or clean system/tool frames would be falsely quarantined and unable to run privileged actions without manual override.
4. **Evidence:** Bend mutants `M07` (`M07_underspec_taint_all_ledger`), `M08` (`M08_underspec_head_only_ledger_lookup`), and `M14` (`M14_smoking_gun_is_tainted_ignores_ext`), plus Lean mutant `LM06`.

### L17 — Exact Gate Characterization & Deep-Token Liveness (`L17_gate_exact_iff_and_liveness`)
1. **Law:** Both the six-argument public-key gate and its five-argument convenience wrapper match the frozen gate specification identically, read-only actions are always permitted, and a valid unexpired owner token buried anywhere in the token list authorizes its tainted argument.
2. **What it stops:** A vacuous "deny all" gate that looks safe on paper while breaking production, wrapper drift between gate overloads, or token checks that only inspect the first token in the list.
3. **Without it:** Legitimate read-only calls or multi-token declassified calls could fail unexpectedly, or the 5-argument gate wrapper could silently diverge from the hardened 6-argument gate.
4. **Evidence:** Bend mutants `M06` (`M06_underspec_deny_all_gate`), `M08`, `M17`, `M18`, `M19`, and `M27` (`M27_missing_owner_pubkey_allows_declass`), Lean mutants `LM01`, `LM09`, `LM10`, `LM11`, and `LM12`, plus Lean refutations `R4` and `R13`.

### L18 — Expired, Forged & Unkeyed Tokens Rejected (`L18_expired_and_forged_sig_rejected`)
1. **Law:** On every privileged action against a tainted argument, an expired token, a token with an invalid signature, or any token presented when no owner public key is configured is unconditionally rejected.
2. **What it stops:** Replaying stale approvals after their expiry window, forging unsigned overrides, or bypassing Ed25519 verification on deployments where `owner_pubkey` was left unset.
3. **Without it:** A misconfigured runtime with `owner_pubkey = None` or an off-by-one timestamp check (`now > expiry`) would let tainted inputs execute shell or credential actions without valid cryptographic authorization.
4. **Evidence:** Bend mutant `M27` (`M27_missing_owner_pubkey_allows_declass`), Lean mutant `LM12`, and Lean refutation `R13` (`refute_M27_missing_owner_pubkey`).

### L19 — Any Unauthorized N-th Argument Blocks (`L19_nth_arg_taint_blocks`)
1. **Law:** For every privileged action, if any single argument at any position in the argument list is unknown or tainted without valid authorization, the entire tool call is blocked.
2. **What it stops:** Hiding a tainted or unregistered argument behind one or more clean leading arguments in a multi-argument tool call.
3. **Without it:** Passing `[clean_cid, tainted_cid]` to `check_gate_signed` could pass if the verifier short-circuited after the first clean argument or mishandled list iteration.
4. **Evidence:** Bend mutants `M17` (`M17_unknown_parent_fail_open_nonempty`), `M18`, `M19`, and `M27`, plus Lean mutants `LM09`, `LM10`, `LM11`, and `LM12`.

### L25 — Exact Ledger Record Biconditional & Deep Bad-Parent Fail-Closed (`L25_ledger_record_exact_iff`)
1. **Law:** Recording a frame produces both a tainted authority and a raised sticky taint bit if and only if the base record is tainted, the existing ledger entry is tainted, or at least one parent is tainted or unknown, and any tainted or unknown parent at any position forces taint.
2. **What it stops:** Partial taint rules that miss deep parent lists, forget to raise the physical sticky bit when `UNTRUSTED_EXT` is already set, or deviate from the exact three-way taint disjunction.
3. **Without it:** A derived frame could carry a subtle mismatch between its logical taint status and its wire sticky bit (`0x80`), or fail to inherit taint from a parent buried deep in `parent_cids`.
4. **Evidence:** Bend mutants `M07`, `M08`, `M14`, and `M17`, plus Lean mutants `LM06` and `LM09`.

### L26 — Header Metadata Validation Boundaries (`L26_header_meta_and_owner_pubkey`)
1. **Law:** Frame header metadata is accepted if and only if the low four authority bits lie between one and fifteen, the three reserved authority bits are zero, the epistemic class lies between one and three, and the header flags byte is zero.
2. **What it stops:** Smuggling covert channels in reserved header bits, fabricating authority-zero frames that evade origin classification, or feeding unknown epistemic/flag values into downstream parsers.
3. **Without it:** Non-canonical frames with garbage flags or reserved bits set in `canonical.rs` (`validate_header_meta`) would hash to distinct CIDs for the same logical payload or bypass authority checks.
4. **Evidence:** Frozen-spec biconditional against `spec_valid_header_meta` / `specValidHeaderMeta`, paired with `100` true 3-way `header_meta_byte` lockstep vectors (Lean × Bend × WASM) and bit-exact `UInt8` `isValidHeaderMetaByte` verification in `L37` (no standalone Bend/Lean kernel mutant).

### L27 — Ed25519 Action-Code Bijection & Default-Deny MCP Classifier (`L27_ed25519_action_code_and_mcp_classifier`)
1. **Law:** Action codes map bijectively between the five actions and zero through four with all codes from five upward rejected, and MCP tool classification obeys the exact precedence of policy override over privileged verb over allowlist, built-in read-only, or trusted server hint, defaulting to privileged shell execution while ignoring untrusted server hints.
2. **What it stops:** Two distinct privileged actions collapsing to the same signed byte in Ed25519 declassification messages, malicious MCP servers falsely self-declaring `readOnlyHint: true` to dodge gating, or allowlists overriding an explicit security policy lock.
3. **Without it:** An untrusted MCP server could mark a destructive tool as read-only and skip taint checks, or a policy override requiring `ShellExec` gating could fail open to `ReadOnly` when `allow_ro` is enabled.
4. **Evidence:** Bend mutant `M32` (`M32_mcp_policy_override_fail_open`), Lean mutant `LM23`, Lean refutation `R15` (`refute_M32_mcp_policy_override_bypass`), plus `96` Lean×Bend `mcp_classify` lockstep vectors.

---

## 2. Plane B: 6-Symbol Mealy Sanitizer, Multi-Cell `R2`, `R2-Compact`, Cell Markers & `extract_field` (7 Laws)

### L07 — Forbidden Fence, ChatML & Spoof Elimination (`L07_fence_no_triple`)
1. **Law:** For every possible input sequence over the six-symbol alphabet, the Mealy fence sanitizer never emits triple left angle brackets, triple right angle brackets, ChatML open or close digraphs, or any hidden spoofing character.
2. **What it stops:** Prompt-injection fence breakouts such as `<<<<END:COWRIE>>>>`, ChatML role-spoofing tokens (`<|im_start|>`, `<|im_end|>`), and invisible Unicode zero-width or bidirectional characters hiding split fence delimiters.
3. **Without it:** Single-pass string replacement (real bug `F1`) let four-bracket payloads reform `<<<` in `lens.rs`, allowing untrusted data to prematurely close a Cowrie fence and inject fake system instructions into an LLM prompt.
4. **Evidence:** Bend mutants `M02` (`M02_four_bracket_fence_bypass_F1`) and `M20` (`M20_r2_table_multicell_chatml_breakout_F9`), Lean mutants `LM02` and `LM13`, plus real Rust catches `F1` and `F9`.

### L08 — Identity on Already-Safe Inputs (`L08_fence_safe_identity`)
1. **Law:** Any input sequence that already contains no triple angle brackets, no ChatML digraphs, and no hidden spoofing characters is returned completely unchanged by the sanitizer.
2. **What it stops:** Over-eager escaping that mangles ordinary prose, code snippets, or double angle comparisons and inflates token counts unnecessarily.
3. **Without it:** Normal user payloads in `R2` projections would accumulate spurious backslashes, corrupting exact strings and breaking round-trip fidelity for clean text.
4. **Evidence:** Direct non-circular implication against frozen `has_forbidden` / `hasForbidden`, verified empirically across `300` true 3-way `sanitize_6sym` lockstep vectors and `540` Plane B Bend×WASM lockstep vectors (no standalone kernel mutant; paired with `M09` on `L20`).

### L20 — Content, Escape & Bounded-Expansion Preservation (`L20_fence_preserves_all_non_esc_symbols`)
1. **Law:** Stripping escape characters from the sanitized output recovers the exact escape-stripped visible input, every non-hidden input symbol including original escapes remains in order as a subsequence, and the Lean proof additionally bounds output length to at most twice the visible input length.
2. **What it stops:** A cheat sanitizer that achieves "safety" by deleting user data, dropping existing backslashes, or exploding a small payload into an unbounded memory-exhaustion bomb.
3. **Without it:** A regression in `sanitize_r2_fences` could silently truncate or wipe untrusted text containing brackets, or blow up prompt buffer allocations on adversarial bracket runs.
4. **Evidence:** Bend mutant `M09` (`M09_underspec_wipe_string_fence_sanitizer`), plus `300` true 3-way `sanitize_6sym` lockstep vectors.

### L21 — Structured `R2` Scalar, Multi-Cell Table & TensorRef Safety (`L21_r2_structured_table_header_safe`)
1. **Law:** Rendering structured scalar fields, multi-cell hoisted tables joined by pipe separators, and tensor reference tags never produces any forbidden fence, ChatML, or hidden symbol sequence and preserves all visible content across all three variants.
2. **What it stops:** Second-order fence injections through hoisted table column headers (`F4`), cross-cell ChatML synthesis where a cell ending in `<` meets the `|` column delimiter (`F9`), and tensor space names ending in `>>` fusing with the closing `>` (`F8`).
3. **Without it:** Individually sanitized fields in `lens.rs` (`render_r2`) still formed live `<<<`, `>>>`, or `<|` breakouts at structural boundaries between headers, table cells, and `<T:...@space>` wrappers.
4. **Evidence:** Bend mutants `M10` (`M10_wrongspec_unsanitized_table_col_header_F4`), `M11` (`M11_wrongspec_tensor_ref_boundary_breakout_F8`), and `M20` (`M20_r2_table_multicell_chatml_breakout_F9`), Lean mutant `LM13`, Lean refutation `R5` (`refute_M20_F9_multicell_chatml_breakout`), plus real Rust catches `F4`, `F8`, and `F9`.

### L28 — `R2-Compact`, Virtual Atlas & Prefix Truncation Fail-Closed (`L28_r2_compact_and_virtual_atlas_fail_closed`)
1. **Law:** Compact header rendering and virtual atlas projection are permitted only for clean system policy or clean verified tool records while every zero, external, model-synthesized, tainted, or mixed authority falls back to full Mealy fencing, and truncating any sanitized output to any prefix length never introduces a forbidden sequence.
2. **What it stops:** Dropping protective fence wrappers on model-synthesized or tainted frames to save tokens, or creating a new fence breakout when `query_frame_slice` slices a rendered projection to a character cap.
3. **Without it:** A model-synthesized frame (`AUTH_MODEL_SYNTH = 8`) or mixed-authority frame could render in compact mode without full Mealy fencing in `lens.rs`, or post-sanitize cap truncation (`F17`) could compromise fence safety.
4. **Evidence:** Bend mutant `M21` (`M21_r2_compact_allows_model_synth`), Lean mutant `LM14`, Lean refutation `R7` (`refute_M21_r2_compact_allows_synth`), `84` true 3-way `r2_compact` lockstep vectors, plus Rust catch `F17`.

### L29 — Universal Table Cell Marker Injectivity & Spoof Invariance (`L29_r2_table_marker_injectivity`)
1. **Law:** Across every possible raw string, null cells, missing cells, and string cells always produce mutually distinct sanitized outputs, stripping hidden spoofing characters before classification leaves the encoding invariant, strings whose visible text is empty or matches null or missing markers are explicitly quoted, and all visible text is preserved.
2. **What it stops:** Invisible-character spoofing (`F9`) where a string like `"\u{200B}null"` or `"\u{200B}"` sneaks past plain marker checks and renders ambiguously as a real JSON `null`, `<missing>`, or unquoted empty cell.
3. **Without it:** An LLM reading a hoisted `R2` table could be tricked into misreading an attacker-controlled string cell as a missing or null field (or vice versa), and invisible spoofing characters could survive into table output.
4. **Evidence:** Bend mutant `M28` (`M28_table_cell_hidden_spoof_marker_F9`), Lean mutant `LM15`, Lean refutation `R6` (`refute_M28_F9_hidden_cell_marker_spoof`), plus real Rust catches `F9` and `F17`.

### L30 — Lens Tier Bounds & Universal `extract_field` Semantics (`L30_lens_tier_bounds_and_extract_field`)
1. **Law:** Lens tiers are valid if and only if they lie between zero and three, and path-based field extraction satisfies empty-path identity, multi-step path composition, deep map key lookup, arbitrary array indexing, and fail-closed absence on out-of-bounds indices or type mismatches.
2. **What it stops:** Passing out-of-range lens tiers (`>= 4`) across FFI, panicking on out-of-bounds array indices, or silently coercing a map lookup on an array (or index lookup on an atom) into bogus data.
3. **Without it:** Malformed projection paths or invalid tier numbers in `ffi.rs` / `lens.rs` (`extract_field`) could panic, misroute nested path slices, or silently return wrong values instead of failing closed.
4. **Evidence:** Exact biconditional against frozen `spec_extract_field` / `specExtractField`, Plane B Bend×WASM lockstep (`540` vectors), and Rust `lens.rs` regression tests (`F17`; no standalone Bend/Lean kernel mutant).

---

## 3. Plane A: Canonical Wire, `Float64`, Map/Dict, JSON Sentinels & `resolved_frame_cid` (7 Laws)

### L09 — Canonical Integer Round-Trip Identity (`L09_canon_roundtrip`)
1. **Law:** For any canonical fixint and unsigned integer threshold limits and every logical integer value, encoding the integer and immediately decoding it recovers the exact original logical integer.
2. **What it stops:** Off-by-one boundary bugs in integer tag selection that corrupt values right at the boundary between compact fixints, tagged signed integers, and large unsigned integers.
3. **Without it:** Storing an integer in a Cowrie frame and reading it back in `canonical.rs` could silently change its numeric value or fail to decode a freshly encoded frame.
4. **Evidence:** Paired with `M03` / `LM03` (`non_canonical_int_accepted`) on companion laws `L10`–`L11`, plus `300` true 3-way `wire_int` lockstep vectors and `150` golden/fuzz conformance vectors (no standalone encode mutant).

### L10 — Zero-Allocation Verifier Equals Strict Decoder (`L10_verify_iff_decode`)
1. **Law:** For every wire integer and every threshold setting, the zero-allocation verifier returns true if and only if the wire encoding satisfies the frozen canonical boundary specification and if and only if the strict decoder accepts it.
2. **What it stops:** Verifier-decoder differential bugs where the fast zero-allocation verifier (`verify_frame_zero_alloc`) approves a non-canonical encoding that the full decoder rejects, or vice versa.
3. **Without it:** An attacker could craft a frame that passes fast gateway verification (and gets signed/cached) but crashes or parses differently inside `decode_frame_strict`.
4. **Evidence:** Bend mutant `M03` (`M03_non_canonical_int_accepted`), Lean mutant `LM03`, and `300` true 3-way `wire_int` lockstep vectors.

### L11 — Canonical Wire Uniqueness (`L11_canon_wire_unique`)
1. **Law:** Every wire integer representation accepted by the strict decoder re-encodes to the exact same wire representation.
2. **What it stops:** Malleable encodings where the same integer has two valid byte representations (for instance encoding `5` as both a compact fixint and a tagged integer), which would produce two different SHA-256 CIDs for identical data.
3. **Without it:** Content-addressed deduplication, Merkle proofs, and Ed25519 CID-scoped declassification tokens could all be defeated by re-encoding the same logical value with a non-minimal tag.
4. **Evidence:** Bend mutant `M03` (`M03_non_canonical_int_accepted`), Lean mutant `LM03`, and `300` true 3-way `wire_int` lockstep vectors.

### L22 — Strictly Ascending Map Keys & No Unused Dictionary Keys (`L22_map_keys_and_dict_all_used`)
1. **Law:** Map key verification accepts a key index list if and only if every index is strictly increasing and within the dictionary size, rejecting any out-of-bounds, duplicate, or unsorted key at any position, and dictionary usage verification succeeds if and only if every declared dictionary entry is referenced at least once.
2. **What it stops:** CID malleability via shuffled map keys, duplicate-key shadowing attacks, out-of-bounds dictionary indexing, and smuggling unreferenced covert strings inside the frame dictionary.
3. **Without it:** Two JSON objects with identical keys in different orders would hash to different CIDs, or an attacker could stuff arbitrary unused strings into a frame's dictionary to alter its CID without changing its decoded JSON value.
4. **Evidence:** Exact non-circular biconditionals against frozen `spec_strictly_asc_from` and `spec_all_lt_in`, `200` true 3-way `map_keys` lockstep vectors, `760` Plane A Bend×WASM lockstep vectors, plus `182` independent Python oracle checks (`F11`/`F18`; no standalone Bend/Lean kernel mutant).

### L31 — De-Circularized Canonical `Float64` (`L31_canon_float64_bijective_and_idempotent`)
1. **Law:** Sixty-four-bit floating-point canonicalization and verification match their frozen specifications identically, canonicalization is idempotent, and both negative zero and every non-canonical quiet or signaling not-a-number payload are strictly rejected.
2. **What it stops:** Hash divergence caused by IEEE-754 floating-point malleability, where `-0.0` vs `+0.0` or dozens of distinct NaN bit patterns represent the same value yet hash to different SHA-256 CIDs.
3. **Without it:** Two runtimes on different CPUs or languages could serialize logically equal floating-point tensors or metrics into non-matching CIDs, or accept covert payload bits hidden inside NaN mantissas.
4. **Evidence:** De-circularized frozen specs in `SPEC.bend`/`Laws.lean`, Lean bit-exact mutant `LM25` (`LM25_f64_bits_drops_nan_canon`) on its machine-word twin `L37`, plus `100` true 3-way `f64_bits` lockstep vectors.

### L32 — Lossless JSON Sentinel Round-Trip & Fail-Closed Parsing (`L32_json_sentinel_bijectivity_and_fail_closed`)
1. **Law:** Every binary bytes, special float, tensor reference, plain map, and reserved-key wrapped map value round-trips losslessly through JSON sentinel emission and parsing, while any malformed or partial reserved sentinel object fails closed by returning none.
2. **What it stops:** Silent data corruption when bridging Cowrie binary types through JSON (`$bytes`, `$float`, `$tensor`, `$map`), and partial-object smuggling (`F6`) where a broken `"$tensor"` object silently falls through as a plain map.
3. **Without it:** A malformed sentinel object from an untrusted JSON caller in `canonical.rs` (`from_json`) would be accepted as an ordinary map instead of returning `Err(InvalidContract)`.
4. **Evidence:** Directly formalizes real Rust audit catch `F6` (verified in `verify_formal.py` Stage 4 and `cargo test::formal_recheck_catches_f4_f5_f6_f7_f8`), plus `760` Plane A Bend×WASM lockstep vectors (no standalone Bend/Lean kernel mutant).

### L33 — Universal `resolved_frame_cid` Repack Invariance & Tensor Binding (`L33_resolved_frame_cid_repack_and_binding`)
1. **Law:** Resolved frame content identifiers match the frozen specification, appending unrelated tensors to a shard leaves every valid resolved identifier unchanged across arbitrary reference lists, any out-of-bounds tensor reference at any position fails closed, and changing the frame identifier, a referenced tensor's byte length, or its four-mebibyte Merkle root strictly changes the resolved identifier.
2. **What it stops:** Shard repacking invalidating existing content-addressed frame identities when new tensors are appended, dangling out-of-bounds tensor references silently succeeding, or swapping tensor bytes without changing the frame's resolved CID.
3. **Without it:** Repacking a `.cowrie` shard with extra tensors would break cached resolved CIDs, or a malicious shard in `shard.rs` could swap a tensor's length or content behind an unchanged frame CID.
4. **Evidence:** Exact biconditional against frozen `spec_resolved_frame_cid` / `specResolvedFrameCid` across arbitrary ref lists and tensor positions, paired with real Rust catch `F3` and `14` Merkle/tensor bitflip conformance tests (no standalone Bend/Lean kernel mutant).

---

## 4. Plane C–D: `CWZM` Binary-Skip, Universal Merkle, `.cwwal`, `LiveIvfStore` & `CWSP` (8 Laws)

### L12 — Single-Page `CWZM` Zero False-Negative Overlap (`L12_zonemap_no_false_neg`)
1. **Law:** Zone overlap testing matches exact closed-interval intersection, and any zone built from a page of keys is guaranteed to overlap every query range that contains at least one key from that page.
2. **What it stops:** Off-by-one strict-inequality bugs (`lo < max_key` instead of `lo <= max_key`) that silently skip a page whose boundary key matches the query endpoint.
3. **Without it:** Range queries in `zonemap.rs` (`ZoneMap::query_key_range`) would suffer silent false negatives whenever a matching record sat on a page's minimum or maximum key boundary.
4. **Evidence:** Bend mutant `M04` (`M04_zonemap_strict_lt_false_negative`), Lean mutant `LM04`, plus real Rust catches `F2` and `F14`.

### L23 — Multi-Page `CWZM` Binary-Skip & Early-Break Exactness (`L23_sorted_zonemap_early_break_exact`)
1. **Law:** Whenever the query lower bound does not exceed the upper bound and pages form disjoint monotonic zones, binary-skipping pages below the lower bound and stopping once a page's minimum exceeds the upper bound returns the exact same page list as scanning every page, while any inverted query range returns the empty list.
2. **What it stops:** Fast `partition_point` binary search plus early-break pruning diverging from a brute-force full scan, or returning garbage pages on inverted queries (`lo > hi`).
3. **Without it:** Range queries over large 16 KB `CWZM` zoned shards in `zonemap.rs` would either miss matching pages on boundary conditions or keep scanning/returning bogus hits when given an inverted range.
4. **Evidence:** Lean refutation `R14` (`refute_L23_unsorted_zonemap_needs_disjoint_precondition`, proving the monotonic-disjoint precondition is strictly necessary), paired with `M04`/`LM04` on `L12`, `200` Lean×Bend `cwzm_disjoint` lockstep vectors (including inverted `hi < lo`), `50` native C-ABI CWZM trials, and real Rust catches `F2`, `F14`, and `F17`.

### L13 — Universal RFC 6962 Merkle Injectivity & Domain Separation (`L13_merkle_domain_and_odd_safe`)
1. **Law:** Flattening the leaves of any reduced Merkle tree recovers the exact input leaf sequence across all lengths, frame-only roots and frame-plus-tensor roots bind exact counts and subtrees under distinct domain tags and never collide, and odd-length leaf lists are promoted without duplicating the trailing leaf.
2. **What it stops:** Second-preimage attacks like Bitcoin's CVE-2012-2459 (where duplicating an odd trailing leaf makes `[a, b, c]` collide with `[a, b, c, c]`), fuel-truncated tree reduction stopping early on large shards, and cross-domain collisions between frame-only (`0x02`) and frame+tensor (`0x04`) roots.
3. **Without it:** An attacker could append a duplicate final frame to a shard without changing its Merkle root, or forge a frame-only shard that collides with a tensor-bearing shard in `merkle.rs` / `shard.rs`.
4. **Evidence:** Bend mutants `M22` (`M22_smoking_gun_merkle_const_empty`), `M23` (`M23_smoking_gun_merkle_cve_2012_2459_dup_odd`), `M30` (`M30_merkle_fuel_truncated_to_2n`), and `M31` (`M31_shard_merkle_drops_frames`), Lean mutants `LM16` and `LM17`, plus Lean refutations `R8` and `R9`.

### L34 — Merkle Leaf, Frame-Root & Tensor Commitment Sensitivity (`L34_merkle_leaf_and_tensor_sensitivity`)
1. **Law:** Changing any leaf payload in a Merkle tree, changing a frame leaf inside a shard Merkle root, or changing a tensor's four-mebibyte Merkle commitment strictly changes the resulting root digest.
2. **What it stops:** Degenerate or stubbed Merkle roots that ignore frame trees or tensor commitments while still satisfying structural domain-tag checks.
3. **Without it:** Silent bit-rot or malicious tampering of a frame entry or a 4 MiB tensor chunk in Plane C would go undetected when verifying the shard's top-level Merkle seal.
4. **Evidence:** Bend mutants `M22` (`M22_smoking_gun_merkle_const_empty`) and `M31` (`M31_shard_merkle_drops_frames`), Lean mutant `LM16`, Lean refutation `R8`, plus real Rust catches `F2` and `F3`.

### L14 — Complete `.cwwal` Recovery: Torn Tail, Mid-Tamper, Gaps & Rollbacks (`L14_wal_torn_vs_mid_tamper`)
1. **Law:** Write-ahead log recovery matches its frozen specification across arbitrary starting sequence numbers and both recovery modes, recovering clean prefixes intact, tolerating a final torn tail record only when torn-tail recovery is enabled, and failing closed on any mid-file corruption or any sequence number that deviates downward or upward from the expected monotonic counter.
2. **What it stops:** Silently truncating away mid-log tampering as if it were a power-loss crash at EOF, accepting skipped sequence numbers (missing records), or accepting rollback replays (`seq <= exp_seq`).
3. **Without it:** An attacker who corrupted an earlier WAL record or replayed an older valid record at a lower sequence number in `wal.rs` (`Wal::recover`) could erase committed history or replay old writes without triggering an error.
4. **Evidence:** Bend mutants `M05` (`M05_wal_mid_tamper_silently_truncated`) and `M33` (`M33_wal_rollback_seq_le_replay`), Lean mutants `LM05` and `LM24`, Lean refutation `R16` (`refute_M33_wal_rollback_seq_le_replay`), plus real Rust catches `F5` and `F16`.

### L24 — Sequential WAL Tombstone/Re-Insert Replay & `StatePage` `runtime_id` (`L24_wal_tombstone_reinsert_and_statepage_rt`)
1. **Law:** Live write-ahead log replay composes sequentially across concatenated logs, tombstones remove only the targeted identifier while preserving every other live identifier, re-inserting an identifier leaves it live with exact multiplicity one while preserving all bystanders, and state-page runtime checks fail closed whenever a required runtime identifier is missing or mismatched in the file.
2. **What it stops:** Unordered tombstone sets permanently killing re-inserted frames (`F5`), tombstones wiping innocent bystander records, duplicate live CIDs accumulating on re-insert, and empty file `runtime_id` strings bypassing caller runtime pinning (`F7`).
3. **Without it:** A frame deleted and later re-added to `.cwwal` would stay dead forever (or appear twice), and a KV/SSM `StatePage` with an empty `runtime_id` header would load into the wrong model runtime.
4. **Evidence:** Bend mutants `M12` (`M12_wal_tombstone_wipes_bystanders_F5`), `M13` (`M13_statepage_empty_runtime_bypass_F7`), and `M24` (`M24_smoking_gun_wal_opframe_no_dedup`), Lean mutant `LM18`, Lean refutation `R10`, `50` native C-ABI WAL replay trials, plus real Rust catches `F5` and `F7`.

### L35 — `LiveIvfStore` Crash-Safe `.cwgen` Compaction Watermark (`L35_live_ivf_compaction_crash_invariant`)
1. **Law:** Recovering a live vector index before compaction, after a crash between publishing the compacted generation file and resetting the write-ahead log, and after the write-ahead log reset completes all yield the exact same logical vector list with every vector appearing once.
2. **What it stops:** Duplicate vector resurrection (`F10`) if the process crashes right after atomically publishing the compacted `.cwgen` shard but before truncating or rotating the `.cwwal` log.
3. **Without it:** On restart after a mid-compaction crash in `wal.rs` (`LiveIvfStore::open`), vectors already baked into the base `.cwiv` generation would be replayed a second time from the stale WAL, corrupting nearest-neighbor results.
4. **Evidence:** Bend mutant `M25` (`M25_live_ivf_ignores_watermark_F10`), Lean mutant `LM19`, Lean refutation `R11` (`refute_M25_F10_live_ivf_watermark_ignored`), `150` Lean×Bend `ivf_watermark` lockstep vectors, plus real Rust catches `F10` and `F16`.

### L36 — `StatePage` HMAC-First Error Precedence (`L36_statepage_hmac_precedence`)
1. **Law:** Across all nine combinations of key presence, authentication flag, message authentication tag validity, and header validity, any key-flag mismatch or failed authentication tag always reports an authentication mismatch before reporting header or flag errors, while an unkeyed unauthenticated page rejects invalid headers and non-canonical flags.
2. **What it stops:** Verification oracle leaks (`F13`) where unauthenticated header or flag checks run ahead of HMAC-SHA256 verification, and accepting invalid headers on unkeyed flag-zero pages.
3. **Without it:** Forged `StatePage` blobs could trigger header parsing bugs or leak structural error distinctions before the HMAC tag was verified in `shard.rs` (`verify_statepage_bytes`), or fail open on invalid unkeyed headers or NULL-key FFI calls (`F15`).
4. **Evidence:** Bend mutants `M26` (`M26_statepage_hmac_flag_precedence_bypass_F13`) and `M29` (`M29_statepage_nokey_bad_hdr_accept`), Lean mutant `LM20`, Lean refutation `R12` (`refute_M26_F13_statepage_hmac_flag_precedence`), `160` true 3-way real-HMAC `sp_precedence_all16` lockstep vectors, plus real Rust catches `F13` and `F15`.

---

## 5. Lean-Exclusive Machine-Word, Universal Merkle & Declarative Infix Laws (3 Laws)

### L37 — Bit-Exact `UInt8`, Arithmetic `Int64` ZigZag & IEEE-754 `UInt64` Float64 (`L37_lean_u8_bitvec_and_i64_zigzag`)
1. **Law:** Over exact fixed-width machine words, eight-bit taint detection, propagation, and header validation match their frozen bitmask specifications while preserving the low seven origin bits, sixty-four-bit signed ZigZag encoding matches exact integer arithmetic and round-trips bijectively across all sixty-four-bit values including the minimum signed integer, and sixty-four-bit IEEE floating-point bit canonicalization matches its frozen bitmask specification idempotently while rejecting negative zero and non-canonical not-a-number bit patterns.
2. **What it stops:** Word-size overflow, sign-extension bugs at `i64::MIN`, bitmask typos (`0x80` vs `0x84` vs `0x7F`), and raw IEEE-754 bit-level NaN/zero discrepancies that abstract unary natural-number models cannot see.
3. **Without it:** A bit-shift bug in `zigzag_i64` (such as dropping the arithmetic sign-bit XOR), a mask bug in `UInt8` authority propagation, or a broken IEEE-754 NaN mask in `canonical.rs` would corrupt wire bytes on real 64-bit CPUs even if abstract math proofs passed.
4. **Evidence:** Lean mutants `LM21` (`LM21_lean_uint8_propagate_clobbers_origin`), `LM22` (`LM22_lean_i64_zigzag_drops_sign_xor`), `LM25` (`LM25_f64_bits_drops_nan_canon`), and `LM26` (`LM26_uint8_isTainted_ignores_ext`), plus `120` Lean×WASM `zigzag64` vectors and `500` true 3-way `propagate` + `header_meta_byte` + `f64_bits` lockstep vectors.

### L38 — Well-Founded Fuel-Free Universal Merkle Structural Injectivity (`L38_lean_merkle_universal_injective`)
1. **Law:** Without any artificial recursion fuel limit, any two lists of atomic leaf digests that reduce to the same Merkle tree digest must be identical lists, and any two pairs of atomic frame and tensor digest lists that yield the same shard Merkle root must have identical frame lists and identical tensor lists.
2. **What it stops:** Any hidden structural Merkle collision at arbitrarily large shard sizes (not just small 0–4 leaf test cases) and any fuel-exhaustion edge case that could collapse distinct trees together.
3. **Without it:** Structural flaws in RFC 6962 odd-node promotion or dual-tree `0x02`/`0x04` root framing could survive finite testing and allow two distinct shard layouts to share one Merkle root.
4. **Evidence:** Lean mutants `LM16` (`LM16_smoking_gun_merkle_const_empty`) and `LM17` (`LM17_smoking_gun_merkle_cve_2012_2459_dup_odd`), plus Lean refutations `R8` (`refute_M22_merkle_const_empty`) and `R9` (`refute_M23_merkle_cve_2012_2459`).

### L39 — Declarative Contiguous-Infix Prefix Safety, Sublist & Idempotence (`L39_lean_fence_declarative_infix_and_idempotent`)
1. **Law:** Stated directly in terms of contiguous sublists without sharing any finite-state machine with the sanitizer, no prefix of any length taken from a sanitized output ever contains triple left angle brackets, triple right angle brackets, or ChatML open or close digraphs, no spoofing symbol survives, all visible input symbols remain in order as a sublist, output length is at most twice the visible input length, and sanitizing twice produces the exact same result as sanitizing once.
2. **What it stops:** Circular "same-FSM" blind spots where both the sanitizer and the forbidden-pattern checker share the exact same state-machine bug, breakout sequences created by post-sanitize cap truncation (`F17`), and double-escaping drift when already-sanitized text is re-sanitized.
3. **Without it:** Slicing a sanitized `R2` projection to `max_chars` in `query_frame_slice` (`F17`), re-sanitizing an already-sanitized string, or shipping a shared FSM bug in both sanitizer and spec could leak live fence or ChatML tokens into LLM prompts.
4. **Evidence:** Lean mutant `LM02` (`LM02_four_bracket_fence_bypass_F1`), Lean refutation `R5` (`refute_M20_F9_multicell_chatml_breakout`), plus real Rust catches `F1`, `F9`, and `F17`.

---

## Trust Boundary: What Is NOT Proved

These 40 laws are proved over clean functional reference models in Bend and Lean 4, and empirically cross-checked against the compiled Rust/WASM production binaries via `4,710` differential lockstep vectors (`2,600` Bend×WASM + `1,544` true 3-way Lean×Bend×WASM + `566` 2-way Lean×WASM/Bend) plus `100` native `libcowrie_core.so` C-ABI trials. The following layers sit **outside** the mechanized proof boundary and rely instead on RFC test vectors, fuzz/negative suites, and manual/agent code audits:

- **Hand-rolled cryptography & hardware SIMD:** `SHA-256` (`SHA-NI`, `ARMv8 SHA2`), `HMAC-SHA256`, `Ed25519` (`GF(2^255 - 19)` limb arithmetic), and `AVX2`/`NEON` vector dot-product kernels are verified by RFC 8032 / RFC 4231 test vectors and scalar-vs-SIMD parity tests, not formalized inside Lean or Bend. Merkle proofs (`L13`, `L34`, `L38`) assume collision resistance of SHA-256 rather than proving properties of the SHA-256 compression function.
- **Rust `unsafe`, C-ABI memory safety & OS crash durability:** Raw pointer validation and `catch_unwind` boundaries in `ffi.rs`, `mmap` lifetime safety, `flock(2)` / `rename(2)` / `fsync(2)` durability semantics on real filesystems, and integer/allocation limits in the Rust binaries are tested by Rust unit/negative suites (`F12`, `F15`, `F16`, `F17`), not verified by a Rust-level prover such as Kani or Verus.
- **Model-to-Rust translation fidelity:** There is no mechanically verified compiler from Bend or Lean to the Rust crate `cowrie-core`. Behavioral equivalence between the proven models and the Rust/WASM binaries is tested empirically by differential lockstep (`4,710` vectors + `100` C-ABI trials), conformance suites, and the independent Python oracle (`182` checks), which can catch mismatches with high confidence but is not a mathematical proof over the compiled machine code.
- **UTF-8 / Unicode classification tables:** The formal Plane B models abstract input characters into a 6-symbol alphabet (`Lt`, `Gt`, `Pipe`, `Esc`, `Hidden`/`Spoof`, `Other`). Exact Unicode codepoint range classification for invisible/Bidi/Tag/C0/C1 characters in `lens.rs` is checked by Rust/WASM unit tests and differential lockstep rather than formalized codepoint-by-codepoint.
- **External runtime connectors:** Out-of-core integrations (`wasm/mcp-mediator.mjs`, `adapters/cloudflare-workers/`, `python/cowrie/integrations/`) consume the Rust/WASM core over FFI or WASM and are covered by integration and adversarial test suites rather than mechanized proofs.
