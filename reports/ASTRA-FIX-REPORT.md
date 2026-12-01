# CARBON — ASTRA P0/P1 Remediation & v1.3.1 Release Report

**Date (UTC):** 2026-12-01T07:20–07:42Z  
**Baseline Audited:** `Neumenon/cowrie` `main` @ `de8ec06cb9a761d9e8ad8e0ea1e3034740ebc835`  
**Unified Release Commit:** `93c878efbb0dc05775061d66989df7004af3c095` (`main`, annotated tag `v1.3.1`, PyPI `cowrie-ai==1.3.1`, GitHub Release `v1.3.1`)  
**Worktree / Build Dir:** `/tmp/cowrie-astra-fix` (`fix/astra-v1.3.1`, fast-forward merged into `/home/omen/cowrie` `main`) · `CARGO_TARGET_DIR=/tmp/astra-cargo-target`  
**Formal Proofs Constraint:** `0` changes to `formal/*.lean` or `formal/*.bend` (verified via `git diff --stat formal/` — only `formal/README.md` touched).  
**Final Verdict:** **`CARBON FIX BLOCKED`** — All code, CLI, docs, receipt, packaging, GitHub release/tag/About, PyPI `cowrie-ai==1.3.1` publish, and Cloudflare three-site deployments are **DONE and live-verified**; four external registry yank/deprecate actions (`cowrie-ai==1.3.0` PyPI yank, `cowrie-py` PyPI yank, `cowrie-codec` npm deprecate, `cowrie-rs` crates.io yank) are **BLOCKED** by missing credentials / PyPI Web UI 2FA (detailed in §6).

---

## 1. Finding-by-Finding Disposition (`ASTRA-01`–`ASTRA-38`)

Every P0 and P1 finding in `reports/ASTRA-REVIEW.md` / `reports/ASTRA-REVIEW.json` was independently reproduced against `main` @ `de8ec06` before editing. Two additional gaps missed by ASTRA were discovered and fixed during verification:
1. **Stale WASM binary & hardcoded test path:** `/home/omen/cowrie/wasm/cowrie_core.wasm` (`296,652 B` / `115.7 KiB` gzip) was built on Nov 30 (`16db9e0`) *before* Carbon audit fixes (`3199bd6`) and Autonomy Leases (`f22fa91`), and `wasm/test_wasm.mjs:24` hardcoded `/tmp/cowrie-cargo-target` instead of honoring `CARGO_TARGET_DIR`. Rebuilding `v1.3.1` yields **`373,558 B` (`364.8 KiB`) raw / `138,410 B` (`135.2 KiB`) gzip-9**, `0` host imports, Node v22 `0.98 ms` cold / `0.42 ms` warm instantiate, `1.91 µs` (`1912.1 ns`) verify+CID — now committed in `receipts/receipt_v1_3_wasm_and_binaries.json`.
2. **Notebook privacy leaks:** `notebooks/EXP-04-cowrie-kv-connector.ipynb` contained `Post-EIN`, `Google AI Ultra`, `2,000 CU/mo`, `Colab Ultra`, and default `COWRIE_GIT_REF="feat/cloud-lane-01"`. All sanitized and `COWRIE_GIT_REF` defaulted to `"main"`.

| ID | Sev | Verification vs `de8ec06` | Status | Resolution & Files |
|---|---|---|---|---|
| **ASTRA-01** | P0 | Reproduced: PyPI `1.3.0` built from `26485db` | **FIXED (publish) / BLOCKED (yank 1.3.0)** | Published `cowrie-ai==1.3.1` from unified commit `93c878e` with PyPI-safe `README.pypi.md` and verified clean `pip install cowrie-ai==1.3.1`. Yanking `cowrie-ai==1.3.0` is **BLOCKED** (PyPI Warehouse has no programmatic yank API; requires interactive Web UI 2FA). |
| **ASTRA-02** | P0 | Reproduced: tag `v1.3.0` → `7d064f9`, assets → `26485db` | **FIXED** | Created annotated tag `v1.3.1` and GitHub Release `v1.3.1` (latest) on `93c878e` with wheel, sdist, `SHA256SUMS.txt`, and structured notes. Edited `v1.3.0` release notes as superseded without force-moving tag `v1.3.0`. |
| **ASTRA-03** | P0 | Reproduced: `receipt_v1_2_formal_lean.json` has `controls_tested=26`, `refutations=16`; Bend had `34` | **FIXED** | Replaced `60 mutants` attributed to Lean with `26 Lean kernel mutants (LM01–LM26) + 16 constructive refutations (R1–R16)` across `README.md`, `README.pypi.md`, `SPEC.md`, `CHANGELOG.md`, `ROADMAP.md`, `CITATION.cff`, `RETRACTION.md`, `docs/laws-plain-english.md`, `docs/archive/USES-DEEP-DIVE.md`, `docs/assets/cowrie-banner-{dark,light}.svg`, and all 3 Cloudflare sites. |
| **ASTRA-04** | P0 | Reproduced: `formal/README.md`, `harness/*`, `reports/COWRIE-BOOK.md` treated Bend as active co-prover; `docs/laws-plain-english.md` listed unlabelled `M01`–`M34` | **FIXED** | Labeled Bend 2.0.35 as **legacy tooling** in `formal/README.md`, `harness/{PHASE1,PHASE2,FINDINGS}.md`, and `reports/COWRIE-BOOK.md`. Stripped all unlabelled `M01`–`M34` from `docs/laws-plain-english.md` (verified 0 standalone `M##` remaining). |
| **ASTRA-05** | P0 | Reproduced + found stale `115.7 KiB` binary predating leases | **FIXED** | Rebuilt `cowrie_core.wasm` at `v1.3.1`, fixed `wasm/test_wasm.mjs` to honor `CARGO_TARGET_DIR`, committed `receipts/receipt_v1_3_wasm_and_binaries.json` (`135.2 KiB` gzip-9, `0.98 ms` cold / `0.42 ms` warm, `1.91 µs` verify+CID), updated `omenworks.dev`, `femiadeniran.com`, banners, and `docs/archive/USES-DEEP-DIVE.md` (resolved `115.7` vs `102.2 KiB` contradiction). |
| **ASTRA-06** | P0 | Reproduced: `RETRACTION.md:39` and `omenworks.dev/` conflated `98.2%–100.0%` syntactic with `85.1%–99.1%` volatile trailer | **FIXED** | Separated syntactic-variant (`98.2%–100.0%`) and volatile `request_ts` trailer (`85.1%–99.1%`) hit rates across `RETRACTION.md`, `README.md`, `README.pypi.md`, `docs/PROFILES.md`, `docs/archive/USES-DEEP-DIVE.md`, and all 3 sites; cited both `receipt_exp_b2_a2_multi_engine.json` and `receipt_exp_a3_canonical_prefix.json`. |
| **ASTRA-07** | P0 | Reproduced (note: 1-based JSON entries 2 & 54 = 0-based `[1]` & `[53]`) | **FIXED** | Updated `receipts/RUN-INDEX.md` and `receipts/RUN-INDEX.json` (and live `/receipts/run-index.json`): row 8 → `FAIL_THRESHOLD_1.36x_VS_1.35x (32/32 PARITY PASS)` citing raw `verdict=FAIL`; row 60 → `FAIL_PARITY_GATE (overrides raw script label PASS_WITH_AWQ_NONDET_CAVEAT due to parity_v4=0/64)`. |
| **ASTRA-08** | P0 | Reproduced: active `docs/CLOUD-LANE-01.md` leaked internal plan/credit/branch info | **FIXED** | Stripped `2026-11-ultra-aeo-monetization-plan.md`, `post-EIN`, personal credit-pool details, and `feat/cloud-lane-01`; moved via `git mv` to `docs/archive/CLOUD-LANE-01.md` with historical v1.2 banner and fixed relative links (`../../`). Also sanitized `notebooks/EXP-04-cowrie-kv-connector.ipynb`. |
| **ASTRA-09** | P0 | Reproduced: `omenworks.dev/benchmarks:109` overstated `RUN-INDEX.md` coverage | **FIXED** | Rewrote `/benchmarks` intro to state explicitly that StatePage, S3, and Security V2 map to `RUN-INDEX.md` (72 runs + 1 security summary), while A2-Split (5 models), clean 80-task B2-b, Lean 4 proofs, and v1.3.1 WASM/binaries map to their linked standalone JSON receipts. |
| **ASTRA-10** | P1 | Reproduced: live `/receipts/{edge-32k-250k,run-index,complete,shani,wasm}.json` leaked `/home/omen`, `bendweb-live`, `worktrees/eureka-engine`, `BEND_CUDA`, `mcp_wire_firewall` | **FIXED** | Redacted `/home/omen/...` and `bendweb-live` in `receipts/RUN-INDEX.{md,json}` and `receipts/receipt_reframe_edge_32k_250k_3090.json`; removed `/receipts/{complete,shani,wasm}.json` routes from `/home/omen/sites/build_workers.py` (live verified HTTP `404`); pointed `RECEIPT_UPSTREAM` to tag `v1.3.1` and added `/receipts/{wasm-binaries,b1-multi-engine,a3-canonical-prefix}.json`. |
| **ASTRA-11** | P1 | Reproduced: relative links & `<picture>` banner broke on PyPI; `RETRACTION.md` & `docs/AUTONOMY-LEASES.md` missing from sdist | **FIXED** | Generated `README.pypi.md` with absolute `https://github.com/Neumenon/cowrie/blob/v1.3.1/...` links and raw SVG banner URL (`https://raw.githubusercontent.com/Neumenon/cowrie/v1.3.1/docs/assets/cowrie-banner-dark.svg`), pointed `pyproject.toml` `readme = "README.pypi.md"`, added `README.pypi.md`, `RETRACTION.md`, `docs/AUTONOMY-LEASES.md` to `MANIFEST.in`, and added automated assertions in `tests/test_packaging_smoke.py`. |
| **ASTRA-12** | P1 | Reproduced: `cowrie lease [<sub>] --help`, `verify-bundle --help`, `mcp-proxy --help` exited non-zero | **FIXED** | Added exit-0 `-h`/`--help` handling and per-subcommand usage printers in `crates/cowrie-cli/src/lease_cmd.rs`, `crates/cowrie-cli/src/main.rs`, and `wasm/bin/cowrie.mjs`. Added regression tests in `tests/test_autonomy_leases.py`, `tests/test_ecosystem_connectors.py`, and `tests/test_packaging_smoke.py`; verified on live PyPI wheel install. |
| **ASTRA-13** | P1 | Reproduced: `$48,276/mo` cloud pricing in Profile E tool, `min=2000`, wrong receipt numbers | **FIXED** | Reframed `/home/omen/sites/omenworks/estimator.html` for Profile E in local gross total tokens & prefill GPU-hrs avoided (no cloud dollar headline), raised `ptok` floor to `min="4096"` (and `0` below `4096`), labeled `−89.4%` as gross total tokens, and cited `receipt_exp_b1_b2b_multi_engine.json` for `2.34×–4.05×` output inflation and `+86.5%..+153.7%` cached-cloud penalty. |
| **ASTRA-14** | P1 | Reproduced: legacy `cowrie-py 2.1.1`, `cowrie-codec 2.0.0`, `cowrie-rs 2.0.0` live | **BLOCKED** | Attempted all three directly; blocked by missing credentials / PyPI Web UI 2FA (see §6 for exact errors and required maintainer actions). |
| **ASTRA-15** | P1 | Reproduced: stale GitHub About & missing PyPI author/homepage | **FIXED** | Updated GitHub Repo About via `gh repo edit` (new `v1.3.1` description, `homepage: https://omenworks.dev/`, 10 topics) and `pyproject.toml` (`authors`, `description`, `Homepage`, `v1.3.1` doc/changelog URLs), `Cargo.toml`, `crates/cowrie-core/Cargo.toml`, `wasm/package.json`, `CITATION.cff`, `python/cowrie/__init__.py`. |
| **ASTRA-16** | P1 | Reproduced: `wasm/package.json` & `mcp-config --bin npx` advertised unpublished `npx cowrie-ai` | **FIXED** | Removed `npx cowrie-ai mcp-proxy` from `wasm/package.json`; made `cowrie mcp-config --bin npx` refuse fail-closed (exit 2) in both `crates/cowrie-cli/src/main.rs` and `wasm/bin/cowrie.mjs` (defaulting `binMode` to `"cowrie"`), with regression tests. |
| **ASTRA-17** | P1 | Reproduced: `CHANGELOG.md:16` cherry-picked `+16.7 pp to +100 pp` | **FIXED** | Updated `CHANGELOG.md` (and `omenworks/index.md`) to report the full S3 range including the `−8.3 pp` 4K `SmolLM2-1.7B` regression (`95.8% → 87.5%`), `0 pp` to `+33.3 pp` in-window edge cells, and `+100 pp` (`0% → 100%`) when context exceeds the worker's native window. |
| **ASTRA-18** | P1 | Reproduced: `GLM-4.5-Air` `46/64` AWQ nondet caveat omitted beside `64/64` peers | **FIXED** | Added explicit `(3/3 QA; 46/64 AWQ nondet, native 1/64)` parity caveat beside `GLM-4.5-Air` `3.30×` across `README.md`, `README.pypi.md`, `docs/PROFILES.md`, `CHANGELOG.md`, `RETRACTION.md`, `ROADMAP.md`, `docs/archive/USES-DEEP-DIVE.md`, and all 3 Cloudflare sites. |
| **ASTRA-19** | P1 | Reproduced: `97.5 KB → 2.5 KB (−97.38%)` LanceDB claim unreceipted; fallback outputs `−92.63%` | **FIXED** | Replaced unreceipted `−97.38%` claim in `ROADMAP.md` with measured synthetic-fallback output (`31,647 B → 2,331 B`, `−92.63%`, `adapters/lancedb/cookbook_lancedb_mcp.py`, noting real LanceDB install not present on host). |
| **ASTRA-20** | P1 | Reproduced: `ROADMAP.md` leaked internal audit hold, private repo name, Playbook OS lock, private-doc filename | **FIXED** | Sanitized `ROADMAP.md` removing Playbook OS lock, internal audit hold, private repo name, and private-doc filenames (verified 0 hits in repo-wide grep). |
| **ASTRA-21** | P1 | Reproduced: `docs/USES-DEEP-DIVE.md` in active `docs/` with internal site-copy rule, stale line anchors, WASM contradiction | **FIXED** | Moved via `git mv` to `docs/archive/USES-DEEP-DIVE.md` with historical banner; removed internal workflow instructions and stale line anchors; resolved WASM/Lean/GLM/A2 claims; updated relative links to `../../`. |
| **ASTRA-22** | P1 | Reproduced: broken markdown and HTML asset links inside `docs/archive/` | **FIXED** | Fixed all broken relative markdown links and HTML CSS/asset paths in `docs/archive/{README.md,GAINS-AND-USES.md,ai-data-format.md,ai-data-format.html,formal-laws.html,making-cowrie.html}` (verified `0` broken markdown links across entire repo). |
| **ASTRA-23** | P1 | Reproduced: untracked `docs/ECONOMIC-IMPACT-AND-OUTREACH.md` on local disk | **FIXED** | Moved completely out of the repo working tree to `/home/omen/Documents/_archive/ECONOMIC-IMPACT-AND-OUTREACH.md` (verified absent from `/home/omen/cowrie/docs/`). |
| **ASTRA-24** | P2 | Reproduced: `19.7466×` rounded to `19.8×` on `/benchmarks` | **FIXED** | Changed `19.8×` → `19.7×` in `omenworks/benchmarks.html` and `omenworks/index.md`. |
| **ASTRA-25** | P2 | Reproduced: `"deterministic isolation"` on `omenworks.dev/` | **FIXED** | Replaced with `"deterministic provenance & capability gating"` in `omenworks/index.html` and updated `agent:instructions`. |
| **ASTRA-26** | P2 | Reproduced: `--accent-bg` undefined on `omenworks/`, mobile nav hidden, `.econ-row` wrap | **FIXED** | Fixed `--accent-bg` → `--accent-tint` on `omenworks/index.html`; enabled horizontal scrollable mobile nav bar across all HTML pages on all 3 sites; stacked `.econ-row` and estimator `.row` cleanly at `<=560px`. |
| **ASTRA-27** | P2 | Reproduced: historical `receipt_v1_2_formal_lean.json` has `*_lean_bend` key names; `/api/github-log` shows historical commit subjects | **RECORDED (INTENTIONALLY UNCHANGED)** | Preserved raw immutable `receipt_v1_2_formal_lean.json` untouched rather than editing historical measurement keys; live `/api/github-log` now leads with `93c878e`. |
| **ASTRA-28** | P2 | Reproduced: personal Gmail in historical git tags/commits and npm metadata | **PARTIALLY FIXED / HISTORICAL PRESERVED** | Set PyPI `authors` in `pyproject.toml` to `Femi Adeniran <hello@omenworks.dev>`. Historical git commits/tags preserved without history rewrite; npm maintainer email requires npm auth. |
| **ASTRA-29** | P2 | Reproduced: sparse `v1.3.0` GitHub release notes, no `SHA256SUMS.txt`, unsigned tag | **FIXED (notes & checksums) / UNSIGNED (no GPG key)** | Created GitHub Release `v1.3.1` with structured notes, links to `CHANGELOG.md`, `RETRACTION.md`, `SECURITY.md`, `AUTONOMY-LEASES.md`, and `SHA256SUMS.txt`. Host has 0 GPG secret keys, so annotated tag `v1.3.1` was used as instructed. |
| **ASTRA-30** | P2 | Reproduced: wheel links host glibc 2.39 (`manylinux_2_39_x86_64`) | **RECORDED (HOST LIMIT)** | Repaired cleanly with `auditwheel` to valid `manylinux_2_39_x86_64` on host glibc 2.42; older Linux distros require a `manylinux_2_28` Docker/CI build or source install via `cowrie_ai-1.3.1.tar.gz`. |
| **ASTRA-31** | P2 | Reproduced: stale `467.19 ms / 7.35 ms` in `formal/README.md` & `docs/laws-plain-english.md:277` | **FIXED** | Updated `formal/README.md` to `5.91 ms` (Lean native oracle) and `564.06 ms` (archival Bend median); updated `docs/laws-plain-english.md:277` to `2,110` Lean vectors + `100` C-ABI trials + `753`-case wire harness. |
| **ASTRA-32** | P2 | Reproduced: `17.73 GiB` vs `17.23 GiB` in `CLOUD-LANE-01.md`; unreceipted timings in `USES-DEEP-DIVE.md` | **FIXED** | Fixed `17.73 GiB` → `17.23 GiB computed` in `docs/archive/CLOUD-LANE-01.md` and archived/cleaned `docs/archive/USES-DEEP-DIVE.md`. |
| **ASTRA-33** | P2 | Reproduced: `73` double-counted summary row; row 26 ambiguity | **FIXED** | Clarified `72 runs + 1 security summary = 73 indexed entries` across `receipts/RUN-INDEX.{md,json}`, `README.md`, and sites; clarified row 26 `R*_save=0.769 (R*_total=1.581 incl. 918.1ms fg store)`. |
| **ASTRA-34** | P2 | Reproduced: `F1–F18` cited to `receipt_v1_2_formal_lean.json` instead of `formal/AUDIT.md` | **FIXED** | Cited `formal/AUDIT.md` explicitly for `F1–F18` across `README.md`, `RETRACTION.md`, `formal/README.md`, and all 3 sites. |
| **ASTRA-35** | P2 | Reproduced: internal `"Carbon"` codename in `docs/AUTONOMY-LEASES.md:1` and `README.md` | **FIXED** | Renamed `docs/AUTONOMY-LEASES.md` H1 to `# Cowrie Autonomy Leases` and cleaned public `"Carbon"` codename references in `README.md`, `omenworks.dev`, and `femiadeniran.com`. |
| **ASTRA-36** | P2 | Reproduced: `SPEC.md:174` misdescribed `--trust-server-annotations` | **FIXED** | Corrected `SPEC.md:174` (and `SPEC.md:3`) while preserving line 1 `v1.3.0` wire-spec version header required by `test_f7_spec_md_matches_v1_3_0`. |
| **ASTRA-37** | P2 | Reproduced: `README.md:56` omitted Autonomy Leases; Profile C subtitle drift | **FIXED** | Added Autonomy Leases to `README.md:56` (`Ships now`) and standardized Profile C to `"Single-Node Multi-Tenant Serving"` across `README.md`, `docs/PROFILES.md`, `ROADMAP.md`, `adapters/README.md`, and sites. |
| **ASTRA-38** | P2 | Reproduced: `docs/QUICKSTART.md` §4 referenced `ext_frame` from §3 | **FIXED** | Made `docs/QUICKSTART.md` §4 self-contained by defining `ext_frame` inline. |

---

## 2. Files Changed (`93c878e` + `/home/omen/sites/`)

- **Repository commit `93c878e` (63 files changed, +761 / −383 lines):**
  - **CLI & Packaging:** `crates/cowrie-cli/src/{main.rs,lease_cmd.rs}`, `crates/cowrie-core/Cargo.toml`, `Cargo.toml`, `Cargo.lock`, `harness/cowrie-harness/Cargo.lock`, `pyproject.toml`, `python/cowrie/__init__.py`, `MANIFEST.in`, `CITATION.cff`, `README.pypi.md` *(new)*, `wasm/{package.json,bin/cowrie.mjs,test_wasm.mjs}`.
  - **Receipts:** `receipts/receipt_v1_3_wasm_and_binaries.json` *(new)*, `receipts/RUN-INDEX.{md,json}`, `receipts/receipt_reframe_edge_32k_250k_3090.json`, `receipts/receipt_security_v1_3_summary.json`, `receipts/security/receipt_sec-{01..12}_*.json`.
  - **Docs & Assets:** `README.md`, `RETRACTION.md`, `CHANGELOG.md`, `ROADMAP.md`, `SPEC.md`, `docs/{AUTONOMY-LEASES,PROFILES,QUICKSTART,SECURITY,laws-plain-english}.md`, `docs/CLOUD-LANE-01.md → docs/archive/CLOUD-LANE-01.md`, `docs/USES-DEEP-DIVE.md → docs/archive/USES-DEEP-DIVE.md`, `docs/archive/{README.md,GAINS-AND-USES.md,ai-data-format.md,ai-data-format.html,formal-laws.html,making-cowrie.html}`, `docs/assets/cowrie-banner-{dark,light}.svg`, `adapters/{README.md,cloudflare-workers/README.md}`, `formal/README.md`, `harness/{PHASE1,PHASE2,FINDINGS}.md`, `reports/COWRIE-BOOK.md`, `notebooks/EXP-04-cowrie-kv-connector.ipynb`.
  - **Tests:** `tests/{test_autonomy_leases.py,test_ecosystem_connectors.py,test_packaging_smoke.py,test_security_v1_3_adversarial.py}`.
  - **Local hygiene (outside git):** Moved untracked `/home/omen/cowrie/docs/ECONOMIC-IMPACT-AND-OUTREACH.md` → `/home/omen/Documents/_archive/ECONOMIC-IMPACT-AND-OUTREACH.md`; refreshed untracked local `/home/omen/cowrie/wasm/cowrie_core.wasm` to `v1.3.1` (`373,558 B`).
- **Cloudflare Sites (`/home/omen/sites/`):**
  - `build_workers.py` (dropped legacy `complete.json`/`shani.json`/`wasm.json`, added `wasm-binaries.json`/`b1-multi-engine.json`/`a3-canonical-prefix.json`, pointed `RECEIPT_UPSTREAM` to `v1.3.1`, updated fallback commits to `93c878e`).
  - `omenworks/{index.html,benchmarks.html,estimator.html,log.html,index.md,llms.txt,llms-full.txt,worker.js}`.
  - `femiadeniran/{index.html,log.html,index.md,llms.txt,llms-full.txt,worker.js}`.
  - `mostlyquantized/{index.html,index.md,llms.txt,llms-full.txt,worker.js}`.

---

## 3. Full Verification Matrix Results (Pre-Merge on `93c878e`)

All commands ran with `CARGO_TARGET_DIR=/tmp/astra-cargo-target`:

| Suite | Command | Result |
|---|---|---|
| Rust unit tests | `cargo test --release` | **PASS** (`31/31`, `0.09s`) |
| C-ABI error codes | `make abi-check` | **PASS** (`33/33` `CowrieError` variants match `lib.rs`, `ffi.rs`, `err_codes.json`) |
| Standalone conformance | `make conformance` | **PASS** (`50` golden + `100` fuzz + `12` neg + `14` bitflips + `8` DoS + `99` truncations + HMAC/Ed25519/CWAL/CWZM) |
| Adversarial Security V2 | `python3 tests/test_security_v1_3_adversarial.py` | **PASS** (`12/12` classes, **`205/205` attacks refused** → `SECURITY_DONE`) |
| Autonomy Leases + CLI regressions | `python3 tests/test_autonomy_leases.py` | **PASS** (`8/8`, incl. `test_cli_help_flags_and_unpublished_npx_refusal`) |
| Carbon audit regressions | `python3 tests/test_carbon_audit_regressions.py` | **PASS** (`9/9`, incl. `test_f7_spec_md_matches_v1_3_0`) |
| Evidence bundle offline CLI + C-ABI | `python3 tests/test_evidence_bundle.py` | **PASS** (`7/7`) |
| vLLM KV connector unit suite | `python3 tests/test_vllm_kv_connector_unit.py` | **PASS** (`7/7`) |
| WASM32 build + Node v22 tests | `make wasm` | **PASS** (`373,558 B` raw / `138,410 B` gzip, `150/150` vectors, `20/20` neg/DoS, `14/14` bitflips, Ed25519 PASS) |
| Ecosystem connectors + Workers + LanceDB | `make connectors` | **PASS** (`6/6` adversarial/legacy + `4/4` WASM adversarial + `8/8` ecosystem connectors + LanceDB fallback `-92.63%` + `10/10` CF Workers DO eviction) |
| Differential wire harness | `make adversarial HARNESS_ORACLES=rust,py,wasm` | **PASS** (`753/753` Rust, `706/706` WASM, `603/603` Py, **`0` disagreements**) |
| Packaging smoke & clean-venv install | `WHEEL_DIR=/tmp/astra-release-dist /tmp/pubvenv/bin/python tests/test_packaging_smoke.py` | **PASS** (`twine check` PASSED; sdist `74` files; wheel `METADATA` verified; clean venv CLI `--help` + roundtrip PASS) |
| Live PyPI install smoke test | `pip install --no-cache-dir cowrie-ai==1.3.1` in `/tmp/verify-pypi-131` | **PASS** (`cowrie.__version__ == "1.3.1"`, `encode_json`/`verify_frame`/`decode_to_json`, `cowrie --version`, `--help`, `lease --help`, `lease issue --help`, `verify-bundle --help`, `mcp-proxy --help` exit `0`; `mcp-config --bin npx` refused non-zero) |

---

## 4. Published Artifact Hashes (`v1.3.1` @ `93c878e`)

| Artifact | Size (Bytes) | SHA-256 | Published Location |
|---|---:|---|---|
| `cowrie_ai-1.3.1-py3-none-manylinux_2_39_x86_64.whl` | `1,269,441` | `cea8ad90c56dfac5b62b14179423c2c8717c14e2ca23a5bdbc4263dce8cd4afa` | PyPI `cowrie-ai==1.3.1` & GitHub Release `v1.3.1` |
| `cowrie_ai-1.3.1.tar.gz` | `363,819` | `f991c45a3fb5b563247ccd8f00af763181a42f51ecbbdda9e547ace75db75c59` | PyPI `cowrie-ai==1.3.1` & GitHub Release `v1.3.1` |
| `cowrie_core.wasm` (stripped wasm32 release) | `373,558` (`138,410` gz) | `791c38e8c24e5ad9c4fdb7f4973b101c799c31159305018d2b57c3b5762d050a` | Recorded in `receipts/receipt_v1_3_wasm_and_binaries.json` |
| `libcowrie_core.so` (bundled in wheel) | `1,128,136` | `3734c5f956beb45b0b98ef5d33e7f9f31db1ec0cf3ad834a2f202fce406d4667` | Recorded in `receipts/receipt_v1_3_wasm_and_binaries.json` |
| `cowrie` CLI binary (bundled in wheel) | `1,540,912` | `56a0e051047a8b483cf9346e23bcb437b9689ea8d19e145c4ad1c6d8db0d43c7` | Recorded in `receipts/receipt_v1_3_wasm_and_binaries.json` |
| `site-omenworks` (`worker.js`) | `128,540` | `96a8062196d065c744c2efdc136f9fdcea8261b38cff4b4b052c6283e3627521` | Cloudflare deployment `78deb8fcf5924182853553c675c73d66` |
| `site-femiadeniran` (`worker.js`) | `72,630` | `f646087f376c92d12383d1b4d8f65d2fa73fc27d2542e7cfc7ef12175c5299b2` | Cloudflare deployment `18d5664deef042e5a71c4c7f513dd54a` |
| `site-mostlyquantized` (`worker.js`) | `48,918` | `47fd72c31c76c88d0fd72472e544e638057cb67630cfd20b5138498772ed8991` | Cloudflare deployment `14ff9c2b90e245638ae88c6472492e08` |

---

## 5. Live Verification Output

### 5.1 Cloudflare Workers & All 16 Public Endpoints
All three Workers deployed via Cloudflare MCP (`account_id: 359669fe30b31d7d108e9708ce34b00c`) with pre-upload SHA-256 verification and preserved settings (`compatibility_date: "2026-11-28"`, `usage_model: "standard"`, `bindings: []`) and all 6 Custom Domain bindings (`omenworks.dev`, `www.omenworks.dev`, `femiadeniran.com`, `www.femiadeniran.com`, `mostlyquantized.com`, `www.mostlyquantized.com`).

- **All 16 pages (`200 OK`, byte-exact match to local builds modulo Cloudflare's 367 B analytics beacon on `omenworks.dev` & `mostlyquantized.com` HTML):**
  - `1.3.1` present on all 16 endpoints (`omenworks.dev/`: 31 hits; `/benchmarks`: 11; `/estimator`: 6; `/log`: 1; `/index.md`: 8; `/llms.txt`: 13; `/llms-full.txt`: 21; `femiadeniran.com/`: 14; `/log`: 1; `/index.md`: 5; `/llms.txt`: 6; `/llms-full.txt`: 11; `mostlyquantized.com/`: 6; `/index.md`: 5; `/llms.txt`: 5; `/llms-full.txt`: 10).
  - **Zero** matches on any page for: `\bBend\b`, `60 mutants/false/rejected`, `$48,276`, `0.59 ms`, `1.74 µs`, `115.7`, `19.8×`, `16/16`, `0 hijacks`, `3.27x`, `13 us`, `41,660.8x`, `/home/omen`, `bendweb`, `worktrees/eureka`, `BEND_CUDA`, `mcp_wire_firewall`, `deterministic isolation`.
- **All 12 active `/receipts/*.json` endpoints (`200 OK`, valid JSON, zero leaked paths or legacy strings):**
  - `run-index.json` (`53,675 B`): entry `[1]` = `FAIL_THRESHOLD_1.36x_VS_1.35x (32/32 PARITY PASS)`; entry `[53]` = `FAIL_PARITY_GATE (overrides raw script label PASS_WITH_AWQ_NONDET_CAVEAT due to parity_v4=0/64)`.
  - `security.json` (`3,135 B`): `version=1.3.1`, `205/205`.
  - `wasm-binaries.json` (`1,919 B`): `version=1.3.1`, `135.2 KiB` gzip, `0.98 ms` cold, `1.91 µs` verify.
  - `lean.json`, `formal.json`, `a2-split.json`, `a3-canonical-prefix.json`, `b1-multi-engine.json`, `cloud-big-moe.json`, `edge-32k-250k.json`, `b2-80task.json`, `b2.json`: all `200 OK`, `bad=[]`.
- **Removed legacy receipt routes (all verified `404`):**
  - `https://omenworks.dev/receipts/complete.json` → `404`
  - `https://omenworks.dev/receipts/shani.json` → `404`
  - `https://omenworks.dev/receipts/wasm.json` → `404`
- **Redirects (`301`) & Live GitHub Logs (`200`):**
  - `www.omenworks.dev/` → `https://omenworks.dev/` (`301`)
  - `www.femiadeniran.com/` → `https://femiadeniran.com/` (`301`)
  - `www.mostlyquantized.com/` → `https://mostlyquantized.com/` (`301`)
  - `femiadeniran.com/dataformats` → `https://omenworks.dev/` (`301`)
  - `/api/github-log` on `omenworks.dev` and `femiadeniran.com`: `source=github-live`, top commit `93c878e` (`2026-12-01`).

### 5.2 GitHub & PyPI Live Verification
- **GitHub Release `v1.3.1`:** `https://github.com/Neumenon/cowrie/releases/tag/v1.3.1` (`latest`, attached wheel + sdist + `SHA256SUMS.txt`).
- **GitHub Release `v1.3.0`:** `https://github.com/Neumenon/cowrie/releases/tag/v1.3.0` (title & notes updated to superseded; tag `v1.3.0` untouched).
- **GitHub Repo About:** `description` updated, `homepageUrl: https://omenworks.dev/`, 10 topics (`ai`, `ed25519`, `kv-cache`, `lean4`, `mcp`, `merkle`, `rust`, `security`, `vllm`, `wasm`).
- **PyPI `cowrie-ai==1.3.1`:** `https://pypi.org/project/cowrie-ai/1.3.1/` (`2` files, `author_email: Femi Adeniran <hello@omenworks.dev>`, clean venv `pip install --no-cache-dir cowrie-ai==1.3.1` + CLI/Python smoke tests PASS).

---

## 6. Still Blocked (External Credentials / Platform API Limits)

All four remaining actions were attempted directly and are honestly marked **`BLOCKED`**:

| Action | Target | Exact Error / Blocker | Required Maintainer Action |
|---|---|---|---|
| **PyPI yank `cowrie-ai==1.3.0`** | `cowrie-ai` `1.3.0` (`yanked: False`) | PyPI Warehouse provides **no programmatic API or CLI endpoint** to yank a release with an upload API token (`~/.pypirc` only authorizes `upload.pypi.org/legacy/`). Yanking requires interactive browser session login + 2FA. | Log in at `https://pypi.org/manage/project/cowrie-ai/releases/` → `1.3.0` → Options → Yank with reason `"superseded by 1.3.1"`. |
| **PyPI yank legacy `cowrie-py`** | `cowrie-py` (`2.1.1`, `2.1.0`, `2.0.0`, `0.1.1`, `0.1.0`; `yanked: False`) | Same PyPI Warehouse limitation (no API-token yank endpoint; requires browser session + 2FA). | Log in at `https://pypi.org/manage/project/cowrie-py/releases/` and yank legacy releases citing `"Legacy pre-v1.3 package; superseded by cowrie-ai>=1.3.1"`. |
| **npm deprecate legacy `cowrie-codec`** | `cowrie-codec@2.0.0` (verified live via `npm view`) | Missing npm auth token: `npm whoami` returned `E401 Unauthorized - GET https://registry.npmjs.org/-/whoami`; `npm deprecate` failed `E404 PUT https://registry.npmjs.org/cowrie-codec` (unauthenticated write). | Authenticate with `npm login` (or set `NPM_TOKEN` with package-write scope) and run `npm deprecate cowrie-codec@2.0.0 "Deprecated: superseded by Cowrie v1.3.1 (https://github.com/Neumenon/cowrie; pip install cowrie-ai==1.3.1)"`. |
| **crates.io yank legacy `cowrie-rs`** | `cowrie-rs` (`2.0.0`, `0.1.1`, `0.1.0`; `yanked: False`) | Missing crates.io token: `~/.cargo/credentials*` does not exist and `CARGO_REGISTRY_TOKEN` is unset (`error: no token found, please run 'cargo login' or use environment variable CARGO_REGISTRY_TOKEN`). | Run `cargo login` (or export `CARGO_REGISTRY_TOKEN`) and run `cargo yank --version 2.0.0 cowrie-rs` (and `0.1.1`, `0.1.0` if desired). |

---

**CARBON FIX BLOCKED**
