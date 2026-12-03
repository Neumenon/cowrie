# Cowrie Quickstart (`v1.3.1`)

Install Cowrie (`cowrie-ai`) and verify the bundled native Rust core (`libcowrie_core`), `cowrie` CLI, Capability V2 signing, S3 capsules, Profile E/C presets, and vLLM plugin hook in under 60 seconds.

---

## 1. Install

**`cowrie-ai==1.3.1` is published on PyPI** (Apache-2.0, sdist + `manylinux_2_39_x86_64` wheel) and on [GitHub Releases (`v1.3.1`)](https://github.com/OmenWorks/cowrie/releases/tag/v1.3.1):

```bash
pip install cowrie-ai==1.3.1
```

> **Platform & registry note:** Linux `x86_64` hosts with glibc `>= 2.39` receive the prebuilt `manylinux_2_39_x86_64` wheel. Older Linux distributions (`glibc < 2.39`), `aarch64`, macOS, and Windows install automatically from the sdist (requires Rust `cargo`; compiles offline in `<10 s` with zero external crates). npm `cowrie-ai` and crates.io `cowrie-core`/`cowrie-cli` are **not published** — build those targets from source (`make wasm` / `cargo build --release`). Do not install bare `cowrie` (unrelated SSH/Telnet honeypot) or retired legacy codec packages (`Neumenon/cowrie-legacy`).

Verify installation:
```bash
cowrie --version
cowrie --help
python3 -c "import cowrie; print(cowrie.__version__)"
```

Verify the vLLM `vllm.general_plugins` entry point is registered:
```bash
python3 -c "import importlib.metadata as m; print([ep for ep in m.entry_points(group='vllm.general_plugins') if 'cowrie' in ep.name])"
```

---

## 2. Canonical `COWR` Encode / Verify / Decode Roundtrip

```python
import cowrie

doc = {"b": 2, "a": [10, 20, 30], "note": "canonical"}
frame_1 = cowrie.encode_json(doc, authority=cowrie.AUTH_VERIFIED_TOOL)
frame_2 = cowrie.encode_json({"note": "canonical", "a": [10, 20, 30], "b": 2}, authority=cowrie.AUTH_VERIFIED_TOOL)

assert frame_1 == frame_2  # Bit-identical regardless of JSON key order
meta = cowrie.verify_frame(frame_1)
print("CID:", meta["cid"].hex(), "tainted:", cowrie.is_tainted(meta["authority"]))
print("JSON:", cowrie.decode_to_json(frame_1))
print("R2-Compact:\n", cowrie.project_r2_compact(frame_1))
```

---

## 3. Taint-Preserving `S3` Capsules & `A2-Split`

```python
import cowrie

# Untrusted external source (<16 KB)
ext_frame = cowrie.encode_json({"snippet": "external web note"}, authority=cowrie.AUTH_UNTRUSTED_EXT)

# S3 semantic capsule inherits sticky 0x80 taint even if caller requests SYS_POLICY
capsule = cowrie.encode_s3_capsule(
    {"facts": ["fact-1", "fact-2"]},
    source_frames=[ext_frame],
    authority=cowrie.AUTH_SYS_POLICY,
    source_model="Qwen3.5-9B",
)
decoded = cowrie.decode_s3_capsule(capsule)
assert decoded["tainted"] is True
assert decoded["_meta"]["cowrie"]["tainted"] is True

# A2-Split canonicalization also preserves 0x80 taint & Mealy framing
split = cowrie.canonicalize_a2_split(ext_frame)
assert split["tainted"] is True
```

---

## 4. Capability Tokens V2 (`COWRIE_CAP_V2`)

```python
import os, time, cowrie

seed = os.urandom(32)
pubkey = cowrie.ed25519_pubkey(seed)
ext_frame = cowrie.encode_json({"snippet": "external web note"}, authority=cowrie.AUTH_UNTRUSTED_EXT)
tainted_cid = cowrie.verify_frame(ext_frame)["cid"]
now = int(time.time())

# Mint a single-use Capability V2 token bound to tool, canonical args, destination, session, and short TTL
tok = cowrie.sign_capability_v2(
    seed, tainted_cid, "shell_exec", "run_shell",
    {"cmd": "echo status"}, "local-mcp", "sess-1", now, now + 120,
)

# Verify once and consume nonce durably across restarts
with cowrie.DurableNonceLedger("/tmp/cowrie_demo.nonces") as ledger:
    assert cowrie.verify_capability_v2(
        pubkey, tok,
        expected_target_cid_34=tainted_cid,
        expected_action="shell_exec",
        expected_tool_name="run_shell",
        expected_args={"cmd": "echo status"},
        expected_destination="local-mcp",
        expected_session_id="sess-1",
        now_unix=now + 1,
    )
    ledger.consume(bytes.fromhex(tok["nonce"]), tok["expiry"])
```

For stateless paths without persistent replay storage, use `cowrie.StatelessChallengeVerifier`:
```python
verifier = cowrie.StatelessChallengeVerifier(os.urandom(32))
chal = verifier.issue_challenge("run_shell", {"cmd": "echo status"}, "https://api.internal", "sess-1", now_unix=now)
```

---

## 5. Wrap an MCP Server (`cowrie mcp-proxy`)

```bash
cowrie keygen --out-seed-file ~/.cowrie_owner.seed   # 0600 keypair
PUBKEY=$(cowrie ed25519-pubkey --seed-file ~/.cowrie_owner.seed)

cowrie mcp-proxy \
  --owner-pubkey "$PUBKEY" \
  --session-id "dev-session" \
  --destination "local-mcp" \
  --nonce-ledger ~/.cowrie_nonces.cwnl \
  --audit-wal ~/.cowrie_audit.cwwal \
  --virtualize \
  -- npx -y @modelcontextprotocol/server-filesystem .
```

---

## 6. Autonomy Leases (`COWRIE_LEASE_V1`) & Offline Audit

For bounded multi-step autonomy without per-call approval modals, issue a tiered **T0/T1/T2** lease (single-use or long lease with durable budgets, checkpoint digest, and content-addressed rollback):

```bash
cowrie lease issue --help
cowrie lease digest --help
cowrie lease rollback --help
cowrie verify-bundle --help
```

See [`docs/AUTONOMY-LEASES.md`](AUTONOMY-LEASES.md) for worked T1/T2 lease examples, [`docs/SECURITY.md`](SECURITY.md) for exact guarantees and non-guarantees, and [`docs/PROFILES.md`](PROFILES.md) for Edge (`Profile E`) vs Cloud (`Profile C`) vLLM configuration.
