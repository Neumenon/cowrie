# Cowrie Quickstart (`v1.3.0`)

Install Cowrie (`cowrie-ai`) and verify the bundled native Rust core (`libcowrie_core`), `cowrie` CLI, Capability V2 signing, S3 capsules, Profile E/C presets, and vLLM plugin hook in under 60 seconds.

---

## 1. Install

```bash
# Target PyPI package (pending v1.3.0 publish; until live, build from source via `make wheel` or install a release wheel):
pip install cowrie-ai
# Or from a built release wheel:
pip install dist/cowrie_ai-1.3.0-*.whl
```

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

See [`docs/SECURITY.md`](SECURITY.md) for exact guarantees and non-guarantees, and [`docs/PROFILES.md`](PROFILES.md) for Edge (`Profile E`) vs Cloud (`Profile C`) vLLM configuration.
