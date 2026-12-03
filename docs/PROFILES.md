# Cowrie Deployment Profiles (`Profile E` vs `Profile C`, `v1.3.1`)

Empirical benchmarking across `32K–250K` contexts, dense and MoE models (`8B` to `110.5B`), and local `btrfs` vs cloud `overlayfs`/`/dev/shm` filesystems showed that **edge workstations** and **single-node multi-tenant cloud servers** have opposite I/O, caching, and latency regimes.

Cowrie `v1.3.1` (`pip install cowrie-ai==1.3.1`; [GitHub Release `v1.3.1`](https://github.com/OmenWorks/cowrie/releases/tag/v1.3.1)) ships one shared canonical core (`COWR`, `0x80` taint, Capability V2, Autonomy Leases `COWRIE_LEASE_V1`, fail-closed `verify_hash=True`, `A2-Split`, `S3` capsules) with two explicit deployment presets in `cowrie.profiles`: **Profile E (Edge)** and **Profile C (Cloud)**.

- **`A2-Split` (both profiles):** `98.2%–100.0%` syntactic KV hit (`85.1%–99.1%` with volatile `request_ts` trailer split) across 5 models, `0 B` KV written, `0` extra turns ([`receipt_exp_b2_a2_multi_engine.json`](../receipts/receipt_exp_b2_a2_multi_engine.json), [`receipt_exp_a3_canonical_prefix.json`](../receipts/receipt_exp_a3_canonical_prefix.json)).
- **Profile E StatePages (`32K–250K`, RTX 3090 `llama.cpp`):** `12.1× → 59.0×` cold E2E-64, `73×` warm (`100%` parity).
- **Profile C StatePages (`32K`, Blackwell `vLLM 0.34.0` V4, `/dev/shm`):** 70B dense `5.91×` E2E (`64/64`), `GLM-4.5-Air` `3.30×` (`3/3` QA; `46/64` AWQ nondet, native `1/64`), `Mixtral` `3.15×` (`64/64`), `Qwen3.5-35B-A3B` `1.30×` at 32K and **fail-closed** (`MambaSpec`).

---

## Profile Comparison

| Setting / Gate | Profile E (`edge`) — Local Workstation | Profile C (`cloud`) — Single-Node Multi-Tenant Serving |
|---|---|---|
| **Security verification (`verify_hash`)** | **Always ON** (cannot be disabled) | **Always ON** (cannot be disabled) |
| **Capability tokens** | `COWRIE_CAP_V2` + durable `CWNL0002` nonce ledger | `COWRIE_CAP_V2` + `StatelessChallengeVerifier` (or Durable Object / durable ledger) |
| **StatePage write durability (`COWRIE_STATEPAGE_DURABLE`)** | `1` (`fsync` file + dir on local `btrfs`/`ext4`) | `0` (atomic rename without `fsync`; for `/dev/shm` restart/swap or dedicated local NVMe) |
| **StatePage min context gate (`COWRIE_MIN_CTX_TOKENS`)** | `4096` | **`32768`** (`65536` recommended for dense 8B) — gated **OFF** below threshold |
| **`overlayfs` gate (`COWRIE_REFUSE_OVERLAYFS`)** | `0` (local NVMe `btrfs`/`ext4` recommended) | **`1`** — StatePage hard-gated **OFF** on `overlayfs` |
| **vLLM V4 native layout (`COWRIE_BACKEND_NATIVE_V4`)** | `1` | `1` |
| **Hybrid `MambaSpec` in vLLM** | **Fail-closed** | **Fail-closed** |
| **Fast write path (`COWRIE_FAST_WRITE_PATH`)** | `1` | `1` |
| **`B2-b` MCP virtualization (`COWRIE_VIRTUALIZE_BYTES`)** | `16384` (grammar-gated / local loops) | `0` (OFF on cached cloud APIs to preserve prompt-cache prefix hits) |
| **`A2-Split` canonical prefix/tail** | Enabled (`0x80` taint preserved) | Enabled (`0x80` taint preserved) |
| **`S3` semantic capsules** | Enabled (`0x80` taint preserved) | Enabled (`0x80` taint preserved) |
| **Max Capability V2 TTL (`COWRIE_MAX_CAP_TTL_SECS`)** | `300` s | `300` s |

---

## Environment Variables

### Profile E (Edge / Local Workstation)
```bash
export COWRIE_PROFILE=edge
export COWRIE_VERIFY_HASH=1
export COWRIE_FAST_WRITE_PATH=1
export COWRIE_BACKEND_NATIVE_V4=1
export COWRIE_STATEPAGE_DURABLE=1
export COWRIE_MIN_CTX_TOKENS=4096
export COWRIE_REFUSE_OVERLAYFS=0
export COWRIE_VIRTUALIZE_BYTES=16384
export COWRIE_MAX_CAP_TTL_SECS=300
```

### Profile C (Cloud / Single-Node Multi-Tenant Serving)
```bash
export COWRIE_PROFILE=cloud
export COWRIE_VERIFY_HASH=1
export COWRIE_FAST_WRITE_PATH=1
export COWRIE_BACKEND_NATIVE_V4=1
export COWRIE_STATEPAGE_DURABLE=0
export COWRIE_MIN_CTX_TOKENS=32768        # Use 65536 for dense 8B models
export COWRIE_REFUSE_OVERLAYFS=1
export COWRIE_VIRTUALIZE_BYTES=0
export COWRIE_MAX_CAP_TTL_SECS=300
```

---

## Python API Usage

```python
import cowrie

# Inspect built-in immutable presets
edge = cowrie.get_profile("edge")    # cowrie.PROFILE_E
cloud = cowrie.get_profile("cloud")  # cowrie.PROFILE_C

# Check StatePage admission before allocating or loading
admitted, reason = cowrie.check_statepage_admission(
    cloud,
    storage_dir="/dev/shm/cowrie_kv",
    ctx_tokens=65536,
)
assert admitted, reason

# Cloud refuses overlayfs and short contexts automatically
ok_ovl, reason_ovl = cowrie.check_statepage_admission(
    cloud, storage_dir="/tmp", ctx_tokens=65536, fstype="overlay"
)
assert not ok_ovl and reason_ovl == "overlayfs_gated_off"

# Populate env defaults cleanly (COWRIE_VERIFY_HASH is always forced to "1")
cowrie.apply_profile_env("cloud")
```

---

## vLLM Usage with Profiles

```bash
# Cloud serving (>=32K pure-attention KV StatePages on /dev/shm or dedicated NVMe, never overlayfs;
# hybrid MambaSpec models such as Qwen3.5-35B-A3B fail closed per RETRACTION.md & receipts/RUN-INDEX.md)
COWRIE_PROFILE=cloud \
vllm serve casperhansen/llama-3.3-70b-instruct-awq \
  --enable-prefix-caching \
  --kv-transfer-config '{"kv_connector":"CowrieKVConnectorV1","kv_role":"kv_both","kv_connector_extra_config":{"cowrie_state_dir":"/dev/shm/cowrie_kv"}}'
```

See [`docs/SECURITY.md`](SECURITY.md) for security invariants, [`docs/AUTONOMY-LEASES.md`](AUTONOMY-LEASES.md) for tiered agent leases (`T0`/`T1`/`T2`), and [`receipts/RUN-INDEX.md`](../receipts/RUN-INDEX.md) for the empirical breakeven curves behind these defaults.
