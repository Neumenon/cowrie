# Carbon — Autonomy Leases (`COWRIE_LEASE_V1`)

Humans want autonomous agents, not a per-call approval modal. Cowrie Autonomy Leases implement **bounded autonomy with checkpoints**: a cryptographically signed lease granted once (single action) or for a bounded work window, enforced locally with zero per-call network calls, strict risk tiers, atomic budgets, content-addressed reversibility, and a compact human digest at every checkpoint.

---

## 1. Risk Tier Model

| Tier | Name | Scope | Lease Required? | Taint Behavior | Reversibility |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **T0** | **Observe** | Local reads, search, directory inspection (`read_file`, `grep`, `list_dir`, `policy.allow_readonly`). Secret paths are **always blocked** (`ERR_SECRET_PATH_BLOCKED`). | **No** (always allowed) | Untrusted external reads record `0x80` taint and increment `tainted_reads_since_issue`. | Read-only (no mutation). |
| **T1** | **Reversible workspace writes** | File writes/edits/creates inside a **host-pinned canonical `workspace_root`**. Never secret paths. Never executable/config surfaces (`build.rs`, `Makefile`, `*.mk`, `.git/hooks/**`, `.git/config`, `.mcp.json`, `.claude/**`, `setup.py`, `Cargo.toml`, `.cargo/config*`). | **Yes** (`T1` or `high_risk` `T2` lease) | Bound to `taint_root_at_issue`. New tainted reads during the lease do **not** invalidate T1 writes; they increment `tainted_reads_since_issue` and appear in the checkpoint digest. | Every T1 write under `max_snapshot_bytes` produces a content-addressed pre-image + post-image snapshot (`0x12 0x20 \|\| SHA-256`). Files above the cap are non-reversible and automatically escalate to **T2**. |
| **T2** | **Irreversible or external** | Shell execution (`shell_exec`), network egress (`net_exfil`), credential reads (`cred_read`), deletes/writes outside workspace, executable/config surfaces, publishing (`publish`), payments (`payment`), and non-reversible writes above `max_snapshot_bytes`. | **Default deny.** Never auto-covered by a T1 lease. Covered only by a **`high_risk` T2 lease** (explicit `high_risk` flag, TTL ≤ 300 s, named actions/tools, separate signature) or a fresh per-call `COWRIE_CAP_V2` approval. | **Strict:** any new tainted read after `taint_root_at_issue` immediately invalidates T2 execution under the lease and forces a fresh approval or renewed lease binding the new `session_taint_root`. | Non-reversible (blocked from workspace rollback). |

---

## 2. Token Layout (`COWRIE_LEASE_V1`)

A lease token is signed with RFC 8032 Ed25519 by the control-plane/owner key (`--lease-pubkey`). All fields are encoded in a deterministic, **length-prefixed, domain-separated binary preimage** so no two distinct field tuples can collide.

### 2.1 Primary Preimage (`COWRIE_LEASE_V1\0`)

```text
preimage =
  "COWRIE_LEASE_V1\0"                          (16 bytes, domain tag)
  || len_u32_le(lease_id)        || lease_id_utf8
  || len_u32_le(subject)         || subject_utf8          (session_id)
  || len_u32_le(workspace_root)  || workspace_root_utf8   (absolute, canonical, non-"/")
  || tier_u8                                              (0=T0, 1=T1, 2=T2)
  || flags_u32_le                                         (bit0=single_use, bit1=long_lease, bit2=high_risk)
  || taint_root_at_issue                                  (32 bytes: SHA-256("COWRIE_TAINT_SET_V1\0" || sorted_cids))
  || max_actions_u64_le                                   (8 bytes)
  || max_bytes_written_u64_le                             (8 bytes)
  || max_external_calls_u64_le                            (8 bytes)
  || max_spend_units_u64_le                               (8 bytes)
  || issued_at_u64_le                                     (8 bytes, Unix seconds)
  || expires_at_u64_le                                    (8 bytes, Unix seconds)
  || checkpoint_every_s_u64_le                            (8 bytes)
  || nonce                                                (16 bytes, non-zero)
  || count_u32_le(allowed_actions)    || [ len_u32_le(a) || a_utf8 ... ]
  || count_u32_le(allowed_tool_globs) || [ len_u32_le(g) || g_utf8 ... ]
  || count_u32_le(denied_path_globs)  || [ len_u32_le(d) || d_utf8 ... ]
```

### 2.2 Separate High-Risk Co-Signature (`COWRIE_LEASE_V1_HIGH_RISK\0`)

When `tier == T2`, the `high_risk` flag (`0x04`) **must** be set and the token **must** carry a second Ed25519 signature (`high_risk_signature`) over:

```text
high_risk_preimage =
  "COWRIE_LEASE_V1_HIGH_RISK\0"   (26 bytes)
  || SHA-256(preimage)            (32 bytes)
```

When `--high-risk-pubkey <hex>` is configured (or `issue_rules.require_separate_high_risk_key: true`), `high_risk_signature` must verify under that distinct co-signer key (dual-key separation of duties). Non-`high_risk` leases must have `high_risk_signature: null`.

### 2.3 Validation Invariants

- **Mode flags:** `single_use` (`0x01`) and `long_lease` (`0x02`) are mutually exclusive; exactly one must be set. Unknown flag bits are rejected.
- **Single-use rule:** `single_use` requires `max_actions == 1` and burns immediately after 1 authorized action.
- **Hard TTL caps:** `expires_at > issued_at`; `expires_at - issued_at <= 28,800 s` (8 hours) for T0/T1; `expires_at - issued_at <= 300 s` (5 minutes) for `high_risk` T2. Policy can tighten caps, never exceed them.
- **Clock skew:** `issued_at <= now + 30 s` and `now <= expires_at`.
- **Named T2 scope:** `high_risk` T2 leases forbid wildcard actions (`"*"`) and bare wildcard tool globs (`"*"`, `"**"`). T1 leases forbid T2-only actions (`shell_exec`, `net_exfil`, `cred_read`, `publish`, `payment`) in `allowed_actions`.
- **Replay defense:** Each lease activation consumes its 16-byte `nonce` in the durable `CWNL0002` `NonceLedger` (or in `StatelessLeaseChallengeVerifier` via monotonic-epoch HMAC challenges under `COWRIE_LEASE_CHAL_V1\0`).

### 2.4 JSON Wire Format (`lease.json`)

```json
{
  "version": "COWRIE_LEASE_V1",
  "lease_id": "lease-refactor-01",
  "subject": "sess-refactor-42",
  "workspace_root": "/home/dev/repo",
  "tier": "T1",
  "allowed_actions": ["fs_write"],
  "allowed_tool_globs": ["write_file", "edit_*"],
  "denied_path_globs": ["secrets/**", "deploy/prod/**"],
  "taint_root_at_issue": "<64-hex>",
  "max_actions": 50,
  "max_bytes_written": 1048576,
  "max_external_calls": 0,
  "max_spend_units": 0,
  "issued_at": 1796070000,
  "expires_at": 1796084400,
  "checkpoint_every_s": 900,
  "nonce": "<32-hex>",
  "flags": ["long_lease"],
  "signature": "<128-hex>",
  "high_risk_signature": null
}
```

---

## 3. Lease Lifecycle State Machine

```text
                       cowrie lease issue
                              │
                              ▼
                         [ ISSUED ]
                              │
     verify sig(s), subject, TTL, canonical workspace_root,
     not revoked, nonce unused -> consume nonce in CWNL0002
                              │
              ┌───────────────┴───────────────┐
              │ failure                       │ success
              ▼                               ▼
       [ DENY_DEFAULT ]                  [ ACTIVE ] ◄──── renewal (new nonce,
        (T0 only; all                   /    │    \       file hot-reload or
         T1/T2 -> -32025)              /     │     \      cowrie/lease_renew)
                                      /      │      \
                    single_use 1st   /  budget hit   \  now > expires_at
                    action executed /   or revoked    \
                                   ▼         ▼         ▼
                              [ BURNED ] [ STOPPED ] [ EXPIRED ]
                                   \         │         /
                                    └────────┴────────┘
                                             │
                             all further T1/T2 calls -> -32025;
                             nonce stays burned in CWNL0002 (no replay);
                             digest & rollback remain readable offline
```

### Local Enforcement Flow (`cowrie mcp-proxy`)

1. **Startup:** Verify `--lease <lease.json>` once against `--lease-pubkey <hex>` (and optional `--high-risk-pubkey`), pin `workspace_root` on the host, open the host-side `--lease-state-dir` (refused if inside `workspace_root`), check revocations, consume `nonce` in `CWNL0002`, and log `lease_activated` (with `lease_id`) to `.cwwal`.
2. **Per call (zero network):**
   - Check if `<lease.json>` changed on disk (hot-reload renewal) or if request is `cowrie/lease_renew`.
   - Enforce `_cowrie_parents` hard-disable and secret-path blocking unconditionally.
   - Classify `(action, base_tier, is_external)`. If **T0**, allow immediately.
   - Check local `revocations.json` (`O_NOFOLLOW`, fail-closed on corrupt/world-writable file), wall-clock expiry, and `burned` bit.
   - For `fs_write`/`fs_delete`, resolve every target path strictly against the **host-pinned** `workspace_root` (never the child's CWD!), rejecting `..` traversal, absolute escapes, existing and dangling symlink escapes, secret paths, and `denied_path_globs`; escalate executable/config surfaces and writes/files exceeding `max_snapshot_bytes` to **T2**.
   - Verify `effective_tier <= lease.tier`, `high_risk` + zero new taint for T2, `allowed_actions`, and `allowed_tool_globs`.
   - Check all four budgets (`max_actions`, `max_bytes_written`, `max_external_calls`, `max_spend_units`) atomically.
   - Snapshot pre-image(s) into content-addressed `<state-dir>/blobs/<sha256>` (`0600`), durably decrement counters in `<state-dir>/leases/<lease_id>.state.json` (atomic tmp + rename + fsync), and append `lease_action` (with `lease_id`) to `.cwwal`.
   - On response, snapshot post-image(s), reconcile actual bytes written, and append `lease_action_complete` (with `lease_id`) to `.cwwal`.
3. **Observe mode:** `cowrie mcp-proxy --mode observe` continues to work without a lease, logging `[cowrie][observe] WOULD BLOCK ...` instead of refusing calls.

---

## 4. Policy Schema (`--policy` JSON `leases` Section)

The `leases` object inside `--policy <policy.json>` is small, explicit, and backward-compatible with v1.3 policies:

```json
{
  "allow_readonly": ["read_file", "grep", "list_dir"],
  "trusted_sources": ["read_file"],
  "untrusted_sources": ["web_search", "fetch_url"],
  "allow_secret_paths": [],
  "privileged": {
    "deploy_prod": "publish",
    "charge_card": "payment"
  },
  "leases": {
    "require_lease": true,
    "allow_high_risk": false,
    "max_tier": "T1",
    "default_t1_ttl_s": 3600,
    "max_t1_ttl_s": 28800,
    "default_t2_ttl_s": 120,
    "max_t2_ttl_s": 300,
    "default_checkpoint_every_s": 900,
    "max_snapshot_bytes": 10485760,
    "allowed_workspace_roots": ["/home/dev/repo"],
    "allowed_path_globs": ["src/**", "tests/**", "docs/**"],
    "denied_path_globs": ["secrets/**", "deploy/prod/**"],
    "issue_rules": {
      "max_actions_ceiling": 200,
      "max_bytes_written_ceiling": 10485760,
      "max_external_calls_ceiling": 10,
      "max_spend_units_ceiling": 0,
      "require_separate_high_risk_key": true
    }
  }
}
```

When a `"leases"` section is present, `require_lease` defaults to `true`, `allow_high_risk` defaults to `false`, and `max_tier` defaults to `"T1"` (fail closed). Ceilings are enforced both by `cowrie lease issue --policy` and by `cowrie mcp-proxy --policy`.

---

## 5. Checkpoint Digest

```bash
cowrie lease digest --lease <lease-id> --since <seq> [--state-dir <dir>]
```

Emits a compact JSON summary (`COWRIE_LEASE_DIGEST_V1`) for human review at checkpoints — never raw logs:

```json
{
  "actions_remaining": 47,
  "budget_burn": {
    "actions_used": 3,
    "bytes_written": 1842,
    "external_calls_used": 0,
    "max_actions": 50,
    "max_bytes_written": 1048576,
    "max_external_calls": 0,
    "max_spend_units": 0,
    "spend_units_used": 0
  },
  "checkpoint_at": 1796070900,
  "current_taint_root": "<64-hex>",
  "digest_cid": "<68-hex 34-byte multihash CID over canonical COWR frame of digest>",
  "external_calls": [],
  "files_changed": [
    {
      "bytes": 620,
      "cid": "<68-hex post_image_cid>",
      "path": "src/auth.rs",
      "post_image_cid": "<68-hex>",
      "pre_image_cid": "<68-hex>",
      "reversible": true,
      "rolled_back": false,
      "seq": 1,
      "snapshot_id": "snap-1-a1b2c3d4"
    }
  ],
  "flagged_actions": [
    {
      "action": "fs_write",
      "after_seq": 2,
      "detail": "executable/config surface 'build.rs' requires T2 high_risk approval, refused under T1",
      "reason": "t2_surface_refused_under_t1",
      "tool": "write_file",
      "ts": 1796070412
    }
  ],
  "lease_id": "lease-refactor-01",
  "since_seq": 0,
  "subject": "sess-refactor-42",
  "taint_root_at_issue": "<64-hex>",
  "tainted_reads_since_checkpoint": 2,
  "tainted_reads_total": 2,
  "through_seq": 3,
  "tier": "T1",
  "version": "COWRIE_LEASE_DIGEST_V1",
  "workspace_root": "/home/dev/repo"
}
```

`digest_cid` is the deterministic 34-byte multihash CID (`0x12 0x20 || SHA-256`) of the canonical `COWR` frame encoding the digest body (without `digest_cid`), suitable for anchoring into audit trails or signing checkpoint approvals.

---

## 6. Reversibility & Rollback

```bash
cowrie lease rollback --lease <lease-id> --to <seq> [--state-dir <dir>]
```

- Every T1 write records a content-addressed `pre_image_cid` (or `existed_before: false` for new files) and `post_image_cid` stored under `<state-dir>/blobs/<sha256>` (outside `workspace_root`, `0600` permissions).
- Rollback `--to <seq>` walks every non-reverted action with `action.seq > seq` in **reverse order**:
  1. Pre-flight verifies all target paths remain inside the host-pinned `workspace_root` (no symlinks), all targeted actions are reversible T1 actions, and every required pre-image blob matches its exact SHA-256 `pre_image_cid` (failing closed with `ERR_LEASE_CORRUPT_SNAPSHOT` on tampering).
  2. Restores modified files atomically (tmp + `fsync` + rename with original file mode) and deletes newly created files where `existed_before == false`.
  3. Marks reverted actions `rolled_back: true` in durable lease state and emits a compact JSON report.
- Any file whose pre-image or write payload exceeds `max_snapshot_bytes` (default `10 MiB`), or any non-regular file target, is classified **non-reversible** and escalated to **T2** (refused under T1).

---

## 7. Threat Model & Residual Limits

### What Autonomy Leases Defend Against
- **Forged / tampered / wrong-session / expired leases:** Strict RFC 8032 Ed25519 verification over length-prefixed domain-separated preimages (`COWRIE_LEASE_V1\0` and `COWRIE_LEASE_V1_HIGH_RISK\0`), subject match, and hard TTL ceilings (`8 h` T1, `300 s` T2).
- **Lease replay & budget multiplication:** Single-activation consumption of the 16-byte nonce in the durable `CWNL0002` `NonceLedger` (or `StatelessLeaseChallengeVerifier`), preventing restarting or cloning a proxy to reuse a `single_use` or `long_lease` budget.
- **Symlink escapes, dangling symlinks, `..` traversal, and child CWD spoofing:** Component-by-component `symlink_metadata` resolution anchored strictly at the host-pinned canonical `workspace_root` (never trusting child CWD), refusing escapes and resolving intra-workspace symlink aliases (e.g. `safe.rs -> build.rs`) before surface/secret/glob checks.
- **Build-script / agent-config RCE under T1:** `build.rs`, `Makefile`, `*.mk`, `.git/hooks/**`, `.git/config`, `.mcp.json`, `.claude/**`, `setup.py`, `Cargo.toml`, and `.cargo/config*` are unconditionally escalated to T2.
- **Silent taint laundering into T2:** New tainted reads during a lease are counted in the checkpoint digest for T1 review and immediately invalidate T2 execution until a fresh approval.
- **Agent self-tampering with lease state:** Lease state, snapshots, revocations, and `nonces.cwnl` live outside `workspace_root` (`LeaseStateStore::open` refuses any state dir inside `workspace_root`).

### Explicit Non-Goals & Residual Risks
- **Not an OS sandbox / TOCTOU kernel boundary:** As a userspace stdio proxy, `cowrie mcp-proxy` validates paths before forwarding and reconciles post-images after response, but cannot stop a malicious child MCP server process from ignoring tool arguments or racing a symlink swap on disk outside the proxy's view. Run untrusted MCP servers inside a real container/VM sandbox (e.g., seccomp/Landlock/microVM) alongside Cowrie.
- **Compromised signing seed:** Anyone holding the lease signing seed (and high-risk co-signer seed for T2) can mint valid leases; store signing keys off agent hosts (HSM/KMS/0600 control plane).
- **Host clock tampering:** Expiry relies on the host monotonic/wall clock (failing closed if clock precedes `UNIX_EPOCH`).

---

## 8. Worked Examples

### 8.1 Single-Use Fix Lease (`T1`, `single_use`)

Grant an agent permission for exactly one reversible workspace write to fix a single file, then burn the lease:

```bash
# 1. Generate owner keypair (keep seed off agent host)
cowrie keygen --out-seed-file /secure/owner.seed
OWNER_PK=$(cowrie ed25519-pubkey --seed-file /secure/owner.seed)

# 2. Issue a single-use T1 lease (max_actions=1, 10-minute TTL)
cowrie lease issue \
  --seed-file /secure/owner.seed \
  --lease-id fix-issue-412 \
  --subject sess-fix-412 \
  --workspace-root /home/dev/repo \
  --tier T1 \
  --actions fs_write \
  --tools write_file,edit_file \
  --max-actions 1 \
  --max-bytes 65536 \
  --ttl 600 \
  --single-use \
  --out /tmp/fix-412.lease.json

# 3. Run proxy with lease enforcement + audit WAL
cowrie mcp-proxy \
  --lease /tmp/fix-412.lease.json \
  --lease-pubkey "$OWNER_PK" \
  --session-id sess-fix-412 \
  --lease-state-dir /var/lib/cowrie/leases \
  --audit-wal /var/lib/cowrie/fix-412.cwwal \
  -- npx -y @modelcontextprotocol/server-filesystem /home/dev/repo
```

After 1 write inside `/home/dev/repo`, any 2nd write is refused (`ERR_LEASE_BURNED`), and restarting with `/tmp/fix-412.lease.json` is refused (`ERR_LEASE_REPLAYED`).

### 8.2 Four-Hour Refactor Lease with Checkpoints & Rollback (`T1`, `long_lease`)

Grant bounded autonomy for a 4-hour refactor with 15-minute checkpoints and instant rollback:

```bash
# 1. Issue a 4-hour (14400 s) T1 long lease capped at 80 edits and 5 MiB written
cowrie lease issue \
  --seed-file /secure/owner.seed \
  --lease-id refactor-auth-q4 \
  --subject sess-refactor-42 \
  --workspace-root /home/dev/repo \
  --tier T1 \
  --actions fs_write \
  --tools "write_file,edit_*" \
  --deny-paths "secrets/**,deploy/**" \
  --max-actions 80 \
  --max-bytes 5242880 \
  --ttl 14400 \
  --checkpoint-every 900 \
  --long-lease \
  --policy /etc/cowrie/policy.json \
  --out /tmp/refactor.lease.json

# 2. Run proxy
cowrie mcp-proxy \
  --lease /tmp/refactor.lease.json \
  --lease-pubkey "$OWNER_PK" \
  --session-id sess-refactor-42 \
  --policy /etc/cowrie/policy.json \
  --lease-state-dir /var/lib/cowrie/leases \
  --audit-wal /var/lib/cowrie/refactor.cwwal \
  -- npx -y @modelcontextprotocol/server-filesystem /home/dev/repo

# 3. At checkpoint 1, inspect compact human digest (not raw logs)
cowrie lease digest --lease refactor-auth-q4 --since 0 --state-dir /var/lib/cowrie/leases

# 4. If an edit went wrong after seq 4, roll back workspace cleanly to seq 4
cowrie lease rollback --lease refactor-auth-q4 --to 4 --state-dir /var/lib/cowrie/leases

# 5. Or immediately revoke the active lease locally (takes effect on next call, zero network)
cowrie lease revoke --lease-id refactor-auth-q4 --state-dir /var/lib/cowrie/leases --reason "scope drift"
```

### 8.3 High-Risk Deploy Lease (`T2`, `high_risk`, Dual-Key Co-Signed, ≤300 s TTL)

Grant narrowly scoped permission for a single named `publish` action (`deploy_release`) with a 180-second TTL and a separate approver key:

```bash
# 1. Generate separate high-risk approver key
cowrie keygen --out-seed-file /secure/approver.seed
APPROVER_PK=$(cowrie ed25519-pubkey --seed-file /secure/approver.seed)

# 2. Issue dual-signed high_risk T2 lease (TTL <= 300s, named action & tool, max 1 external call)
cowrie lease issue \
  --seed-file /secure/owner.seed \
  --high-risk-seed-file /secure/approver.seed \
  --lease-id deploy-v1-4-0 \
  --subject sess-deploy-99 \
  --workspace-root /home/dev/repo \
  --tier T2 \
  --actions publish \
  --tools deploy_release \
  --max-actions 1 \
  --max-bytes 0 \
  --max-external-calls 1 \
  --ttl 180 \
  --single-use \
  --high-risk \
  --out /tmp/deploy.lease.json

# 3. Verify offline with both keys before running
cowrie lease verify /tmp/deploy.lease.json \
  --lease-pubkey "$OWNER_PK" \
  --high-risk-pubkey "$APPROVER_PK" \
  --subject sess-deploy-99

# 4. Enforce in mcp-proxy (blocks any other T2 action, blocks after 1 call, blocks if any new taint arrives)
cowrie mcp-proxy \
  --lease /tmp/deploy.lease.json \
  --lease-pubkey "$OWNER_PK" \
  --high-risk-pubkey "$APPROVER_PK" \
  --session-id sess-deploy-99 \
  --lease-state-dir /var/lib/cowrie/leases \
  --audit-wal /var/lib/cowrie/deploy.cwwal \
  -- ./deploy-mcp-server
```
