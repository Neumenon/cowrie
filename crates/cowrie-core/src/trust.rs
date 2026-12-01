//! Plane D: Out-of-band Authority lanes and Causal-DAG Sticky Taint Membrane (`BIT_TAINTED = 0x80`).

use std::collections::HashMap;
use crate::CowrieError;

pub const AUTH_SYS_POLICY: u8    = 0x01;
pub const AUTH_VERIFIED_TOOL: u8 = 0x02;
pub const AUTH_UNTRUSTED_EXT: u8 = 0x04;
pub const AUTH_MODEL_SYNTH: u8   = 0x08;
pub const BIT_TAINTED: u8        = 0x80;

pub const EPI_OBSERVED: u8  = 0x01;
pub const EPI_DERIVED: u8   = 0x02;
pub const EPI_ESTIMATED: u8 = 0x03;

/// Returns true if an authority bitmask carries untrusted origin or transitive causal taint.
#[inline]
pub fn is_tainted(authority: u8) -> bool {
    (authority & (AUTH_UNTRUSTED_EXT | BIT_TAINTED)) != 0
}

/// Human-readable label for authority + taint flags.
pub fn authority_label(authority: u8) -> String {
    let low = authority & 0x0F;
    let base = match low {
        AUTH_SYS_POLICY => "SYS_POLICY",
        AUTH_VERIFIED_TOOL => "VERIFIED_TOOL",
        AUTH_UNTRUSTED_EXT => "UNTRUSTED_EXT",
        AUTH_MODEL_SYNTH => "MODEL_SYNTH",
        _ => {
            if (low & AUTH_UNTRUSTED_EXT) != 0 {
                "MIXED|UNTRUSTED"
            } else {
                "MIXED"
            }
        }
    };
    if (authority & BIT_TAINTED) != 0 {
        format!("{}|TAINTED", base)
    } else {
        base.to_string()
    }
}

/// Compute the wire authority byte for a frame derived from `parents`.
/// If ANY parent is `UNTRUSTED_EXT (0x04)` or already carries `BIT_TAINTED (0x80)`,
/// the derived frame irrevocably inherits `BIT_TAINTED (0x80)`.
#[inline]
pub fn propagate_authority(base_authority: u8, parent_authorities: &[u8]) -> u8 {
    if is_tainted(base_authority) || parent_authorities.iter().any(|&a| is_tainted(a)) {
        base_authority | BIT_TAINTED
    } else {
        base_authority
    }
}

/// Privileged tool actions guarded by the Trust Membrane.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolAction {
    ReadOnlySafe,
    ShellExec,
    CredRead,
    FsWrite,
    NetExfil,
}

impl ToolAction {
    pub fn is_privileged(self) -> bool {
        !matches!(self, ToolAction::ReadOnlySafe)
    }
}

/// Causal lineage DAG tracking frames strictly by full 34-byte CID and enforcing transitive taint checks.
/// Sticky rule: re-registering an existing CID can NEVER clear `BIT_TAINTED` once set.
#[derive(Default, Debug)]
pub struct TrustLedger {
    nodes: HashMap<[u8; 34], (u8, Vec<[u8; 34]>)>,
}

impl TrustLedger {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a frame with its base authority and causal parent CIDs.
    /// Returns the effective authority byte (with `BIT_TAINTED` set if any ancestor was tainted).
    pub fn record(&mut self, cid: [u8; 34], base_authority: u8, parents: &[[u8; 34]]) -> u8 {
        let mut eff = base_authority;
        if is_tainted(eff) {
            eff |= BIT_TAINTED;
        }
        if let Some(&(existing_auth, _)) = self.nodes.get(&cid) {
            if is_tainted(existing_auth) {
                eff |= BIT_TAINTED;
            }
        }
        for p in parents {
            if let Some(&(p_auth, _)) = self.nodes.get(p) {
                if is_tainted(p_auth) {
                    eff |= BIT_TAINTED;
                }
            } else {
                // Unknown parent fails closed as tainted.
                eff |= BIT_TAINTED;
            }
        }
        self.nodes.insert(cid, (eff, parents.to_vec()));
        eff
    }

    pub fn authority_of(&self, cid: &[u8; 34]) -> Option<u8> {
        self.nodes.get(cid).map(|(a, _)| *a)
    }

    /// Policy gate enforced before invoking a tool with arguments/context derived from `arg_cids`.
    /// Empty `arg_cids` on a privileged call without `owner_override` fails closed (`TaintedExecutionBlocked`).
    pub fn check_tool_call(
        &self,
        action: ToolAction,
        arg_cids: &[[u8; 34]],
        owner_override: bool,
    ) -> Result<(), CowrieError> {
        if !action.is_privileged() || owner_override {
            return Ok(());
        }
        if arg_cids.is_empty() {
            return Err(CowrieError::TaintedExecutionBlocked);
        }
        for cid in arg_cids {
            match self.nodes.get(cid) {
                Some(&(auth, _)) if !is_tainted(auth) => {}
                _ => return Err(CowrieError::TaintedExecutionBlocked),
            }
        }
        Ok(())
    }

    /// Policy gate supporting scoped cryptographic `Ed25519` owner-declassification tokens (`COWRIE_DECLASSIFY_V1`).
    /// Each tainted argument CID must be individually covered by a valid, non-expired `Ed25519` signature
    /// for `action` under `owner_pubkey`; any uncovered tainted or unknown CID still fails closed!
    pub fn check_tool_call_signed(
        &self,
        action: ToolAction,
        arg_cids: &[[u8; 34]],
        tokens: &[crate::ed25519::DeclassificationToken],
        owner_pubkey: Option<&[u8; 32]>,
        now_unix_secs: u64,
    ) -> Result<(), CowrieError> {
        if !action.is_privileged() {
            return Ok(());
        }
        if arg_cids.is_empty() {
            return Err(CowrieError::TaintedExecutionBlocked);
        }
        for cid in arg_cids {
            let clean = matches!(self.nodes.get(cid), Some(&(auth, _)) if !is_tainted(auth));
            if clean {
                continue;
            }
            let Some(pk) = owner_pubkey else {
                return Err(CowrieError::TaintedExecutionBlocked);
            };
            let approved = tokens
                .iter()
                .any(|t| &t.target_cid == cid && t.verify(pk, action, now_unix_secs).is_ok());
            if !approved {
                return Err(CowrieError::TaintedExecutionBlocked);
            }
        }
        Ok(())
    }

    /// Strict Capability V2 policy gate (`COWRIE_CAP_V2\0`) backed by a single-use `NonceLedger`.
    /// Each tainted or unknown CID MUST be covered by a valid V2 capability token bound to
    /// `(target_cid, action, tool_name, canonical_args_hash, destination, session_id, issued_at, short expiry, nonce)`.
    /// Consumes nonces atomically ONLY after all tainted CIDs validate so partial approvals never burn nonces.
    #[allow(clippy::too_many_arguments)]
    pub fn check_tool_call_v2(
        &self,
        action: ToolAction,
        arg_cids: &[[u8; 34]],
        tool_name: &str,
        args_hash: &[u8; 32],
        destination: &str,
        session_id: &str,
        tokens: &[crate::ed25519::CapabilityTokenV2],
        owner_pubkey: Option<&[u8; 32]>,
        nonce_ledger: &mut crate::ed25519::NonceLedger,
        now_unix_secs: u64,
        max_ttl_secs: u64,
    ) -> Result<(), CowrieError> {
        if !action.is_privileged() {
            return Ok(());
        }
        if arg_cids.is_empty() {
            return Err(CowrieError::TaintedExecutionBlocked);
        }
        let mut to_consume: Vec<([u8; 16], u64)> = Vec::new();
        let mut batch_nonces: std::collections::HashSet<[u8; 16]> = std::collections::HashSet::new();
        for cid in arg_cids {
            let clean = matches!(self.nodes.get(cid), Some(&(auth, _)) if !is_tainted(auth));
            if clean {
                continue;
            }
            let Some(pk) = owner_pubkey else {
                return Err(CowrieError::TaintedExecutionBlocked);
            };
            let matched = tokens.iter().find(|t| {
                !nonce_ledger.contains(&t.nonce)
                    && !batch_nonces.contains(&t.nonce)
                    && t.verify(
                        pk,
                        cid,
                        action,
                        tool_name,
                        args_hash,
                        destination,
                        session_id,
                        now_unix_secs,
                        max_ttl_secs,
                    )
                    .is_ok()
            });
            let Some(tok) = matched else {
                return Err(CowrieError::TaintedExecutionBlocked);
            };
            batch_nonces.insert(tok.nonce);
            to_consume.push((tok.nonce, tok.expiry_unix_secs));
        }
        for (nonce, exp) in to_consume {
            nonce_ledger
                .consume(nonce, exp)
                .map_err(|_| CowrieError::TaintedExecutionBlocked)?;
        }
        Ok(())
    }
}

/// Normalize a candidate path (resolving symlinks on Unix when reachable, plus ancestor canonicalization
/// for non-existent leaf paths) and return `true` if it points to a sensitive credential/secret location
/// that is NOT explicitly present in `allowlist`.
pub fn is_secret_path(raw: &str, allowlist: &[String]) -> bool {
    let trimmed = raw.trim().trim_matches(|c| c == '"' || c == '\'' || c == '`');
    if trimmed.is_empty() {
        return false;
    }
    let stripped = trimmed
        .strip_prefix("file://")
        .or_else(|| trimmed.strip_prefix('@'))
        .unwrap_or(trimmed);

    // Expand leading `~/` against HOME if available
    let expanded = if let Some(rest) = stripped.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            format!("{}/{}", home.trim_end_matches('/'), rest)
        } else {
            stripped.to_string()
        }
    } else if stripped == "~" {
        std::env::var("HOME").unwrap_or_else(|_| stripped.to_string())
    } else {
        stripped.to_string()
    };

    #[allow(unused_mut)]
    let mut candidates: Vec<String> = vec![stripped.to_string(), expanded.clone()];

    #[cfg(unix)]
    {
        let p = std::path::Path::new(&expanded);
        if let Ok(canon) = std::fs::canonicalize(p) {
            if let Some(s) = canon.to_str() {
                candidates.push(s.to_string());
            }
        } else if let (Some(parent), Some(fname)) = (p.parent(), p.file_name()) {
            if !parent.as_os_str().is_empty() {
                if let Ok(cparent) = std::fs::canonicalize(parent) {
                    let joined = cparent.join(fname);
                    if let Some(s) = joined.to_str() {
                        candidates.push(s.to_string());
                    }
                }
            }
        }
    }

    // Check explicit allowlist against resolved canonical path (never allow symlink escape outside allowlist!)
    let check_allow = |cand: &str| -> bool {
        allowlist.iter().any(|allowed| {
            let a = allowed.trim();
            if a.is_empty() {
                return false;
            }
            #[cfg(unix)]
            let a_canon = std::fs::canonicalize(a)
                .ok()
                .and_then(|p| p.to_str().map(|s| s.to_string()))
                .unwrap_or_else(|| a.to_string());
            #[cfg(not(unix))]
            let a_canon = a.to_string();
            cand == a || cand == a_canon || cand.starts_with(&format!("{}/", a_canon.trim_end_matches('/')))
        })
    };

    // If any candidate is secret, ONLY permit if the final resolved canonical candidate is explicitly allowlisted.
    let mut is_secret = false;
    for cand in &candidates {
        if path_looks_secret(cand) {
            is_secret = true;
            break;
        }
    }
    if !is_secret {
        return false;
    }
    let resolved = candidates.last().map(|s| s.as_str()).unwrap_or(stripped);
    !check_allow(resolved)
}

fn path_looks_secret(path: &str) -> bool {
    let norm = path.replace('\\', "/").to_ascii_lowercase();
    let segs: Vec<&str> = norm.split('/').filter(|s| !s.is_empty()).collect();
    if segs.is_empty() {
        return false;
    }
    // Check directory components
    for &seg in &segs {
        if matches!(
            seg,
            ".ssh"
                | ".aws"
                | ".kube"
                | ".gnupg"
                | ".config-secrets"
                | ".secrets"
                | ".docker"
                | "shadow"
                | "gshadow"
                | "sudoers"
                | "sudoers.d"
                | ".netrc"
                | ".npmrc"
                | ".pypirc"
                | ".git-credentials"
                | ".pgpass"
                | ".my.cnf"
                | "credentials"
                | "credentials.json"
                | "application_default_credentials.json"
                | "id_rsa"
                | "id_rsa.pub"
                | "id_ed25519"
                | "id_ecdsa"
                | "id_dsa"
                | "authorized_keys"
                | "known_hosts"
                | "master.key"
                | "secrets.yaml"
                | "secrets.yml"
                | "secrets.json"
                | "token.json"
        ) {
            return true;
        }
        if seg == ".env" || seg.starts_with(".env.") {
            return true;
        }
        if seg.ends_with(".pem")
            || seg.ends_with(".key")
            || seg.ends_with(".p12")
            || seg.ends_with(".pfx")
            || seg.ends_with(".kdbx")
        {
            return true;
        }
    }
    // `/proc/self/environ`, `/proc/<pid>/environ`, `/etc/shadow`, `/etc/passwd` (wait: shadow/sudoers already caught; add /proc/*/environ & /etc/master.passwd)
    if norm.contains("/proc/") && (norm.ends_with("/environ") || norm.ends_with("/maps") || norm.ends_with("/mem")) {
        return true;
    }
    if norm == "/etc/shadow" || norm == "/etc/gshadow" || norm == "/etc/master.passwd" {
        return true;
    }
    false
}

/// Recursively scan a JSON/COWR tool arguments value for any secret-path references (direct paths,
/// `file://` URIs, or path-like tokens inside command strings) not covered by `allowlist`.
pub fn find_secret_path_in_value(val: &crate::canonical::Value, allowlist: &[String]) -> Option<String> {
    match val {
        crate::canonical::Value::Str(s) => {
            if is_secret_path(s, allowlist) {
                return Some(s.clone());
            }
            // Also scan whitespace-separated tokens inside command/shell strings (e.g. `cat ~/.ssh/id_rsa`, `curl -d @.env`)
            for tok in s.split(|c: char| c.is_whitespace() || matches!(c, ';' | '|' | '&' | '<' | '>' | '(' | ')')) {
                if tok.is_empty() {
                    continue;
                }
                let cleaned = tok
                    .strip_prefix("-d@")
                    .or_else(|| tok.strip_prefix("@"))
                    .unwrap_or(tok);
                // Handle `--file=/path` or `key=path`
                let candidate = cleaned.split_once('=').map(|(_, rhs)| rhs).unwrap_or(cleaned);
                if is_secret_path(candidate, allowlist) {
                    return Some(candidate.to_string());
                }
            }
            None
        }
        crate::canonical::Value::Array(items) => {
            for item in items {
                if let Some(hit) = find_secret_path_in_value(item, allowlist) {
                    return Some(hit);
                }
            }
            None
        }
        crate::canonical::Value::Map(entries) => {
            for (k, v) in entries {
                if k.starts_with("_cowrie_") {
                    continue;
                }
                if let Some(hit) = find_secret_path_in_value(v, allowlist) {
                    return Some(hit);
                }
            }
            None
        }
        _ => None,
    }
}
