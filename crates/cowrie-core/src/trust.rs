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
    /// Tainted/unknown CIDs in `arg_cids` are deduplicated and MUST be covered either by:
    ///   (a) ONE valid V2 capability token bound to the exact deterministic `session_taint_root_cid`
    ///       (`0x53 0x20 || SHA-256("COWRIE_TAINT_SET_V1\0" || sorted_unique_cids)`), OR
    ///   (b) Per-CID V2 capability tokens covering every unique tainted/unknown CID (backward-compatible).
    /// Consumes nonces atomically ONLY after all required tokens validate so partial approvals never burn nonces.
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
        let mut tainted: Vec<[u8; 34]> = Vec::new();
        for &cid in arg_cids {
            let clean = matches!(self.nodes.get(&cid), Some(&(auth, _)) if !is_tainted(auth));
            if !clean && !tainted.contains(&cid) {
                tainted.push(cid);
            }
        }
        if tainted.is_empty() {
            return Ok(());
        }
        let Some(pk) = owner_pubkey else {
            return Err(CowrieError::TaintedExecutionBlocked);
        };

        // Prune strictly expired nonces (outside clock-skew grace) using caller's clock.
        nonce_ledger.prune_expired(now_unix_secs);

        // Fast-path O(1): single V2 capability token bound to the exact session taint root snapshot.
        let root_cid = crate::ed25519::session_taint_root_cid(&tainted);
        if let Some(root_tok) = tokens.iter().find(|t| {
            !nonce_ledger.contains(&t.nonce)
                && t.verify(
                    pk,
                    &root_cid,
                    action,
                    tool_name,
                    args_hash,
                    destination,
                    session_id,
                    now_unix_secs,
                    max_ttl_secs,
                )
                .is_ok()
        }) {
            nonce_ledger
                .consume(root_tok.nonce, root_tok.expiry_unix_secs)
                .map_err(|_| CowrieError::TaintedExecutionBlocked)?;
            return Ok(());
        }

        // Backward-compatible per-CID coverage over deduplicated tainted CIDs.
        let mut to_consume: Vec<([u8; 16], u64)> = Vec::new();
        let mut batch_nonces: std::collections::HashSet<[u8; 16]> = std::collections::HashSet::new();
        for cid in &tainted {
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

fn percent_decode_uri(s: &str) -> String {
    let b = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let h1 = (b[i + 1] as char).to_digit(16);
            let h2 = (b[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (h1, h2) {
                out.push(((hi << 4) | lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| s.to_string())
}

fn strip_file_uri(s: &str) -> (String, bool) {
    if s.len() >= 7 && s[..7].eq_ignore_ascii_case("file://") {
        let mut rest = &s[7..];
        if let Some(qpos) = rest.find(|c| c == '?' || c == '#') {
            rest = &rest[..qpos];
        }
        if rest.len() >= 10 && rest[..10].eq_ignore_ascii_case("localhost/") {
            rest = &rest[9..]; // keep leading '/'
        } else if let Some(after) = rest.strip_prefix("127.0.0.1/") {
            return (percent_decode_uri(&format!("/{}", after)), true);
        }
        return (percent_decode_uri(rest), true);
    }
    (s.to_string(), false)
}

fn strip_shell_quotes(s: &str) -> String {
    s.chars()
        .filter(|&c| c != '"' && c != '\'' && c != '`')
        .collect()
}

fn unescape_posix_backslashes(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(next) = chars.next() {
                out.push(next);
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn expand_home_prefix(s: &str) -> String {
    if let Ok(home) = std::env::var("HOME") {
        let h = home.trim_end_matches('/');
        if let Some(rest) = s.strip_prefix("~/") {
            return format!("{}/{}", h, rest);
        } else if s == "~" {
            return h.to_string();
        } else if let Some(rest) = s.strip_prefix("$HOME/") {
            return format!("{}/{}", h, rest);
        } else if s == "$HOME" {
            return h.to_string();
        } else if let Some(rest) = s.strip_prefix("${HOME}/") {
            return format!("{}/{}", h, rest);
        } else if s == "${HOME}" {
            return h.to_string();
        }
    }
    s.to_string()
}

fn lexical_normalize_path(s: &str) -> String {
    let is_abs = s.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for seg in s.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if !parts.is_empty() && parts.last() != Some(&"..") {
                    parts.pop();
                } else if !is_abs {
                    parts.push("..");
                }
            }
            other => parts.push(other),
        }
    }
    if is_abs {
        format!("/{}", parts.join("/"))
    } else {
        parts.join("/")
    }
}

#[cfg(unix)]
fn resolve_path_deepest(path: &std::path::Path) -> Option<std::path::PathBuf> {
    use std::collections::VecDeque;
    use std::ffi::OsString;
    use std::path::{Component, PathBuf};

    if let Ok(canon) = std::fs::canonicalize(path) {
        return Some(canon);
    }
    let mut cur = if path.is_absolute() {
        PathBuf::from("/")
    } else {
        std::env::current_dir().ok().unwrap_or_else(|| PathBuf::from("."))
    };
    let mut remaining: VecDeque<OsString> = VecDeque::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => cur.push(p.as_os_str()),
            Component::RootDir => {
                cur = PathBuf::from("/");
            }
            Component::CurDir => {}
            Component::ParentDir => remaining.push_back(OsString::from("..")),
            Component::Normal(seg) => remaining.push_back(seg.to_os_string()),
        }
    }
    let mut hops = 0usize;
    while let Some(seg) = remaining.pop_front() {
        if seg == ".." {
            cur.pop();
            continue;
        }
        if seg == "." {
            continue;
        }
        let next = cur.join(&seg);
        if let Ok(meta) = std::fs::symlink_metadata(&next) {
            if meta.file_type().is_symlink() {
                hops += 1;
                if hops > 40 {
                    return None;
                }
                if let Ok(target) = std::fs::read_link(&next) {
                    if target.is_absolute() {
                        cur = PathBuf::from("/");
                    }
                    let target_comps: Vec<OsString> = target
                        .components()
                        .filter_map(|c| match c {
                            Component::RootDir | Component::CurDir => None,
                            Component::ParentDir => Some(OsString::from("..")),
                            Component::Normal(s) => Some(s.to_os_string()),
                            Component::Prefix(p) => Some(p.as_os_str().to_os_string()),
                        })
                        .collect();
                    for tc in target_comps.into_iter().rev() {
                        remaining.push_front(tc);
                    }
                    continue;
                }
            }
        }
        cur = next;
    }
    Some(cur)
}

/// Normalize a candidate path (resolving symlinks on Unix across multi-level ancestors and dangling
/// links, RFC 8089 `file://localhost/` URIs, percent-decoding, and shell quote/escape concatenation)
/// and return `true` if it points to a sensitive credential/secret location NOT in `allowlist`.
pub fn is_secret_path(raw: &str, allowlist: &[String]) -> bool {
    let trimmed = raw.trim().trim_matches(|c| c == '"' || c == '\'' || c == '`');
    if trimmed.is_empty() {
        return false;
    }
    let dequoted = strip_shell_quotes(trimmed);
    if dequoted.is_empty() {
        return false;
    }
    let (uri_stripped, was_uri) = strip_file_uri(&dequoted);
    let stripped = if was_uri {
        uri_stripped.as_str()
    } else {
        uri_stripped.strip_prefix('@').unwrap_or(&uri_stripped)
    };
    if stripped.is_empty() {
        return false;
    }

    let expanded = expand_home_prefix(stripped);
    let unescaped = if expanded.contains('\\') {
        Some(expand_home_prefix(&unescape_posix_backslashes(stripped)))
    } else {
        None
    };

    #[allow(unused_mut)]
    let mut candidates: Vec<String> = vec![
        stripped.to_string(),
        expanded.clone(),
        lexical_normalize_path(&expanded),
    ];
    if let Some(ref u) = unescaped {
        candidates.push(u.clone());
        candidates.push(lexical_normalize_path(u));
    }

    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut resolved_for_allow = lexical_normalize_path(&expanded);
    #[cfg(unix)]
    {
        for probe in std::iter::once(&expanded).chain(unescaped.iter()) {
            let p = std::path::Path::new(probe);
            if let Some(canon) = resolve_path_deepest(p) {
                if let Some(s) = canon.to_str() {
                    candidates.push(s.to_string());
                    resolved_for_allow = s.to_string();
                }
            }
        }
    }

    // Check explicit allowlist against resolved canonical path (never allow "/" wildcard or symlink/.. escape!)
    let check_allow = |cand: &str| -> bool {
        let cand_norm = lexical_normalize_path(cand);
        allowlist.iter().any(|allowed| {
            let a_exp = expand_home_prefix(allowed.trim());
            if a_exp.is_empty() {
                return false;
            }
            #[cfg(unix)]
            let a_canon = resolve_path_deepest(std::path::Path::new(&a_exp))
                .and_then(|p| p.to_str().map(|s| s.to_string()))
                .unwrap_or_else(|| lexical_normalize_path(&a_exp));
            #[cfg(not(unix))]
            let a_canon = lexical_normalize_path(&a_exp);
            let a_trimmed = a_canon.trim_end_matches('/');
            if a_trimmed.is_empty() {
                // Refuse "/" root wildcard in allowlist!
                return false;
            }
            cand_norm == a_canon || cand_norm.starts_with(&format!("{}/", a_trimmed))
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
    !check_allow(&resolved_for_allow)
}

fn path_looks_secret(path: &str) -> bool {
    let norm = path.replace('\\', "/").to_ascii_lowercase();
    let segs: Vec<&str> = norm.split('/').filter(|s| !s.is_empty()).collect();
    if segs.is_empty() {
        return false;
    }
    // Check directory & filename components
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
                | "master.passwd"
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
    // `/proc/self/environ`, `/proc/<pid>/environ/`, `proc/self/maps`, `proc/self/mem`
    if let Some(proc_idx) = segs.iter().position(|&s| s == "proc") {
        if let Some(&last) = segs.last() {
            if segs.len() > proc_idx + 1 && matches!(last, "environ" | "maps" | "mem") {
                return true;
            }
        }
    }
    false
}

fn is_cowrie_control_key(k: &str) -> bool {
    matches!(k, "_cowrie_cap_v2" | "_cowrie_declassify" | "_cowrie_parents")
}

/// Recursively scan a JSON/COWR tool arguments value for any secret-path references (direct paths,
/// `file://` URIs, or path-like tokens inside command strings) not covered by `allowlist`.
pub fn find_secret_path_in_value(val: &crate::canonical::Value, allowlist: &[String]) -> Option<String> {
    match val {
        crate::canonical::Value::Str(s) => {
            if is_secret_path(s, allowlist) {
                return Some(s.clone());
            }
            // Also scan quoted spans with spaces (e.g. `cat "/tmp/my dir/link"` or `open(".env","r")`)
            for delim in ['"', '\''] {
                let mut parts = s.split(delim);
                let _ = parts.next();
                while let Some(quoted) = parts.next() {
                    if !quoted.is_empty() && is_secret_path(quoted, allowlist) {
                        return Some(quoted.to_string());
                    }
                    let _ = parts.next(); // skip unquoted text between pairs
                }
            }
            // Scan shell/command tokens separated by whitespace, shell ops, braces, and commas
            for tok in s.split(|c: char| {
                c.is_whitespace() || matches!(c, ';' | '|' | '&' | '<' | '>' | '(' | ')' | '{' | '}' | ',')
            }) {
                if tok.is_empty() {
                    continue;
                }
                let cleaned = tok
                    .strip_prefix("-d@")
                    .or_else(|| tok.strip_prefix("@"))
                    .unwrap_or(tok);
                if is_secret_path(cleaned, allowlist) {
                    return Some(cleaned.to_string());
                }
                // Handle `--data-binary@.env` or any `<flag>@<path>`
                if let Some((_, rhs)) = cleaned.split_once('@') {
                    if !rhs.is_empty() && is_secret_path(rhs, allowlist) {
                        return Some(rhs.to_string());
                    }
                }
                // Handle `--file=/path` or `key=val=/path` (both first and last `=`)
                if let Some((_, rhs)) = cleaned.split_once('=') {
                    if is_secret_path(rhs, allowlist) {
                        return Some(rhs.to_string());
                    }
                }
                if let Some((_, rhs)) = cleaned.rsplit_once('=') {
                    if is_secret_path(rhs, allowlist) {
                        return Some(rhs.to_string());
                    }
                }
                // Handle attached short flags like `-f.env` or `-K.netrc`
                if cleaned.len() > 2 && cleaned.starts_with('-') && cleaned.as_bytes()[1].is_ascii_alphabetic() {
                    let rest = &cleaned[2..];
                    if is_secret_path(rest, allowlist) {
                        return Some(rest.to_string());
                    }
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
                if is_cowrie_control_key(k) {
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
