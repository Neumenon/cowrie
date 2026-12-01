//! Deterministic byte mutation operators applied to base `seed_hex` payloads at load time.
//! Supported ops: `flip`, `set`, `insert`, `delete`, `truncate`, `splice`, `repeat`, `permute`.

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpKind {
    Flip,
    Set,
    Insert,
    Delete,
    Truncate,
    Splice,
    Repeat,
    Permute,
}

impl OpKind {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "flip" => Ok(Self::Flip),
            "set" => Ok(Self::Set),
            "insert" => Ok(Self::Insert),
            "delete" => Ok(Self::Delete),
            "truncate" => Ok(Self::Truncate),
            "splice" => Ok(Self::Splice),
            "repeat" => Ok(Self::Repeat),
            "permute" => Ok(Self::Permute),
            other => Err(format!("unknown op '{}'", other)),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Op {
    pub op: OpKind,
    pub off: Option<usize>,
    pub len: Option<usize>,
    pub val: Option<Vec<u8>>,
}

pub fn decode_hex(hex: &str) -> Result<Vec<u8>, String> {
    let clean: String = hex.chars().filter(|c| !c.is_whitespace()).collect();
    if clean.len() % 2 != 0 {
        return Err(format!("odd hex length ({})", clean.len()));
    }
    let mut out = Vec::with_capacity(clean.len() / 2);
    let bytes = clean.as_bytes();
    for pair in bytes.chunks_exact(2) {
        let s = std::str::from_utf8(pair).map_err(|e| e.to_string())?;
        let b = u8::from_str_radix(s, 16)
            .map_err(|_| format!("invalid hex byte '{}'", s))?;
        out.push(b);
    }
    Ok(out)
}

pub fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub fn derive_bytes(seed_hex: &str, ops: &[Op]) -> Result<Vec<u8>, String> {
    let mut buf = decode_hex(seed_hex)?;
    for (idx, op) in ops.iter().enumerate() {
        apply_op(&mut buf, op).map_err(|e| format!("op[{}] ({:?}): {}", idx, op.op, e))?;
    }
    Ok(buf)
}

pub fn apply_op(buf: &mut Vec<u8>, op: &Op) -> Result<(), String> {
    match op.op {
        OpKind::Flip => {
            let off = op.off.ok_or_else(|| "flip requires `off`".to_string())?;
            let mask: &[u8] = match op.val.as_deref() {
                Some(v) if !v.is_empty() => v,
                _ => &[0xFF],
            };
            let count = op.len.unwrap_or(mask.len());
            if off.checked_add(count).map_or(true, |end| end > buf.len()) {
                return Err(format!(
                    "flip range {}..{} out of bounds (len={})",
                    off,
                    off.saturating_add(count),
                    buf.len()
                ));
            }
            for i in 0..count {
                buf[off + i] ^= mask[i % mask.len()];
            }
            Ok(())
        }
        OpKind::Set => {
            let off = op.off.ok_or_else(|| "set requires `off`".to_string())?;
            let val = op
                .val
                .as_deref()
                .ok_or_else(|| "set requires `val`".to_string())?;
            if val.is_empty() {
                return Ok(());
            }
            let count = op.len.unwrap_or(val.len());
            if off.checked_add(count).map_or(true, |end| end > buf.len()) {
                return Err(format!(
                    "set range {}..{} out of bounds (len={})",
                    off,
                    off.saturating_add(count),
                    buf.len()
                ));
            }
            for i in 0..count {
                buf[off + i] = val[i % val.len()];
            }
            Ok(())
        }
        OpKind::Insert => {
            let off = op.off.unwrap_or(buf.len());
            if off > buf.len() {
                return Err(format!("insert off {} > len {}", off, buf.len()));
            }
            let val = op
                .val
                .as_deref()
                .ok_or_else(|| "insert requires `val`".to_string())?;
            buf.splice(off..off, val.iter().copied());
            Ok(())
        }
        OpKind::Delete => {
            let off = op.off.ok_or_else(|| "delete requires `off`".to_string())?;
            let len = op.len.ok_or_else(|| "delete requires `len`".to_string())?;
            let end = off
                .checked_add(len)
                .ok_or_else(|| "delete length overflow".to_string())?;
            if end > buf.len() {
                return Err(format!("delete {}..{} out of bounds (len={})", off, end, buf.len()));
            }
            buf.drain(off..end);
            Ok(())
        }
        OpKind::Truncate => {
            // Supports {off: k}, {len: k}, or {off: 0, len: k} -> new length is off + len (defaulting None to 0).
            let new_len = op
                .off
                .unwrap_or(0)
                .checked_add(op.len.unwrap_or(0))
                .ok_or_else(|| "truncate length overflow".to_string())?;
            if new_len > buf.len() {
                return Err(format!("truncate target {} > len {}", new_len, buf.len()));
            }
            buf.truncate(new_len);
            Ok(())
        }
        OpKind::Splice => {
            let off = op.off.ok_or_else(|| "splice requires `off`".to_string())?;
            let len = op.len.unwrap_or(0);
            let end = off
                .checked_add(len)
                .ok_or_else(|| "splice length overflow".to_string())?;
            if end > buf.len() {
                return Err(format!("splice {}..{} out of bounds (len={})", off, end, buf.len()));
            }
            let val = op.val.as_deref().unwrap_or(&[]);
            buf.splice(off..end, val.iter().copied());
            Ok(())
        }
        OpKind::Repeat => {
            let off = op.off.unwrap_or(buf.len());
            let count = op.len.ok_or_else(|| "repeat requires `len` (repeat count)".to_string())?;
            if let Some(val) = op.val.as_deref().filter(|v| !v.is_empty()) {
                if off > buf.len() {
                    return Err(format!("repeat insert off {} > len {}", off, buf.len()));
                }
                let total = val
                    .len()
                    .checked_mul(count)
                    .ok_or_else(|| "repeat total byte length overflow".to_string())?;
                let mut repeated = Vec::with_capacity(total);
                for _ in 0..count {
                    repeated.extend_from_slice(val);
                }
                buf.splice(off..off, repeated);
                Ok(())
            } else {
                // Without `val`, duplicate buf[off..off+count] once immediately after it.
                let end = off
                    .checked_add(count)
                    .ok_or_else(|| "repeat slice overflow".to_string())?;
                if end > buf.len() {
                    return Err(format!("repeat slice {}..{} out of bounds (len={})", off, end, buf.len()));
                }
                let chunk = buf[off..end].to_vec();
                buf.splice(end..end, chunk);
                Ok(())
            }
        }
        OpKind::Permute => {
            let off = op.off.unwrap_or(0);
            let len = op.len.unwrap_or_else(|| buf.len().saturating_sub(off));
            let end = off
                .checked_add(len)
                .ok_or_else(|| "permute length overflow".to_string())?;
            if end > buf.len() {
                return Err(format!("permute {}..{} out of bounds (len={})", off, end, buf.len()));
            }
            let slice = &mut buf[off..end];
            match op.val.as_deref() {
                None | Some([]) => {
                    slice.reverse();
                    Ok(())
                }
                Some(order) => {
                    let k = order.len();
                    if k == 0 || len % k != 0 {
                        return Err(format!(
                            "permute len {} not divisible by permutation order len {}",
                            len, k
                        ));
                    }
                    let mut seen = vec![false; k];
                    for &p in order {
                        let pi = p as usize;
                        if pi >= k || seen[pi] {
                            return Err(format!("invalid permutation indices {:?}", order));
                        }
                        seen[pi] = true;
                    }
                    let chunk = len / k;
                    let orig = slice.to_vec();
                    for (dst_idx, &src_p) in order.iter().enumerate() {
                        let src = (src_p as usize) * chunk;
                        let dst = dst_idx * chunk;
                        slice[dst..dst + chunk].copy_from_slice(&orig[src..src + chunk]);
                    }
                    Ok(())
                }
            }
        }
    }
}
