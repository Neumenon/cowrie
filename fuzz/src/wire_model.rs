//! Structure-aware `WireModel` with canonicality knobs and single-rule post-processors.
//!
//! Each post-processor takes a valid canonical `COWR v1` frame and violates EXACTLY ONE wire rule,
//! keeping generated inputs near-valid so libFuzzer spends cycles deep inside parsers & verifiers.

use arbitrary::{Arbitrary, Result as ArbResult, Unstructured};
use cowrie_core::canonical::{
    encode_frame, encode_uvarint, Value, CANON_QNAN_BITS, DTYPE_F32, MAGIC_FRAME, TAG_ARRAY,
    TAG_FLOAT64, TAG_INT, TAG_MAP, TAG_STR, TAG_TENSOR_REF, TAG_UINT, VERSION,
};
use cowrie_core::trust::{
    AUTH_MODEL_SYNTH, AUTH_SYS_POLICY, AUTH_UNTRUSTED_EXT, AUTH_VERIFIED_TOOL, BIT_TAINTED,
    EPI_DERIVED, EPI_ESTIMATED, EPI_OBSERVED,
};
use cowrie_core::CowrieError;

/// Canonicality knobs controlling how `WireModel` emits Plane A frames.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanonicalityKnobs {
    pub minimal_varint: bool,
    pub sorted_dict: bool,
    pub canonical_float: bool,
    pub depth_limit: u8,
    pub count_range: (u16, u16),
}

impl Default for CanonicalityKnobs {
    fn default() -> Self {
        Self {
            minimal_varint: true,
            sorted_dict: true,
            canonical_float: true,
            depth_limit: 8,
            count_range: (0, 6),
        }
    }
}

impl<'a> Arbitrary<'a> for CanonicalityKnobs {
    fn arbitrary(u: &mut Unstructured<'a>) -> ArbResult<Self> {
        let minimal_varint: bool = u.arbitrary()?;
        let sorted_dict: bool = u.arbitrary()?;
        let canonical_float: bool = u.arbitrary()?;
        // Bias toward shallow/moderate depths (0..=10) with occasional boundary probes (63..=68)
        let depth_limit = if u.ratio(1, 16)? {
            u.int_in_range(62..=68)?
        } else {
            u.int_in_range(1..=10)?
        };
        let lo = u.int_in_range(0..=3)?;
        let hi = u.int_in_range(lo..=8)?;
        Ok(Self {
            minimal_varint,
            sorted_dict,
            canonical_float,
            depth_limit,
            count_range: (lo, hi),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Arbitrary)]
pub enum NonCanonFloatKind {
    NegZero,
    PosSNaN,
    NegQNaN,
    PayloadQNaN(u16),
}

impl NonCanonFloatKind {
    pub fn bits(self) -> u64 {
        match self {
            Self::NegZero => 0x8000_0000_0000_0000,
            Self::PosSNaN => 0x7FF0_0000_0000_0001,
            Self::NegQNaN => 0xFFF8_0000_0000_0000,
            Self::PayloadQNaN(p) => CANON_QNAN_BITS | (p.max(1) as u64),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Arbitrary)]
pub enum LengthLieKind {
    Nkeys2p61,
    ArrCnt2p60,
    MapCnt2xGtRem,
    StrLenU32Max,
    TensorNdim9,
    TensorDimsOverflow,
    TensorSpaceZero,
    TensorArena2p32,
}

/// Single-rule post-processor selector: each variant breaks EXACTLY ONE canonical invariant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Arbitrary)]
pub enum RuleViolation {
    None,
    NonMinimalVarint,
    UnsortedDict,
    DuplicateDictKey,
    NonCanonicalFloat(NonCanonFloatKind),
    NonCanonicalInt(u8),
    NonCanonicalUint(u64),
    NonCanonicalFlags(u8),
    UnsortedMapKeys,
    UnusedDictKey,
    BadDictIndex,
    ReservedTag(u8),
    TrailingBytes(u8),
    MaxDepth(u8),
    Truncate(u16),
    InvalidUtf8,
    LengthLie(LengthLieKind),
}

/// Structure-aware Plane A `WireModel` driven by `arbitrary::Unstructured`.
#[derive(Clone, Debug)]
pub struct WireModel {
    pub authority: u8,
    pub epistemic: u8,
    pub knobs: CanonicalityKnobs,
    pub root: Value,
    pub violation: RuleViolation,
}

fn arb_valid_authority(u: &mut Unstructured<'_>) -> ArbResult<u8> {
    const BASES: [u8; 4] = [
        AUTH_SYS_POLICY,
        AUTH_VERIFIED_TOOL,
        AUTH_UNTRUSTED_EXT,
        AUTH_MODEL_SYNTH,
    ];
    let base = *u.choose(&BASES)?;
    let taint = if u.arbitrary()? { BIT_TAINTED } else { 0 };
    Ok(base | taint)
}

fn arb_valid_epistemic(u: &mut Unstructured<'_>) -> ArbResult<u8> {
    const EPIS: [u8; 3] = [EPI_OBSERVED, EPI_DERIVED, EPI_ESTIMATED];
    Ok(*u.choose(&EPIS)?)
}

fn arb_short_string(u: &mut Unstructured<'_>, max_len: usize) -> ArbResult<String> {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789_-";
    let len = u.int_in_range(0..=max_len)?;
    let mut s = String::with_capacity(len);
    for _ in 0..len {
        s.push(*u.choose(ALPHABET)? as char);
    }
    Ok(s)
}

fn arb_value(
    u: &mut Unstructured<'_>,
    depth: u8,
    depth_limit: u8,
    count_range: (u16, u16),
    budget: &mut usize,
) -> ArbResult<Value> {
    if *budget == 0 || depth >= depth_limit {
        return arb_leaf(u);
    }
    *budget = budget.saturating_sub(1);
    let choice: u8 = u.int_in_range(0..=9)?;
    match choice {
        0 => Ok(Value::Null),
        1 => Ok(Value::Bool(u.arbitrary()?)),
        2 => {
            // Mix boundary integers with arbitrary i64
            let mode: u8 = u.int_in_range(0..=3)?;
            let v = match mode {
                0 => u.int_in_range(0..=127)? as i64,
                1 => u.int_in_range(-256..=-1)? as i64,
                2 => *u.choose(&[i64::MIN, -1, 0, 127, 128, i64::MAX])?,
                _ => u.arbitrary()?,
            };
            Ok(Value::Int(v))
        }
        3 => {
            let v: u64 = if u.arbitrary()? {
                u.int_in_range((i64::MAX as u64 + 1)..=u64::MAX)?
            } else {
                u.arbitrary()?
            };
            Ok(Value::Uint(v))
        }
        4 => {
            let mode: u8 = u.int_in_range(0..=4)?;
            let bits = match mode {
                0 => 0u64,
                1 => CANON_QNAN_BITS,
                2 => f64::INFINITY.to_bits(),
                3 => f64::NEG_INFINITY.to_bits(),
                _ => u.arbitrary::<u64>()?,
            };
            Ok(Value::FloatBits(cowrie_core::canonical::canonicalize_f64_bits(bits)))
        }
        5 => Ok(Value::Str(arb_short_string(u, 16)?)),
        6 => {
            let len = u.int_in_range(0..=16)?;
            let mut b = vec![0u8; len];
            u.fill_buffer(&mut b)?;
            Ok(Value::Bytes(b))
        }
        7 => {
            let max_c = (count_range.1 as usize).min(6).min(*budget);
            let min_c = (count_range.0 as usize).min(max_c);
            let cnt = u.int_in_range(min_c..=max_c)?;
            let mut items = Vec::with_capacity(cnt);
            for _ in 0..cnt {
                items.push(arb_value(u, depth + 1, depth_limit, count_range, budget)?);
            }
            Ok(Value::Array(items))
        }
        8 => {
            let max_c = (count_range.1 as usize).min(6).min(*budget);
            let min_c = (count_range.0 as usize).min(max_c);
            let cnt = u.int_in_range(min_c..=max_c)?;
            let mut pairs: Vec<(String, Value)> = Vec::with_capacity(cnt);
            for idx in 0..cnt {
                // Guarantee distinct keys in the canonical AST
                let base_k = arb_short_string(u, 6)?;
                let k = format!("{}_{}", base_k, idx);
                let v = arb_value(u, depth + 1, depth_limit, count_range, budget)?;
                pairs.push((k, v));
            }
            Ok(Value::Map(pairs))
        }
        _ => {
            let dtype = u.int_in_range(0..=8)?;
            let ndim = u.int_in_range(0..=4)?;
            let mut dims = Vec::with_capacity(ndim);
            for _ in 0..ndim {
                dims.push(u.int_in_range(1..=16)?);
            }
            let space = format!("s{}", arb_short_string(u, 6)?);
            Ok(Value::TensorRef {
                arena_idx: u.int_in_range(0..=3)?,
                dtype,
                dims,
                space,
            })
        }
    }
}

fn arb_leaf(u: &mut Unstructured<'_>) -> ArbResult<Value> {
    match u.int_in_range(0..=4)? {
        0 => Ok(Value::Null),
        1 => Ok(Value::Bool(u.arbitrary()?)),
        2 => Ok(Value::Int(u.int_in_range(-1000..=1000)?)),
        3 => Ok(Value::Str(arb_short_string(u, 8)?)),
        _ => Ok(Value::FloatBits(0)),
    }
}

impl<'a> Arbitrary<'a> for WireModel {
    fn arbitrary(u: &mut Unstructured<'a>) -> ArbResult<Self> {
        let authority = arb_valid_authority(u)?;
        let epistemic = arb_valid_epistemic(u)?;
        let knobs = CanonicalityKnobs::arbitrary(u)?;
        let mut budget = 32usize;
        // Cap generated canonical AST depth at 64 so `encode_frame` succeeds before post-processors run
        let safe_depth = knobs.depth_limit.min(64);
        let root = arb_value(u, 0, safe_depth, knobs.count_range, &mut budget)?;
        let violation = RuleViolation::arbitrary(u)?;
        Ok(Self {
            authority,
            epistemic,
            knobs,
            root,
            violation,
        })
    }
}

impl WireModel {
    /// Emit strictly canonical `COWR v1` bytes (guaranteed accepted by `verify_frame_zero_alloc`).
    pub fn emit_canonical(&self) -> Result<Vec<u8>, CowrieError> {
        encode_frame(&self.root, self.authority, self.epistemic)
    }

    /// Emit bytes applying ONLY the single selected `RuleViolation` post-processor (or canonical if `None`).
    pub fn emit_single_rule(&self) -> Vec<u8> {
        let canon = self.emit_canonical().unwrap_or_else(|_| {
            encode_frame(&Value::Null, AUTH_VERIFIED_TOOL, EPI_OBSERVED).unwrap()
        });
        apply_single_violation(&canon, self.violation)
    }

    /// Emit bytes honoring `self.knobs` (each disabled knob triggers its dedicated post-processor).
    pub fn emit_with_knobs(&self) -> Vec<u8> {
        let canon = self.emit_canonical().unwrap_or_else(|_| {
            encode_frame(&Value::Null, AUTH_VERIFIED_TOOL, EPI_OBSERVED).unwrap()
        });
        if !self.knobs.minimal_varint {
            return post_non_minimal_varint(&canon);
        }
        if !self.knobs.sorted_dict {
            return post_unsorted_dict(&canon);
        }
        if !self.knobs.canonical_float {
            return post_non_canonical_float(&canon, NonCanonFloatKind::NegZero);
        }
        if self.knobs.depth_limit > 64 {
            return post_max_depth(&canon, self.knobs.depth_limit - 65);
        }
        canon
    }
}

// =========================================================================
// Single-Rule Post-Processors (each breaks EXACTLY ONE canonical wire rule)
// =========================================================================

fn header_prefix(canon: &[u8]) -> [u8; 8] {
    if canon.len() >= 8 && &canon[0..4] == MAGIC_FRAME {
        let mut h = [0u8; 8];
        h.copy_from_slice(&canon[0..8]);
        h
    } else {
        [b'C', b'O', b'W', b'R', VERSION, AUTH_VERIFIED_TOOL, EPI_OBSERVED, 0]
    }
}

fn minimal_two_key_map(hdr: [u8; 8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(20);
    out.extend_from_slice(&hdr);
    // nkeys=2: "a", "b"; map(2) {0: 1, 1: 2}
    out.extend_from_slice(&[0x02, 0x01, b'a', 0x01, b'b', TAG_MAP, 0x02, 0x00, 0x41, 0x01, 0x42]);
    out
}

/// Rule: `ERR_NON_CANONICAL_VARINT (5)` — re-encode `nkeys` varint at offset 8 with trailing `0x00`.
pub fn post_non_minimal_varint(canon: &[u8]) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let mut pos = 8usize;
    let nkeys = cowrie_core::canonical::decode_uvarint_strict(canon, &mut pos).unwrap_or(0);
    let mut out = Vec::with_capacity(canon.len() + 2);
    out.extend_from_slice(&hdr);
    // Emit `nkeys` in non-minimal LEB128 form: set continuation bit on last byte and append `0x00`
    let mut enc = Vec::new();
    encode_uvarint(nkeys, &mut enc);
    if let Some(last) = enc.last_mut() {
        *last |= 0x80;
    }
    enc.push(0x00);
    out.extend_from_slice(&enc);
    if pos <= canon.len() {
        out.extend_from_slice(&canon[pos..]);
    } else {
        out.push(0x40);
    }
    out
}

/// Rule: `ERR_UNSORTED_DICT (10)` — swap first two sorted dictionary keys so dict[0] > dict[1].
pub fn post_unsorted_dict(canon: &[u8]) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let mut pos = 8usize;
    let nkeys = cowrie_core::canonical::decode_uvarint_strict(canon, &mut pos).unwrap_or(0);
    if nkeys >= 2 {
        let k0_start = pos;
        if let Ok(k0_len) = cowrie_core::canonical::decode_uvarint_strict(canon, &mut pos) {
            let k0_end = pos + (k0_len as usize);
            pos = k0_end;
            let k1_start = pos;
            if let Ok(k1_len) = cowrie_core::canonical::decode_uvarint_strict(canon, &mut pos) {
                let k1_end = pos + (k1_len as usize);
                if k1_end <= canon.len() {
                    let mut out = Vec::with_capacity(canon.len());
                    out.extend_from_slice(&canon[..k0_start]);
                    out.extend_from_slice(&canon[k1_start..k1_end]);
                    out.extend_from_slice(&canon[k0_start..k0_end]);
                    out.extend_from_slice(&canon[k1_end..]);
                    return out;
                }
            }
        }
    }
    let mut base = minimal_two_key_map(hdr);
    // Swap keys "a" (9..11) and "b" (11..13)
    base[10] = b'b';
    base[12] = b'a';
    base
}

/// Rule: `ERR_DUPLICATE_KEY (9)` — overwrite second dict key with first dict key.
pub fn post_duplicate_dict_key(canon: &[u8]) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let mut base = minimal_two_key_map(hdr);
    base[12] = b'a'; // dict becomes ["a", "a"]
    base
}

/// Rule: `ERR_NON_CANONICAL_FLOAT (8)` — emit a frame carrying `-0.0` or non-canonical NaN bits.
pub fn post_non_canonical_float(canon: &[u8], kind: NonCanonFloatKind) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let mut out = Vec::with_capacity(18);
    out.extend_from_slice(&hdr);
    out.push(0x00); // nkeys = 0
    out.push(TAG_FLOAT64);
    out.extend_from_slice(&kind.bits().to_le_bytes());
    out
}

/// Rule: `ERR_NON_CANONICAL_INT (6)` — encode `0..=127` using `TAG_INT` instead of inline `FIXINT`.
pub fn post_non_canonical_int(canon: &[u8], val: u8) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let v = (val & 0x7F) as i64;
    let zz = ((v << 1) ^ (v >> 63)) as u64;
    let mut out = Vec::with_capacity(14);
    out.extend_from_slice(&hdr);
    out.push(0x00); // nkeys = 0
    out.push(TAG_INT);
    encode_uvarint(zz, &mut out);
    out
}

/// Rule: `ERR_NON_CANONICAL_UINT (7)` — encode `u <= i64::MAX` using `TAG_UINT`.
pub fn post_non_canonical_uint(canon: &[u8], val: u64) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let u = val & (i64::MAX as u64);
    let mut out = Vec::with_capacity(20);
    out.extend_from_slice(&hdr);
    out.push(0x00); // nkeys = 0
    out.push(TAG_UINT);
    encode_uvarint(u, &mut out);
    out
}

/// Rule: `ERR_NON_CANONICAL_FLAGS (4)` — set header byte 7 (`flags`) to non-zero.
pub fn post_non_canonical_flags(canon: &[u8], bad_flags: u8) -> Vec<u8> {
    let mut out = canon.to_vec();
    if out.len() < 10 {
        out = encode_frame(&Value::Null, AUTH_VERIFIED_TOOL, EPI_OBSERVED).unwrap();
    }
    out[7] = if bad_flags == 0 { 0x01 } else { bad_flags };
    out
}

/// Rule: `ERR_UNSORTED_MAP_KEYS (11)` — emit a map whose dict indices descend (`1, 0`).
pub fn post_unsorted_map_keys(canon: &[u8]) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let mut base = minimal_two_key_map(hdr);
    // In minimal_two_key_map: off 15 is key_idx0=0, off 17 is key_idx1=1 -> swap to 1, 0
    base[15] = 0x01;
    base[17] = 0x00;
    base
}

/// Rule: `ERR_UNUSED_DICT_KEY (14)` — append an unreferenced sorted key `"~unused"` to the header dict.
pub fn post_unused_dict_key(canon: &[u8]) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let mut pos = 8usize;
    let nkeys = cowrie_core::canonical::decode_uvarint_strict(canon, &mut pos).unwrap_or(0);
    // Advance past existing dictionary keys (each key is strictly `< 0x7f` ASCII in WireModel;
    // append key starting with `0x7f` / `"\u{7f}u"` so it stays strictly greater than all ASCII keys!)
    let mut dict_end = pos;
    let mut ok = true;
    for _ in 0..nkeys {
        if let Ok(kl) = cowrie_core::canonical::decode_uvarint_strict(canon, &mut dict_end) {
            if dict_end + (kl as usize) <= canon.len() {
                dict_end += kl as usize;
            } else {
                ok = false;
                break;
            }
        } else {
            ok = false;
            break;
        }
    }
    if ok && nkeys < 65535 {
        let mut out = Vec::with_capacity(canon.len() + 6);
        out.extend_from_slice(&hdr);
        encode_uvarint(nkeys + 1, &mut out);
        out.extend_from_slice(&canon[pos..dict_end]);
        // "\x7f_unused" is valid UTF-8 and > every printable ASCII byte (0x20..=0x7E)
        let extra = b"\x7f_unused";
        encode_uvarint(extra.len() as u64, &mut out);
        out.extend_from_slice(extra);
        out.extend_from_slice(&canon[dict_end..]);
        return out;
    }
    let mut out = Vec::with_capacity(14);
    out.extend_from_slice(&hdr);
    out.extend_from_slice(&[0x01, 0x01, b'z', 0x40]);
    out
}

/// Rule: `ERR_BAD_DICT_INDEX (13)` — map entry references `dict_idx == nkeys`.
pub fn post_bad_dict_index(canon: &[u8]) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&hdr);
    // nkeys=1 ("a"), map(1) { idx=1: 0 } -> BadDictIndex
    out.extend_from_slice(&[0x01, 0x01, b'a', TAG_MAP, 0x01, 0x01, 0x40]);
    out
}

/// Rule: `ERR_RESERVED_TAG (15)` — replace root value with a reserved tag byte in `0x0B..=0x3F | 0xC0..=0xFF`.
pub fn post_reserved_tag(canon: &[u8], raw_selector: u8) -> Vec<u8> {
    let hdr = header_prefix(canon);
    // Map raw_selector uniformly across all 117 reserved tags: 0..53 -> 0x0B..=0x3F, 53..117 -> 0xC0..=0xFF
    let idx = (raw_selector as usize) % 117;
    let tag = if idx < 53 {
        0x0B + (idx as u8)
    } else {
        0xC0 + ((idx - 53) as u8)
    };
    let mut out = Vec::with_capacity(10);
    out.extend_from_slice(&hdr);
    out.push(0x00); // nkeys = 0
    out.push(tag);
    out
}

/// Rule: `ERR_TRAILING_BYTES (16)` — append 1..=4 extra bytes to a valid canonical frame.
pub fn post_trailing_bytes(canon: &[u8], count_sel: u8) -> Vec<u8> {
    let mut out = canon.to_vec();
    let n = ((count_sel % 4) + 1) as usize;
    for i in 0..n {
        out.push(i as u8);
    }
    out
}

/// Rule: `ERR_MAX_DEPTH (17)` — wrap canonical root in `65 + (extra % 8)` array nesting levels.
pub fn post_max_depth(canon: &[u8], extra: u8) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let levels = 65usize + ((extra % 8) as usize);
    let mut out = Vec::with_capacity(10 + levels * 2);
    out.extend_from_slice(&hdr);
    out.push(0x00); // nkeys = 0
    for _ in 0..levels {
        out.push(TAG_ARRAY);
        out.push(0x01);
    }
    out.push(0x00); // TAG_NULL leaf at depth = levels >= 65
    out
}

/// Rule: `ERR_TRUNCATED (1)` — cut a valid canonical frame at `cut % len` (always `< len`).
pub fn post_truncate(canon: &[u8], cut_sel: u16) -> Vec<u8> {
    if canon.is_empty() {
        return Vec::new();
    }
    let cut = (cut_sel as usize) % canon.len();
    canon[..cut].to_vec()
}

/// Rule: `ERR_INVALID_UTF8 (12)` — embed overlong UTF-8 `0xC0 0xAF` inside `TAG_STR`.
pub fn post_invalid_utf8(canon: &[u8]) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let mut out = Vec::with_capacity(14);
    out.extend_from_slice(&hdr);
    out.extend_from_slice(&[0x00, TAG_STR, 0x02, 0xC0, 0xAF]);
    out
}

/// Rule: `ERR_ALLOC_LIMIT (18)` / `ERR_TRUNCATED (1)` / `ERR_INVALID_CONTRACT (27)` length-lie family.
pub fn post_length_lie(canon: &[u8], kind: LengthLieKind) -> Vec<u8> {
    let hdr = header_prefix(canon);
    let mut out = Vec::with_capacity(32);
    out.extend_from_slice(&hdr);
    match kind {
        LengthLieKind::Nkeys2p61 => {
            encode_uvarint(1u64 << 61, &mut out);
        }
        LengthLieKind::ArrCnt2p60 => {
            out.push(0x00);
            out.push(TAG_ARRAY);
            encode_uvarint(1u64 << 60, &mut out);
            out.extend_from_slice(&[0x40, 0x41, 0x42]);
        }
        LengthLieKind::MapCnt2xGtRem => {
            out.push(0x00);
            out.push(TAG_MAP);
            encode_uvarint(10, &mut out);
            out.extend_from_slice(&[0x00; 10]);
        }
        LengthLieKind::StrLenU32Max => {
            out.push(0x00);
            out.push(TAG_STR);
            encode_uvarint(u32::MAX as u64, &mut out);
            out.extend_from_slice(b"abc");
        }
        LengthLieKind::TensorNdim9 => {
            out.push(0x00);
            out.push(TAG_TENSOR_REF);
            out.push(0x00); // arena_idx=0
            out.push(DTYPE_F32);
            out.push(9); // ndim=9 > 8
            out.extend_from_slice(&[1u8; 9]);
            out.extend_from_slice(&[0x01, b's']);
        }
        LengthLieKind::TensorDimsOverflow => {
            out.push(0x00);
            out.push(TAG_TENSOR_REF);
            out.push(0x00);
            out.push(DTYPE_F32);
            out.push(2);
            encode_uvarint(1u64 << 33, &mut out);
            encode_uvarint(1u64 << 32, &mut out);
            out.extend_from_slice(&[0x01, b's']);
        }
        LengthLieKind::TensorSpaceZero => {
            out.push(0x00);
            out.push(TAG_TENSOR_REF);
            out.push(0x00);
            out.push(DTYPE_F32);
            out.push(1);
            out.push(4);
            out.push(0x00); // space_len=0
        }
        LengthLieKind::TensorArena2p32 => {
            out.push(0x00);
            out.push(TAG_TENSOR_REF);
            encode_uvarint(1u64 << 32, &mut out);
            out.push(DTYPE_F32);
            out.push(1);
            out.push(4);
            out.extend_from_slice(&[0x01, b's']);
        }
    }
    out
}

/// Dispatch one single-rule post-processor onto a canonical frame.
pub fn apply_single_violation(canon: &[u8], violation: RuleViolation) -> Vec<u8> {
    match violation {
        RuleViolation::None => canon.to_vec(),
        RuleViolation::NonMinimalVarint => post_non_minimal_varint(canon),
        RuleViolation::UnsortedDict => post_unsorted_dict(canon),
        RuleViolation::DuplicateDictKey => post_duplicate_dict_key(canon),
        RuleViolation::NonCanonicalFloat(k) => post_non_canonical_float(canon, k),
        RuleViolation::NonCanonicalInt(v) => post_non_canonical_int(canon, v),
        RuleViolation::NonCanonicalUint(v) => post_non_canonical_uint(canon, v),
        RuleViolation::NonCanonicalFlags(f) => post_non_canonical_flags(canon, f),
        RuleViolation::UnsortedMapKeys => post_unsorted_map_keys(canon),
        RuleViolation::UnusedDictKey => post_unused_dict_key(canon),
        RuleViolation::BadDictIndex => post_bad_dict_index(canon),
        RuleViolation::ReservedTag(t) => post_reserved_tag(canon, t),
        RuleViolation::TrailingBytes(n) => post_trailing_bytes(canon, n),
        RuleViolation::MaxDepth(d) => post_max_depth(canon, d),
        RuleViolation::Truncate(c) => post_truncate(canon, c),
        RuleViolation::InvalidUtf8 => post_invalid_utf8(canon),
        RuleViolation::LengthLie(k) => post_length_lie(canon, k),
    }
}
