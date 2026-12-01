//! C-ABI FFI surface (`libcowrie_core.so` / `cowrie.h`) for C++, CUDA (`llama.cpp`, `Eureka`),
//! Swift/Metal, and Python (`ctypes`) consumers linking directly against one audited Rust core.
//! Every `extern "C"` entrypoint is guarded by `catch_unwind` so panics never unwind across FFI.

#[cfg(unix)]
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::panic::{catch_unwind, AssertUnwindSafe};
#[cfg(unix)]
use std::path::Path;
use std::ptr;

use crate::canonical::{
    decode_frame_strict, encode_frame, parse_json_to_value, value_to_compact_json,
    verify_frame_zero_alloc,
};
use crate::ed25519::{
    action_from_code, canonical_args_hash_json, ed25519_public_key, ed25519_sign,
    ed25519_verify_strict, CapabilityTokenV2, DeclassificationToken,
};
use crate::evidence::verify_evidence_bundle_offline;
#[cfg(all(unix, feature = "ivf"))]
use crate::ivf::{ColocatedIvfReader, IvfSearchHit};
use crate::lens::{
    alpha_handle, extract_field_json, project_r0, project_r1, project_r2, project_r2_compact,
    project_r3, project_virtual_atlas, query_frame_slice,
};
use crate::sha256::{content_address, to_hex};
use crate::shard::{
    build_shard_16kb, resolved_frame_cid, verify_shard_and_localize, verify_statepage_bytes,
};
#[cfg(unix)]
use crate::shard::{fingerprint_model_file, save_statepage_atomic_ext, MappedStatePage};
use crate::trust::{is_tainted, propagate_authority};
#[cfg(unix)]
use crate::wal::WalStore;
#[cfg(all(unix, feature = "zonemap"))]
use crate::zonemap::ZonedShardReader;
use crate::CowrieError;

#[inline]
fn ffi_code<F: FnOnce() -> c_int>(f: F) -> c_int {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(rc) => rc,
        Err(_) => CowrieError::Internal.code(),
    }
}

/// Opaque buffer owned by Rust; free with `cowrie_buf_free`.
#[repr(C)]
pub struct CowrieBuf {
    pub data: *mut u8,
    pub len: usize,
    pub cap: usize,
}

impl CowrieBuf {
    fn from_vec(mut v: Vec<u8>) -> Self {
        let b = Self {
            data: v.as_mut_ptr(),
            len: v.len(),
            cap: v.capacity(),
        };
        std::mem::forget(v);
        b
    }

    fn from_string(s: String) -> Self {
        Self::from_vec(s.into_bytes())
    }

    fn empty() -> Self {
        Self {
            data: ptr::null_mut(),
            len: 0,
            cap: 0,
        }
    }
}

/// Allocate `len` zeroed, 8-byte aligned bytes in Rust/WASM linear memory (free with `cowrie_wasm_free`).
#[no_mangle]
pub extern "C" fn cowrie_wasm_alloc(len: usize) -> *mut u8 {
    if len == 0 {
        return ptr::null_mut();
    }
    let Ok(layout) = std::alloc::Layout::from_size_align(len, 8) else {
        return ptr::null_mut();
    };
    unsafe { std::alloc::alloc_zeroed(layout) }
}

/// Free a buffer previously allocated by `cowrie_wasm_alloc(len)`.
#[no_mangle]
pub unsafe extern "C" fn cowrie_wasm_free(data: *mut u8, len: usize) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !data.is_null() && len > 0 {
            if let Ok(layout) = std::alloc::Layout::from_size_align(len, 8) {
                std::alloc::dealloc(data, layout);
            }
        }
    }));
}

/// Free a buffer returned by any `cowrie_*` FFI call.
#[no_mangle]
pub unsafe extern "C" fn cowrie_buf_free(buf: CowrieBuf) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !buf.data.is_null() && buf.cap > 0 {
            let _ = Vec::from_raw_parts(buf.data, buf.len, buf.cap);
        }
    }));
}

/// Map a `CowrieError` integer status code to its static `ERR_*` C-string name.
#[no_mangle]
pub extern "C" fn cowrie_err_name(code: c_int) -> *const c_char {
    let s: &'static [u8] = match code {
        0 => b"OK\0",
        1 => b"ERR_TRUNCATED\0",
        2 => b"ERR_BAD_MAGIC\0",
        3 => b"ERR_UNSUPPORTED_VER\0",
        4 => b"ERR_NON_CANONICAL_FLAGS\0",
        5 => b"ERR_NON_CANONICAL_VARINT\0",
        6 => b"ERR_NON_CANONICAL_INT\0",
        7 => b"ERR_NON_CANONICAL_UINT\0",
        8 => b"ERR_NON_CANONICAL_FLOAT\0",
        9 => b"ERR_DUPLICATE_KEY\0",
        10 => b"ERR_UNSORTED_DICT\0",
        11 => b"ERR_UNSORTED_MAP_KEYS\0",
        12 => b"ERR_INVALID_UTF8\0",
        13 => b"ERR_BAD_DICT_INDEX\0",
        14 => b"ERR_UNUSED_DICT_KEY\0",
        15 => b"ERR_RESERVED_TAG\0",
        16 => b"ERR_TRAILING_BYTES\0",
        17 => b"ERR_MAX_DEPTH\0",
        18 => b"ERR_ALLOC_LIMIT\0",
        19 => b"ERR_UNALIGNED_ARENA\0",
        20 => b"ERR_NON_ZERO_PAD\0",
        21 => b"ERR_CORRUPT_TRAILER\0",
        22 => b"ERR_ROOT_MISMATCH\0",
        23 => b"ERR_MODEL_MISMATCH\0",
        24 => b"ERR_STATEPAGE_HASH_MISMATCH\0",
        25 => b"ERR_TAINTED_EXECUTION_BLOCKED\0",
        26 => b"ERR_INVALID_JSON\0",
        27 => b"ERR_INVALID_CONTRACT\0",
        28 => b"ERR_IO\0",
        29 => b"ERR_KV_QUANT_MISMATCH\0",
        30 => b"ERR_SSM_DTYPE_MISMATCH\0",
        31 => b"ERR_RUNTIME_MISMATCH\0",
        32 => b"ERR_AUTH_MAC_MISMATCH\0",
        33 => b"ERR_INTERNAL\0",
        _ => b"ERR_UNKNOWN\0",
    };
    s.as_ptr() as *const c_char
}

/// Zero-allocation strict canonical `COWR` frame verifier. Returns 0 (`OK`) or exact `ERR_*` code.
#[no_mangle]
pub unsafe extern "C" fn cowrie_frame_verify(
    data: *const u8,
    len: usize,
    out_auth: *mut u8,
    out_epi: *mut u8,
    out_cid_34: *mut u8,
) -> c_int {
    ffi_code(|| {
        if data.is_null() && len > 0 {
            return CowrieError::Truncated.code();
        }
        let slice = if len == 0 { &[] } else { std::slice::from_raw_parts(data, len) };
        match verify_frame_zero_alloc(slice) {
            Ok((authority, epistemic)) => {
                if !out_auth.is_null() {
                    *out_auth = authority;
                }
                if !out_epi.is_null() {
                    *out_epi = epistemic;
                }
                if !out_cid_34.is_null() {
                    let cid = content_address(slice);
                    ptr::copy_nonoverlapping(cid.as_ptr(), out_cid_34, 34);
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

/// Encode a UTF-8 JSON string into a canonical `COWR` binary frame.
#[no_mangle]
pub unsafe extern "C" fn cowrie_encode_json(
    json_utf8: *const u8,
    json_len: usize,
    authority: u8,
    epistemic: u8,
    out_buf: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if out_buf.is_null() || (json_utf8.is_null() && json_len > 0) {
            return CowrieError::InvalidJson.code();
        }
        *out_buf = CowrieBuf::empty();
        let raw = if json_len == 0 { &[] } else { std::slice::from_raw_parts(json_utf8, json_len) };
        let s = match std::str::from_utf8(raw) {
            Ok(s) => s,
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let val = match parse_json_to_value(s) {
            Ok(v) => v,
            Err(e) => return e.code(),
        };
        match encode_frame(&val, authority, epistemic) {
            Ok(wire) => {
                *out_buf = CowrieBuf::from_vec(wire);
                0
            }
            Err(e) => e.code(),
        }
    })
}

/// Decode a strict canonical `COWR` frame into minified JSON UTF-8.
#[no_mangle]
pub unsafe extern "C" fn cowrie_decode_to_json(
    data: *const u8,
    len: usize,
    out_buf: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if out_buf.is_null() || (data.is_null() && len > 0) {
            return CowrieError::Truncated.code();
        }
        *out_buf = CowrieBuf::empty();
        let slice = if len == 0 { &[] } else { std::slice::from_raw_parts(data, len) };
        match decode_frame_strict(slice) {
            Ok(dec) => {
                *out_buf = CowrieBuf::from_string(value_to_compact_json(&dec.value));
                0
            }
            Err(e) => e.code(),
        }
    })
}

/// Project a canonical `COWR` frame into a deterministic lens (`tier`: 0=R0, 1=R1, 2=R2, 3=R3 lossless).
/// Any `tier > 3` fails closed with `ERR_INVALID_CONTRACT`.
#[no_mangle]
pub unsafe extern "C" fn cowrie_project_lens(
    frame_data: *const u8,
    frame_len: usize,
    tier: u8,
    tensor_count: usize,
    out_buf: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if out_buf.is_null() || (frame_data.is_null() && frame_len > 0) {
            return CowrieError::Truncated.code();
        }
        *out_buf = CowrieBuf::empty();
        if tier > 3 {
            return CowrieError::InvalidContract.code();
        }
        let slice = if frame_len == 0 { &[] } else { std::slice::from_raw_parts(frame_data, frame_len) };
        let dec = match decode_frame_strict(slice) {
            Ok(d) => d,
            Err(e) => return e.code(),
        };
        let rendered = match tier {
            0 => project_r0(slice, &dec, tensor_count),
            1 => project_r1(slice, &dec),
            2 => project_r2(slice, &dec),
            3 => project_r3(slice, &dec),
            _ => return CowrieError::InvalidContract.code(),
        };
        *out_buf = CowrieBuf::from_string(rendered);
        0
    })
}

/// Project a canonical `COWR` frame into the trust-tiered `R2-Compact` lens (B2-a):
/// clean `SYS_POLICY`/`VERIFIED_TOOL` frames receive a compact single-line header, while
/// untrusted, model-synthesized, or tainted frames fail closed to the full Mealy-escaped `R2` fence.
#[no_mangle]
pub unsafe extern "C" fn cowrie_project_r2_compact(
    frame_data: *const u8,
    frame_len: usize,
    out_buf: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if out_buf.is_null() || (frame_data.is_null() && frame_len > 0) {
            return CowrieError::Truncated.code();
        }
        *out_buf = CowrieBuf::empty();
        let slice = if frame_len == 0 { &[] } else { std::slice::from_raw_parts(frame_data, frame_len) };
        let dec = match decode_frame_strict(slice) {
            Ok(d) => d,
            Err(e) => return e.code(),
        };
        *out_buf = CowrieBuf::from_string(project_r2_compact(slice, &dec));
        0
    })
}

/// Strictly verify a `COWR` frame and extract the exact value at `path` (RFC 6901 `/a/0/b` or `a[0].b`)
/// as lossless typed JSON.
#[no_mangle]
pub unsafe extern "C" fn cowrie_extract_field(
    frame_data: *const u8,
    frame_len: usize,
    path_utf8: *const u8,
    path_len: usize,
    out_buf: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if out_buf.is_null()
            || (frame_data.is_null() && frame_len > 0)
            || (path_utf8.is_null() && path_len > 0)
        {
            return CowrieError::Truncated.code();
        }
        *out_buf = CowrieBuf::empty();
        let fslice = if frame_len == 0 { &[] } else { std::slice::from_raw_parts(frame_data, frame_len) };
        let pslice = if path_len == 0 { &[] } else { std::slice::from_raw_parts(path_utf8, path_len) };
        let path_str = match std::str::from_utf8(pslice) {
            Ok(s) => s,
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        match extract_field_json(fslice, path_str) {
            Ok(rendered) => {
                *out_buf = CowrieBuf::from_string(rendered);
                0
            }
            Err(e) => e.code(),
        }
    })
}

/// Format the deterministic 10-letter 47-bit `Alpha32` handle (`@abcdefghij`, 11 bytes + NUL)
/// from a 34-byte SHA-256 multihash CID.
#[no_mangle]
pub unsafe extern "C" fn cowrie_alpha_handle(
    cid_34: *const u8,
    out_handle_12: *mut c_char,
) -> c_int {
    ffi_code(|| {
        if cid_34.is_null() || out_handle_12.is_null() {
            return CowrieError::Truncated.code();
        }
        let cid: [u8; 34] = std::slice::from_raw_parts(cid_34, 34).try_into().unwrap();
        let handle = alpha_handle(&cid);
        let bytes = handle.as_bytes();
        if bytes.len() != 11 {
            return CowrieError::Internal.code();
        }
        ptr::copy_nonoverlapping(bytes.as_ptr(), out_handle_12 as *mut u8, 11);
        *out_handle_12.add(11) = 0;
        0
    })
}

/// Project a canonical `COWR` frame into a bounded pre-append virtualization atlas (`B2-b`),
/// automatically Mealy-fenced whenever the frame is untrusted or tainted.
#[no_mangle]
pub unsafe extern "C" fn cowrie_project_virtual_atlas(
    frame_data: *const u8,
    frame_len: usize,
    max_chars: usize,
    out_buf: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if out_buf.is_null() || (frame_data.is_null() && frame_len > 0) {
            return CowrieError::Truncated.code();
        }
        *out_buf = CowrieBuf::empty();
        let slice = if frame_len == 0 { &[] } else { std::slice::from_raw_parts(frame_data, frame_len) };
        let dec = match decode_frame_strict(slice) {
            Ok(d) => d,
            Err(e) => return e.code(),
        };
        let cap = if max_chars == 0 { 1800 } else { max_chars };
        *out_buf = CowrieBuf::from_string(project_virtual_atlas(slice, &dec, cap));
        0
    })
}

/// Bounded `cowrie_get` slice query over a canonical `COWR` frame (`pointer`, `grep`, 1-based
/// inclusive `line_start..=line_end`, char `offset`, `max_chars`). Pass `0` for omitted lengths
/// or `line_start == 0` when no line range is requested.
#[no_mangle]
pub unsafe extern "C" fn cowrie_query_frame_slice(
    frame_data: *const u8,
    frame_len: usize,
    pointer_utf8: *const u8,
    pointer_len: usize,
    grep_utf8: *const u8,
    grep_len: usize,
    line_start: usize,
    line_end: usize,
    offset: usize,
    max_chars: usize,
    out_buf: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if out_buf.is_null()
            || (frame_data.is_null() && frame_len > 0)
            || (pointer_utf8.is_null() && pointer_len > 0)
            || (grep_utf8.is_null() && grep_len > 0)
        {
            return CowrieError::Truncated.code();
        }
        *out_buf = CowrieBuf::empty();
        let fslice = if frame_len == 0 { &[] } else { std::slice::from_raw_parts(frame_data, frame_len) };
        let ptr_opt = if pointer_len == 0 {
            None
        } else {
            let s = match std::str::from_utf8(std::slice::from_raw_parts(pointer_utf8, pointer_len)) {
                Ok(v) => v,
                Err(_) => return CowrieError::InvalidUtf8.code(),
            };
            Some(s)
        };
        let grep_opt = if grep_len == 0 {
            None
        } else {
            let s = match std::str::from_utf8(std::slice::from_raw_parts(grep_utf8, grep_len)) {
                Ok(v) => v,
                Err(_) => return CowrieError::InvalidUtf8.code(),
            };
            Some(s)
        };
        let lines_opt = if line_start > 0 {
            let end = if line_end > 0 { line_end } else { line_start.saturating_add(30) };
            Some((line_start, end))
        } else {
            None
        };
        let cap = if max_chars == 0 { 2400 } else { max_chars };
        match query_frame_slice(fslice, ptr_opt, grep_opt, lines_opt, offset, cap) {
            Ok(rendered) => {
                *out_buf = CowrieBuf::from_string(rendered);
                0
            }
            Err(e) => e.code(),
        }
    })
}

/// Verify a `CWRF` shard buffer (both Plane A frames and Plane C tensor arenas).
#[no_mangle]
pub unsafe extern "C" fn cowrie_shard_verify(
    shard_data: *const u8,
    shard_len: usize,
    out_root_34: *mut u8,
) -> c_int {
    ffi_code(|| {
        if shard_data.is_null() && shard_len > 0 {
            return CowrieError::Truncated.code();
        }
        let slice = if shard_len == 0 { &[] } else { std::slice::from_raw_parts(shard_data, shard_len) };
        match verify_shard_and_localize(slice) {
            Ok(rep) => {
                if !out_root_34.is_null() {
                    ptr::copy_nonoverlapping(rep.computed_root.as_ptr(), out_root_34, 34);
                }
                if rep.ok { 0 } else { CowrieError::RootMismatch.code() }
            }
            Err(e) => e.code(),
        }
    })
}

/// Compute the repack-stable 34-byte resolved content identifier for `frame_idx` inside a verified `CWRF` shard,
/// committing to BOTH the frame descriptor CID and every referenced Plane C tensor's Merkle digest and length.
#[no_mangle]
pub unsafe extern "C" fn cowrie_shard_resolved_frame_cid(
    shard_data: *const u8,
    shard_len: usize,
    frame_idx: usize,
    out_cid_34: *mut u8,
) -> c_int {
    ffi_code(|| {
        if out_cid_34.is_null() || (shard_data.is_null() && shard_len > 0) {
            return CowrieError::Truncated.code();
        }
        let slice = if shard_len == 0 { &[] } else { std::slice::from_raw_parts(shard_data, shard_len) };
        match resolved_frame_cid(slice, frame_idx) {
            Ok(cid) => {
                ptr::copy_nonoverlapping(cid.as_ptr(), out_cid_34, 34);
                0
            }
            Err(e) => e.code(),
        }
    })
}

/// Compute effective derived authority byte (sticky `BIT_TAINTED = 0x80` causal propagation).
#[no_mangle]
pub unsafe extern "C" fn cowrie_propagate_authority(
    base_auth: u8,
    parent_auths: *const u8,
    num_parents: usize,
) -> u8 {
    match catch_unwind(AssertUnwindSafe(|| {
        // [FORMAL-F12] Fail closed if caller supplies a NULL pointer with non-zero parent count.
        if parent_auths.is_null() && num_parents > 0 {
            return base_auth | crate::trust::BIT_TAINTED;
        }
        let parents = if num_parents == 0 {
            &[]
        } else {
            std::slice::from_raw_parts(parent_auths, num_parents)
        };
        propagate_authority(base_auth, parents)
    })) {
        Ok(a) => a,
        Err(_) => base_auth | crate::trust::BIT_TAINTED, // fail closed on panic
    }
}

#[no_mangle]
pub extern "C" fn cowrie_is_tainted(authority: u8) -> u8 {
    if is_tainted(authority) { 1 } else { 0 }
}

#[no_mangle]
pub extern "C" fn cowrie_has_shani() -> u8 {
    if crate::sha256::has_hw_sha256() { 1 } else { 0 }
}

/// Pack a single canonical `COWR` frame into a 16 KB-aligned `CWRF` shard buffer in memory.
#[no_mangle]
pub unsafe extern "C" fn cowrie_shard_pack_single(
    frame_data: *const u8,
    frame_len: usize,
    out_buf: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if out_buf.is_null() || (frame_data.is_null() && frame_len > 0) {
            return CowrieError::Truncated.code();
        }
        *out_buf = CowrieBuf::empty();
        let fb = if frame_len == 0 { &[] } else { std::slice::from_raw_parts(frame_data, frame_len) };
        let _ = match verify_frame_zero_alloc(fb) {
            Ok(x) => x,
            Err(e) => return e.code(),
        };
        let shard = build_shard_16kb(&[fb], &[], 0);
        *out_buf = CowrieBuf::from_vec(shard);
        0
    })
}

/// Pack multiple canonical `COWR` frames into a 16 KB-aligned `CWRF` shard buffer in memory.
#[no_mangle]
pub unsafe extern "C" fn cowrie_shard_pack_many(
    frame_ptrs: *const *const u8,
    frame_lens: *const usize,
    frame_count: usize,
    out_buf: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if out_buf.is_null()
            || frame_count == 0
            || frame_ptrs.is_null()
            || frame_lens.is_null()
        {
            return CowrieError::InvalidContract.code();
        }
        *out_buf = CowrieBuf::empty();
        let ptrs = std::slice::from_raw_parts(frame_ptrs, frame_count);
        let lens = std::slice::from_raw_parts(frame_lens, frame_count);
        let mut frames: Vec<&[u8]> = Vec::with_capacity(frame_count);
        for i in 0..frame_count {
            if ptrs[i].is_null() && lens[i] > 0 {
                return CowrieError::Truncated.code();
            }
            let fb = if lens[i] == 0 {
                &[]
            } else {
                std::slice::from_raw_parts(ptrs[i], lens[i])
            };
            if let Err(e) = verify_frame_zero_alloc(fb) {
                return e.code();
            }
            frames.push(fb);
        }
        let shard = build_shard_16kb(&frames, &[], 0);
        *out_buf = CowrieBuf::from_vec(shard);
        0
    })
}

/// Verify an in-memory `StatePage` byte slice (`CWSP` + optional HMAC + 4 MiB Merkle payload).
#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_verify_bytes(
    data: *const u8,
    len: usize,
    hmac_key: *const u8,
    hmac_len: usize,
    verify_hash: u8,
    out_ctx_tokens: *mut u32,
) -> c_int {
    ffi_code(|| {
        if data.is_null() && len > 0 {
            return CowrieError::Truncated.code();
        }
        // [FORMAL-F15] Fail closed if caller passes NULL hmac_key with non-zero hmac_len.
        if hmac_key.is_null() && hmac_len > 0 {
            return CowrieError::AuthMacMismatch.code();
        }
        // Fail-closed C-ABI contract: `verify_hash == 0` is unconditionally rejected.
        if verify_hash == 0 {
            return CowrieError::InvalidContract.code();
        }
        let slice = if len == 0 { &[] } else { std::slice::from_raw_parts(data, len) };
        let key_opt = if hmac_len > 0 {
            Some(std::slice::from_raw_parts(hmac_key, hmac_len))
        } else {
            None
        };
        match verify_statepage_bytes(slice, key_opt, verify_hash != 0) {
            Ok(meta) => {
                if !out_ctx_tokens.is_null() {
                    *out_ctx_tokens = meta.ctx_tokens;
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

// =========================================================================
// UNIFIED MODEL FINGERPRINTING + STATEPAGE FFI (UNIX MMAP/FS)
// =========================================================================

#[cfg(unix)]
mod unix_sp_ffi {
use super::*;

pub struct CowrieStatePageHandle {
    inner: MappedStatePage,
    model_sha_c: CString,
    doc_cid_c: CString,
    state_sha_c: CString,
}

/// Unified strided 64-hex model fingerprinter (`file_size + 64 x 64 KiB strided windows`, `< 2 ms`).
#[no_mangle]
pub unsafe extern "C" fn cowrie_model_fingerprint(
    path_cstr: *const c_char,
    out_hex_65: *mut c_char,
) -> c_int {
    ffi_code(|| {
        if path_cstr.is_null() || out_hex_65.is_null() {
            return CowrieError::InvalidContract.code();
        }
        let path = match CStr::from_ptr(path_cstr).to_str() {
            Ok(s) => Path::new(s),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        match fingerprint_model_file(path) {
            Ok(hex) => {
                ptr::copy_nonoverlapping(hex.as_ptr(), out_hex_65 as *mut u8, 64);
                *(out_hex_65.add(64)) = 0;
                0
            }
            Err(e) => e.code(),
        }
    })
}

/// Atomically save live model state bytes into a 16 KB-aligned Cowrie `StatePage` shard.
#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_save(
    path_cstr: *const c_char,
    model_sha_cstr: *const c_char,
    doc_cid_cstr: *const c_char,
    ctx_tokens: u32,
    kv_quant: u8,
    ssm_dtype: u8,
    state_data: *const u8,
    state_len: usize,
) -> c_int {
    cowrie_statepage_save_ext(
        path_cstr,
        model_sha_cstr,
        doc_cid_cstr,
        ptr::null(),
        0,
        ctx_tokens,
        kv_quant,
        ssm_dtype,
        state_data,
        state_len,
    )
}

/// Extended atomic `StatePage` save binding `runtime_id` and `layout_ver`.
#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_save_ext(
    path_cstr: *const c_char,
    model_sha_cstr: *const c_char,
    doc_cid_cstr: *const c_char,
    runtime_id_cstr: *const c_char,
    layout_ver: u16,
    ctx_tokens: u32,
    kv_quant: u8,
    ssm_dtype: u8,
    state_data: *const u8,
    state_len: usize,
) -> c_int {
    ffi_code(|| {
        if path_cstr.is_null() || model_sha_cstr.is_null() || doc_cid_cstr.is_null() || (state_data.is_null() && state_len > 0) {
            return CowrieError::InvalidContract.code();
        }
        let path = match CStr::from_ptr(path_cstr).to_str() {
            Ok(s) => Path::new(s),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let model_sha = match CStr::from_ptr(model_sha_cstr).to_str() {
            Ok(s) => s,
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let doc_cid = match CStr::from_ptr(doc_cid_cstr).to_str() {
            Ok(s) => s,
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let runtime_id = if runtime_id_cstr.is_null() {
            ""
        } else {
            match CStr::from_ptr(runtime_id_cstr).to_str() {
                Ok(s) => s,
                Err(_) => return CowrieError::InvalidUtf8.code(),
            }
        };
        let slice = if state_len == 0 { &[] } else { std::slice::from_raw_parts(state_data, state_len) };
        match save_statepage_atomic_ext(
            path,
            model_sha,
            doc_cid,
            runtime_id,
            layout_ver,
            ctx_tokens,
            kv_quant,
            ssm_dtype,
            slice,
            None,
        ) {
            Ok(_) => 0,
            Err(e) => e.code(),
        }
    })
}

/// Extended atomic `StatePage` save with explicit `durable` flag (`1` = fsync file+dir, `0` = atomic rename without fsync).
#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_save_ext_opts(
    path_cstr: *const c_char,
    model_sha_cstr: *const c_char,
    doc_cid_cstr: *const c_char,
    runtime_id_cstr: *const c_char,
    layout_ver: u16,
    ctx_tokens: u32,
    kv_quant: u8,
    ssm_dtype: u8,
    state_data: *const u8,
    state_len: usize,
    durable: u8,
) -> c_int {
    ffi_code(|| {
        if path_cstr.is_null() || model_sha_cstr.is_null() || doc_cid_cstr.is_null() || (state_data.is_null() && state_len > 0) {
            return CowrieError::InvalidContract.code();
        }
        let path = match CStr::from_ptr(path_cstr).to_str() {
            Ok(s) => Path::new(s),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let model_sha = match CStr::from_ptr(model_sha_cstr).to_str() {
            Ok(s) => s,
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let doc_cid = match CStr::from_ptr(doc_cid_cstr).to_str() {
            Ok(s) => s,
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let runtime_id = if runtime_id_cstr.is_null() {
            ""
        } else {
            match CStr::from_ptr(runtime_id_cstr).to_str() {
                Ok(s) => s,
                Err(_) => return CowrieError::InvalidUtf8.code(),
            }
        };
        let slice = if state_len == 0 { &[] } else { std::slice::from_raw_parts(state_data, state_len) };
        match crate::shard::save_statepage_atomic_ext_opts(
            path,
            model_sha,
            doc_cid,
            runtime_id,
            layout_ver,
            ctx_tokens,
            kv_quant,
            ssm_dtype,
            slice,
            None,
            durable != 0,
        ) {
            Ok(_) => 0,
            Err(e) => e.code(),
        }
    })
}

/// Open, `mmap`, strictly verify 16 KB alignment + `model_sha` contract + optional full hash.
#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_open(
    path_cstr: *const c_char,
    expected_model_sha_cstr: *const c_char,
    verify_hash: u8,
    out_handle: *mut *mut CowrieStatePageHandle,
) -> c_int {
    cowrie_statepage_open_full(
        path_cstr,
        expected_model_sha_cstr,
        ptr::null(),
        -1,
        -1,
        verify_hash,
        out_handle,
    )
}

/// Open StatePage enforcing alignment, `model_sha`, optional `kv_quant` (-1 = any), and integrity hash.
#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_open_checked(
    path_cstr: *const c_char,
    expected_model_sha_cstr: *const c_char,
    expected_kv_quant: c_int,
    verify_hash: u8,
    out_handle: *mut *mut CowrieStatePageHandle,
) -> c_int {
    cowrie_statepage_open_full(
        path_cstr,
        expected_model_sha_cstr,
        ptr::null(),
        expected_kv_quant,
        -1,
        verify_hash,
        out_handle,
    )
}

/// Full StatePage opener enforcing `model_sha`, `runtime_id`, `kv_quant`, `ssm_dtype`, file ownership, and HMAC/Merkle.
#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_open_full(
    path_cstr: *const c_char,
    expected_model_sha_cstr: *const c_char,
    expected_runtime_id_cstr: *const c_char,
    expected_kv_quant: c_int,
    expected_ssm_dtype: c_int,
    verify_hash: u8,
    out_handle: *mut *mut CowrieStatePageHandle,
) -> c_int {
    cowrie_statepage_open_strict(
        path_cstr,
        expected_model_sha_cstr,
        ptr::null(),
        expected_runtime_id_cstr,
        expected_kv_quant,
        expected_ssm_dtype,
        verify_hash,
        out_handle,
    )
}

/// Strict StatePage opener enforcing `model_sha`, `doc_cid`, `runtime_id`, `kv_quant`, `ssm_dtype`, ownership, and HMAC/Merkle.
/// Fail-closed C-ABI contract: NULL or empty `expected_model_sha`, `expected_doc_cid`, `expected_runtime_id`,
/// or `verify_hash == 0` are unconditionally rejected with `ERR_INVALID_CONTRACT` (never silently defaulted).
#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_open_strict(
    path_cstr: *const c_char,
    expected_model_sha_cstr: *const c_char,
    expected_doc_cid_cstr: *const c_char,
    expected_runtime_id_cstr: *const c_char,
    expected_kv_quant: c_int,
    expected_ssm_dtype: c_int,
    verify_hash: u8,
    out_handle: *mut *mut CowrieStatePageHandle,
) -> c_int {
    ffi_code(|| {
        if path_cstr.is_null() || out_handle.is_null() {
            return CowrieError::InvalidContract.code();
        }
        *out_handle = ptr::null_mut();
        if verify_hash == 0
            || expected_model_sha_cstr.is_null()
            || expected_doc_cid_cstr.is_null()
            || expected_runtime_id_cstr.is_null()
        {
            return CowrieError::InvalidContract.code();
        }
        let path = match CStr::from_ptr(path_cstr).to_str() {
            Ok(s) if !s.is_empty() => Path::new(s),
            Ok(_) => return CowrieError::InvalidContract.code(),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let exp_model = match CStr::from_ptr(expected_model_sha_cstr).to_str() {
            Ok(s) if !s.is_empty() => s,
            Ok(_) => return CowrieError::InvalidContract.code(),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let exp_doc = match CStr::from_ptr(expected_doc_cid_cstr).to_str() {
            Ok(s) if !s.is_empty() => s,
            Ok(_) => return CowrieError::InvalidContract.code(),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let exp_rt = match CStr::from_ptr(expected_runtime_id_cstr).to_str() {
            Ok(s) if !s.is_empty() => s,
            Ok(_) => return CowrieError::InvalidContract.code(),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        if expected_kv_quant > 255 || expected_ssm_dtype > 255 {
            return CowrieError::InvalidContract.code();
        }
        let exp_kvq = if expected_kv_quant < 0 { None } else { Some(expected_kv_quant as u8) };
        let exp_ssm = if expected_ssm_dtype < 0 { None } else { Some(expected_ssm_dtype as u8) };

        match MappedStatePage::open_verified_strict(
            path,
            Some(exp_model),
            Some(exp_doc),
            Some(exp_rt),
            exp_kvq,
            exp_ssm,
            None,
            true,
        ) {
            Ok(mapped) => {
                // Guaranteed NUL-free by `is_lower_hex_64` in `parse_statepage_meta_with_hmac`,
                // but still handled without `.unwrap()` for zero-panic FFI discipline.
                let Ok(model_sha_c) = CString::new(mapped.meta.model_sha.as_str()) else {
                    return CowrieError::InvalidContract.code();
                };
                let Ok(doc_cid_c) = CString::new(mapped.meta.doc_cid.as_str()) else {
                    return CowrieError::InvalidContract.code();
                };
                let Ok(state_sha_c) = CString::new(mapped.meta.state_sha.as_str()) else {
                    return CowrieError::InvalidContract.code();
                };
                let h = Box::new(CowrieStatePageHandle {
                    inner: mapped,
                    model_sha_c,
                    doc_cid_c,
                    state_sha_c,
                });
                *out_handle = Box::into_raw(h);
                0
            }
            Err(e) => e.code(),
        }
    })
}

/// Read-only O(1) StatePage metadata + HMAC + pin probe (reads ONLY Page 0 + 94B EOF footer via `pread`).
/// NEVER mmaps or exposes payload bytes; intended strictly for scheduler cache-hit checks before
/// `cowrie_statepage_open_strict` performs full Merkle payload verification in the worker load path.
#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_probe_header(
    path_cstr: *const c_char,
    expected_model_sha_cstr: *const c_char,
    expected_doc_cid_cstr: *const c_char,
    expected_runtime_id_cstr: *const c_char,
    expected_kv_quant: c_int,
    expected_ssm_dtype: c_int,
    out_ctx_tokens: *mut u32,
    out_state_len: *mut u64,
) -> c_int {
    ffi_code(|| {
        if path_cstr.is_null()
            || expected_model_sha_cstr.is_null()
            || expected_doc_cid_cstr.is_null()
            || expected_runtime_id_cstr.is_null()
        {
            return CowrieError::InvalidContract.code();
        }
        let path = match CStr::from_ptr(path_cstr).to_str() {
            Ok(s) if !s.is_empty() => Path::new(s),
            Ok(_) => return CowrieError::InvalidContract.code(),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let exp_model = match CStr::from_ptr(expected_model_sha_cstr).to_str() {
            Ok(s) if !s.is_empty() => s,
            Ok(_) => return CowrieError::InvalidContract.code(),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let exp_doc = match CStr::from_ptr(expected_doc_cid_cstr).to_str() {
            Ok(s) if !s.is_empty() => s,
            Ok(_) => return CowrieError::InvalidContract.code(),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let exp_rt = match CStr::from_ptr(expected_runtime_id_cstr).to_str() {
            Ok(s) if !s.is_empty() => s,
            Ok(_) => return CowrieError::InvalidContract.code(),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        if expected_kv_quant > 255 || expected_ssm_dtype > 255 {
            return CowrieError::InvalidContract.code();
        }
        let exp_kvq = if expected_kv_quant < 0 { None } else { Some(expected_kv_quant as u8) };
        let exp_ssm = if expected_ssm_dtype < 0 { None } else { Some(expected_ssm_dtype as u8) };

        match crate::shard::probe_statepage_header_strict(
            path,
            Some(exp_model),
            Some(exp_doc),
            Some(exp_rt),
            exp_kvq,
            exp_ssm,
            None,
        ) {
            Ok(meta) => {
                if !out_ctx_tokens.is_null() {
                    *out_ctx_tokens = meta.ctx_tokens;
                }
                if !out_state_len.is_null() {
                    *out_state_len = meta.state_len;
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_data(handle: *const CowrieStatePageHandle) -> *const u8 {
    if handle.is_null() { return ptr::null(); }
    (*handle).inner.state_ptr()
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_len(handle: *const CowrieStatePageHandle) -> usize {
    if handle.is_null() { return 0; }
    (*handle).inner.meta.state_len as usize
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_ctx_tokens(handle: *const CowrieStatePageHandle) -> u32 {
    if handle.is_null() { return 0; }
    (*handle).inner.meta.ctx_tokens
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_kv_quant(handle: *const CowrieStatePageHandle) -> u8 {
    if handle.is_null() { return 0; }
    (*handle).inner.meta.kv_quant
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_ssm_dtype(handle: *const CowrieStatePageHandle) -> u8 {
    if handle.is_null() { return 0; }
    (*handle).inner.meta.ssm_dtype
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_hmac_verified(handle: *const CowrieStatePageHandle) -> u8 {
    if handle.is_null() { return 0; }
    if (*handle).inner.meta.hmac_present { 1 } else { 0 }
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_hash_mode(handle: *const CowrieStatePageHandle) -> u8 {
    if handle.is_null() { return 0; }
    (*handle).inner.meta.hash_mode
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_model_sha(handle: *const CowrieStatePageHandle) -> *const c_char {
    if handle.is_null() { return ptr::null(); }
    (*handle).model_sha_c.as_ptr()
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_doc_cid(handle: *const CowrieStatePageHandle) -> *const c_char {
    if handle.is_null() { return ptr::null(); }
    (*handle).doc_cid_c.as_ptr()
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_state_sha(handle: *const CowrieStatePageHandle) -> *const c_char {
    if handle.is_null() { return ptr::null(); }
    (*handle).state_sha_c.as_ptr()
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_statepage_close(handle: *mut CowrieStatePageHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !handle.is_null() {
            let _ = Box::from_raw(handle);
        }
    }));
}

} // mod unix_sp_ffi
#[cfg(unix)]
pub use unix_sp_ffi::*;

/// Helper: SHA-256 hex of arbitrary bytes (64 hex chars + NUL written into `out_hex_65`).
#[no_mangle]
pub unsafe extern "C" fn cowrie_sha256_hex(data: *const u8, len: usize, out_hex_65: *mut c_char) -> c_int {
    ffi_code(|| {
        if out_hex_65.is_null() || (data.is_null() && len > 0) {
            return CowrieError::Truncated.code();
        }
        let slice = if len == 0 { &[] } else { std::slice::from_raw_parts(data, len) };
        let hex = to_hex(&crate::sha256::sha256(slice));
        ptr::copy_nonoverlapping(hex.as_ptr(), out_hex_65 as *mut u8, 64);
        *(out_hex_65.add(64)) = 0;
        0
    })
}

// =========================================================================
// CO-LOCATED 16 KB IVF-INT8 (`CWIV`) C-ABI
// =========================================================================

#[cfg(all(unix, feature = "ivf"))]
mod unix_ivf_ffi {
use super::*;

pub struct CowrieIvfHandle {
    inner: ColocatedIvfReader,
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_ivf_open(
    path_cstr: *const c_char,
    out_handle: *mut *mut CowrieIvfHandle,
) -> c_int {
    ffi_code(|| {
        if path_cstr.is_null() || out_handle.is_null() {
            return CowrieError::InvalidContract.code();
        }
        *out_handle = ptr::null_mut();
        let path = match CStr::from_ptr(path_cstr).to_str() {
            Ok(s) => Path::new(s),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        match ColocatedIvfReader::open(path) {
            Ok(reader) => {
                *out_handle = Box::into_raw(Box::new(CowrieIvfHandle { inner: reader }));
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_ivf_search_trusted(
    handle: *const CowrieIvfHandle,
    query_i8: *const i8,
    query_dim: usize,
    nprobe: usize,
    top_k: usize,
    conf_thresh: f32,
    out_hits: *mut IvfSearchHit,
    max_hits: usize,
    out_hit_count: *mut usize,
    out_bytes_read: *mut usize,
) -> c_int {
    ffi_code(|| {
        if handle.is_null() || query_i8.is_null() || out_hit_count.is_null() || (out_hits.is_null() && max_hits > 0) {
            return CowrieError::InvalidContract.code();
        }
        *out_hit_count = 0;
        if !out_bytes_read.is_null() {
            *out_bytes_read = 0;
        }
        let q = std::slice::from_raw_parts(query_i8, query_dim);
        let want = top_k.min(max_hits);
        match (*handle).inner.search_trusted(q, nprobe, want, conf_thresh) {
            Ok((hits, bread)) => {
                let n = hits.len().min(max_hits);
                if n > 0 {
                    ptr::copy_nonoverlapping(hits.as_ptr(), out_hits, n);
                }
                *out_hit_count = n;
                if !out_bytes_read.is_null() {
                    *out_bytes_read = bread;
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_ivf_close(handle: *mut CowrieIvfHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !handle.is_null() {
            let _ = Box::from_raw(handle);
        }
    }));
}

} // mod unix_ivf_ffi
#[cfg(all(unix, feature = "ivf"))]
pub use unix_ivf_ffi::*;

// =========================================================================
// ED25519 DECLASSIFICATION, FRAMED WAL, & ZONE-MAP SHARDS C-ABI (v1.2)
// =========================================================================

#[no_mangle]
pub unsafe extern "C" fn cowrie_ed25519_pubkey(
    seed_32: *const u8,
    out_pubkey_32: *mut u8,
) -> c_int {
    ffi_code(|| {
        if seed_32.is_null() || out_pubkey_32.is_null() {
            return CowrieError::InvalidContract.code();
        }
        let seed: &[u8; 32] = std::slice::from_raw_parts(seed_32, 32).try_into().unwrap();
        let pk = ed25519_public_key(seed);
        ptr::copy_nonoverlapping(pk.as_ptr(), out_pubkey_32, 32);
        0
    })
}

/// Sign an arbitrary domain-separated byte message using RFC 8032 Ed25519.
#[no_mangle]
pub unsafe extern "C" fn cowrie_ed25519_sign_msg(
    seed_32: *const u8,
    msg: *const u8,
    msg_len: usize,
    out_sig_64: *mut u8,
) -> c_int {
    ffi_code(|| {
        if seed_32.is_null() || out_sig_64.is_null() || (msg.is_null() && msg_len > 0) {
            return CowrieError::InvalidContract.code();
        }
        let seed: &[u8; 32] = std::slice::from_raw_parts(seed_32, 32).try_into().unwrap();
        let slice = if msg_len == 0 {
            &[]
        } else {
            std::slice::from_raw_parts(msg, msg_len)
        };
        let sig = ed25519_sign(seed, slice);
        ptr::copy_nonoverlapping(sig.as_ptr(), out_sig_64, 64);
        0
    })
}

/// Strictly verify an RFC 8032 Ed25519 signature over an arbitrary domain-separated byte message.
#[no_mangle]
pub unsafe extern "C" fn cowrie_ed25519_verify_msg(
    pubkey_32: *const u8,
    msg: *const u8,
    msg_len: usize,
    sig_64: *const u8,
) -> c_int {
    ffi_code(|| {
        if pubkey_32.is_null() || sig_64.is_null() || (msg.is_null() && msg_len > 0) {
            return CowrieError::InvalidContract.code();
        }
        let pk: &[u8; 32] = std::slice::from_raw_parts(pubkey_32, 32).try_into().unwrap();
        let sig: &[u8; 64] = std::slice::from_raw_parts(sig_64, 64).try_into().unwrap();
        let slice = if msg_len == 0 {
            &[]
        } else {
            std::slice::from_raw_parts(msg, msg_len)
        };
        if ed25519_verify_strict(pk, slice, sig) {
            0
        } else {
            CowrieError::AuthMacMismatch.code()
        }
    })
}

/// Offline-verify a portable `CWRF` `EvidenceBundle` shard against a pinned 32-byte tenant root
/// Ed25519 pubkey (and optional 34-byte expected Merkle root). Writes a JSON report to `*out_json`.
#[no_mangle]
pub unsafe extern "C" fn cowrie_evidence_verify_bundle(
    bundle_ptr: *const u8,
    bundle_len: usize,
    root_pubkey_32: *const u8,
    expected_merkle_34_or_null: *const u8,
    out_json: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if !out_json.is_null() {
            *out_json = CowrieBuf::empty();
        }
        if bundle_ptr.is_null() || bundle_len == 0 || root_pubkey_32.is_null() {
            return CowrieError::InvalidContract.code();
        }
        let shard = std::slice::from_raw_parts(bundle_ptr, bundle_len);
        let root_pk: &[u8; 32] = std::slice::from_raw_parts(root_pubkey_32, 32).try_into().unwrap();
        let exp_merkle = if expected_merkle_34_or_null.is_null() {
            None
        } else {
            let mut r = [0u8; 34];
            r.copy_from_slice(std::slice::from_raw_parts(expected_merkle_34_or_null, 34));
            Some(r)
        };
        match verify_evidence_bundle_offline(shard, root_pk, exp_merkle.as_ref()) {
            Ok(report) => {
                if !out_json.is_null() {
                    *out_json = CowrieBuf::from_string(report.to_json_string());
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_declassify_sign(
    seed_32: *const u8,
    target_cid_34: *const u8,
    action_code: u8,
    expiry_unix_secs: u64,
    out_sig_64: *mut u8,
) -> c_int {
    ffi_code(|| {
        if seed_32.is_null() || target_cid_34.is_null() || out_sig_64.is_null() {
            return CowrieError::InvalidContract.code();
        }
        let Some(act) = action_from_code(action_code) else {
            return CowrieError::InvalidContract.code();
        };
        let seed: &[u8; 32] = std::slice::from_raw_parts(seed_32, 32).try_into().unwrap();
        let mut cid = [0u8; 34];
        cid.copy_from_slice(std::slice::from_raw_parts(target_cid_34, 34));
        let tok = DeclassificationToken::sign(seed, cid, act, expiry_unix_secs);
        ptr::copy_nonoverlapping(tok.signature.as_ptr(), out_sig_64, 64);
        0
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_declassify_verify(
    pubkey_32: *const u8,
    target_cid_34: *const u8,
    action_code: u8,
    expiry_unix_secs: u64,
    sig_64: *const u8,
    now_unix_secs: u64,
) -> c_int {
    ffi_code(|| {
        if pubkey_32.is_null() || target_cid_34.is_null() || sig_64.is_null() {
            return CowrieError::InvalidContract.code();
        }
        let Some(act) = action_from_code(action_code) else {
            return CowrieError::InvalidContract.code();
        };
        let pk: &[u8; 32] = std::slice::from_raw_parts(pubkey_32, 32).try_into().unwrap();
        let mut cid = [0u8; 34];
        cid.copy_from_slice(std::slice::from_raw_parts(target_cid_34, 34));
        let mut sig = [0u8; 64];
        sig.copy_from_slice(std::slice::from_raw_parts(sig_64, 64));
        let tok = DeclassificationToken {
            target_cid: cid,
            action: act,
            expiry_unix_secs,
            signature: sig,
        };
        match tok.verify(pk, act, now_unix_secs) {
            Ok(()) => 0,
            Err(e) => e.code(),
        }
    })
}

/// Compute the deterministic 32-byte session taint root (`SHA-256("COWRIE_TAINT_SET_V1\0" || sorted_unique_cids)`)
/// and/or its 34-byte domain-separated CID (`0x53 0x20 || root_32`) over `cid_count` concatenated 34-byte CIDs.
#[no_mangle]
pub unsafe extern "C" fn cowrie_session_taint_root(
    cids_34_flat: *const u8,
    cid_count: usize,
    out_root_32: *mut u8,
    out_root_cid_34: *mut u8,
) -> c_int {
    ffi_code(|| {
        if cids_34_flat.is_null()
            || cid_count == 0
            || (out_root_32.is_null() && out_root_cid_34.is_null())
        {
            return CowrieError::InvalidContract.code();
        }
        let Some(total_bytes) = cid_count.checked_mul(34) else {
            return CowrieError::AllocLimit.code();
        };
        let raw = std::slice::from_raw_parts(cids_34_flat, total_bytes);
        let mut cids = Vec::with_capacity(cid_count);
        for chunk in raw.chunks_exact(34) {
            let mut c = [0u8; 34];
            c.copy_from_slice(chunk);
            cids.push(c);
        }
        let root_32 = crate::ed25519::compute_session_taint_root(&cids);
        if !out_root_32.is_null() {
            ptr::copy_nonoverlapping(root_32.as_ptr(), out_root_32, 32);
        }
        if !out_root_cid_34.is_null() {
            let mut cid_34 = [0u8; 34];
            cid_34[0] = crate::ed25519::TAINT_SET_CID_PREFIX[0];
            cid_34[1] = crate::ed25519::TAINT_SET_CID_PREFIX[1];
            cid_34[2..34].copy_from_slice(&root_32);
            ptr::copy_nonoverlapping(cid_34.as_ptr(), out_root_cid_34, 34);
        }
        0
    })
}

/// Compute the canonical 32-byte SHA-256 hash of a tool's JSON arguments (stripping `_cowrie_*` control keys).
#[no_mangle]
pub unsafe extern "C" fn cowrie_canonical_args_hash(
    args_json_utf8: *const u8,
    args_json_len: usize,
    out_hash_32: *mut u8,
) -> c_int {
    ffi_code(|| {
        if out_hash_32.is_null() || (args_json_utf8.is_null() && args_json_len > 0) {
            return CowrieError::InvalidContract.code();
        }
        let slice = if args_json_len == 0 {
            &[]
        } else {
            std::slice::from_raw_parts(args_json_utf8, args_json_len)
        };
        match canonical_args_hash_json(slice) {
            Ok(h) => {
                ptr::copy_nonoverlapping(h.as_ptr(), out_hash_32, 32);
                0
            }
            Err(e) => e.code(),
        }
    })
}

/// Sign a Capability V2 token (`COWRIE_CAP_V2\0`) bound to target CID, action, tool name, canonical args hash,
/// destination/audience, session id, issued_at, short expiry, and single-use 16-byte nonce.
#[no_mangle]
pub unsafe extern "C" fn cowrie_cap_v2_sign(
    seed_32: *const u8,
    target_cid_34: *const u8,
    action_code: u8,
    tool_utf8: *const u8,
    tool_len: usize,
    args_hash_32: *const u8,
    dest_utf8: *const u8,
    dest_len: usize,
    sess_utf8: *const u8,
    sess_len: usize,
    issued_at_unix_secs: u64,
    expiry_unix_secs: u64,
    nonce_16: *const u8,
    out_sig_64: *mut u8,
) -> c_int {
    ffi_code(|| {
        if seed_32.is_null()
            || target_cid_34.is_null()
            || args_hash_32.is_null()
            || nonce_16.is_null()
            || out_sig_64.is_null()
            || tool_utf8.is_null()
            || tool_len == 0
            || dest_utf8.is_null()
            || dest_len == 0
            || sess_utf8.is_null()
            || sess_len == 0
        {
            return CowrieError::InvalidContract.code();
        }
        let Some(act) = action_from_code(action_code) else {
            return CowrieError::InvalidContract.code();
        };
        let Ok(tool) = std::str::from_utf8(std::slice::from_raw_parts(tool_utf8, tool_len)) else {
            return CowrieError::InvalidUtf8.code();
        };
        let Ok(dest) = std::str::from_utf8(std::slice::from_raw_parts(dest_utf8, dest_len)) else {
            return CowrieError::InvalidUtf8.code();
        };
        let Ok(sess) = std::str::from_utf8(std::slice::from_raw_parts(sess_utf8, sess_len)) else {
            return CowrieError::InvalidUtf8.code();
        };
        let seed: &[u8; 32] = std::slice::from_raw_parts(seed_32, 32).try_into().unwrap();
        let mut cid = [0u8; 34];
        cid.copy_from_slice(std::slice::from_raw_parts(target_cid_34, 34));
        let mut ahash = [0u8; 32];
        ahash.copy_from_slice(std::slice::from_raw_parts(args_hash_32, 32));
        let mut nonce = [0u8; 16];
        nonce.copy_from_slice(std::slice::from_raw_parts(nonce_16, 16));
        match CapabilityTokenV2::sign(
            seed,
            cid,
            act,
            tool,
            ahash,
            dest,
            sess,
            issued_at_unix_secs,
            expiry_unix_secs,
            nonce,
        ) {
            Ok(tok) => {
                ptr::copy_nonoverlapping(tok.signature.as_ptr(), out_sig_64, 64);
                0
            }
            Err(e) => e.code(),
        }
    })
}

/// Strictly verify a Capability V2 token (`COWRIE_CAP_V2\0`) against all bound call parameters and TTL limits.
#[no_mangle]
pub unsafe extern "C" fn cowrie_cap_v2_verify(
    pubkey_32: *const u8,
    target_cid_34: *const u8,
    action_code: u8,
    tool_utf8: *const u8,
    tool_len: usize,
    args_hash_32: *const u8,
    dest_utf8: *const u8,
    dest_len: usize,
    sess_utf8: *const u8,
    sess_len: usize,
    issued_at_unix_secs: u64,
    expiry_unix_secs: u64,
    nonce_16: *const u8,
    sig_64: *const u8,
    now_unix_secs: u64,
    max_ttl_secs: u64,
) -> c_int {
    ffi_code(|| {
        if pubkey_32.is_null()
            || target_cid_34.is_null()
            || args_hash_32.is_null()
            || nonce_16.is_null()
            || sig_64.is_null()
            || tool_utf8.is_null()
            || tool_len == 0
            || dest_utf8.is_null()
            || dest_len == 0
            || sess_utf8.is_null()
            || sess_len == 0
        {
            return CowrieError::InvalidContract.code();
        }
        let Some(act) = action_from_code(action_code) else {
            return CowrieError::InvalidContract.code();
        };
        let Ok(tool) = std::str::from_utf8(std::slice::from_raw_parts(tool_utf8, tool_len)) else {
            return CowrieError::InvalidUtf8.code();
        };
        let Ok(dest) = std::str::from_utf8(std::slice::from_raw_parts(dest_utf8, dest_len)) else {
            return CowrieError::InvalidUtf8.code();
        };
        let Ok(sess) = std::str::from_utf8(std::slice::from_raw_parts(sess_utf8, sess_len)) else {
            return CowrieError::InvalidUtf8.code();
        };
        let pk: &[u8; 32] = std::slice::from_raw_parts(pubkey_32, 32).try_into().unwrap();
        let mut cid = [0u8; 34];
        cid.copy_from_slice(std::slice::from_raw_parts(target_cid_34, 34));
        let mut ahash = [0u8; 32];
        ahash.copy_from_slice(std::slice::from_raw_parts(args_hash_32, 32));
        let mut nonce = [0u8; 16];
        nonce.copy_from_slice(std::slice::from_raw_parts(nonce_16, 16));
        let mut sig = [0u8; 64];
        sig.copy_from_slice(std::slice::from_raw_parts(sig_64, 64));
        let tok = CapabilityTokenV2 {
            target_cid: cid,
            action: act,
            tool_name: tool.to_string(),
            args_hash: ahash,
            destination: dest.to_string(),
            session_id: sess.to_string(),
            issued_at_unix_secs,
            expiry_unix_secs,
            nonce,
            signature: sig,
        };
        match tok.verify(
            pk,
            &cid,
            act,
            tool,
            &ahash,
            dest,
            sess,
            now_unix_secs,
            max_ttl_secs,
        ) {
            Ok(()) => 0,
            Err(e) => e.code(),
        }
    })
}

/// Sign a Carbon Autonomy Lease (`COWRIE_LEASE_V1`) from an unsigned JSON spec using Ed25519
/// (and a separate `COWRIE_LEASE_V1_HIGH_RISK\0` signature when `high_risk` is set).
#[no_mangle]
pub unsafe extern "C" fn cowrie_lease_v1_sign_json(
    seed_32: *const u8,
    high_risk_seed_32_or_null: *const u8,
    spec_json_utf8: *const u8,
    spec_json_len: usize,
    out_json: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if !out_json.is_null() {
            *out_json = CowrieBuf::empty();
        }
        if seed_32.is_null() || out_json.is_null() || spec_json_utf8.is_null() || spec_json_len == 0 {
            return CowrieError::InvalidContract.code();
        }
        let seed: &[u8; 32] = std::slice::from_raw_parts(seed_32, 32).try_into().unwrap();
        let hr_seed: Option<&[u8; 32]> = if high_risk_seed_32_or_null.is_null() {
            None
        } else {
            Some(
                std::slice::from_raw_parts(high_risk_seed_32_or_null, 32)
                    .try_into()
                    .unwrap(),
            )
        };
        let Ok(spec_str) = std::str::from_utf8(std::slice::from_raw_parts(spec_json_utf8, spec_json_len)) else {
            return CowrieError::InvalidUtf8.code();
        };
        match crate::lease::sign_lease_v1_from_spec_json(seed, hr_seed, spec_str) {
            Ok(tok) => {
                *out_json = CowrieBuf::from_string(tok.to_json());
                0
            }
            Err(d) => d.cowrie_err.code(),
        }
    })
}

/// Strictly verify a signed Carbon Autonomy Lease (`COWRIE_LEASE_V1`) JSON against pubkey(s),
/// expected session subject, hard TTL ceilings, flags, and wall-clock timestamp.
#[no_mangle]
pub unsafe extern "C" fn cowrie_lease_v1_verify_json(
    lease_pubkey_32: *const u8,
    high_risk_pubkey_32_or_null: *const u8,
    lease_json_utf8: *const u8,
    lease_json_len: usize,
    expected_subject_utf8: *const u8,
    expected_subject_len: usize,
    now_unix_secs: u64,
) -> c_int {
    ffi_code(|| {
        if lease_pubkey_32.is_null()
            || lease_json_utf8.is_null()
            || lease_json_len == 0
            || expected_subject_utf8.is_null()
            || expected_subject_len == 0
        {
            return CowrieError::InvalidContract.code();
        }
        let pk: &[u8; 32] = std::slice::from_raw_parts(lease_pubkey_32, 32).try_into().unwrap();
        let hr_pk: Option<&[u8; 32]> = if high_risk_pubkey_32_or_null.is_null() {
            None
        } else {
            Some(
                std::slice::from_raw_parts(high_risk_pubkey_32_or_null, 32)
                    .try_into()
                    .unwrap(),
            )
        };
        let Ok(lease_str) = std::str::from_utf8(std::slice::from_raw_parts(lease_json_utf8, lease_json_len)) else {
            return CowrieError::InvalidUtf8.code();
        };
        let Ok(subj_str) = std::str::from_utf8(std::slice::from_raw_parts(
            expected_subject_utf8,
            expected_subject_len,
        )) else {
            return CowrieError::InvalidUtf8.code();
        };
        let tok = match crate::lease::LeaseTokenV1::from_json(lease_str) {
            Ok(t) => t,
            Err(e) => return e.code(),
        };
        match tok.verify(pk, hr_pk, subj_str, now_unix_secs, None) {
            Ok(()) => 0,
            Err(d) => d.cowrie_err.code(),
        }
    })
}

/// Resolve and classify a candidate write path against a host-pinned canonical workspace root,
/// refusing `..` traversal, symlink escapes, secret paths, and `denied_path_globs`, and flagging
/// T2 executable/config surfaces (`build.rs`, `Makefile`, `*.mk`, `.git/hooks/**`, `.mcp.json`, etc.).
#[cfg(not(target_arch = "wasm32"))]
#[no_mangle]
pub unsafe extern "C" fn cowrie_lease_check_path(
    workspace_root_utf8: *const u8,
    workspace_root_len: usize,
    raw_path_utf8: *const u8,
    raw_path_len: usize,
    denied_globs_json_utf8: *const u8,
    denied_globs_json_len: usize,
    out_json: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if !out_json.is_null() {
            *out_json = CowrieBuf::empty();
        }
        if out_json.is_null()
            || workspace_root_utf8.is_null()
            || workspace_root_len == 0
            || raw_path_utf8.is_null()
            || raw_path_len == 0
        {
            return CowrieError::InvalidContract.code();
        }
        let Ok(ws_str) = std::str::from_utf8(std::slice::from_raw_parts(
            workspace_root_utf8,
            workspace_root_len,
        )) else {
            return CowrieError::InvalidUtf8.code();
        };
        let Ok(raw_str) = std::str::from_utf8(std::slice::from_raw_parts(raw_path_utf8, raw_path_len)) else {
            return CowrieError::InvalidUtf8.code();
        };
        let mut denied_globs: Vec<String> = Vec::new();
        if !denied_globs_json_utf8.is_null() && denied_globs_json_len > 0 {
            let Ok(dg_str) = std::str::from_utf8(std::slice::from_raw_parts(
                denied_globs_json_utf8,
                denied_globs_json_len,
            )) else {
                return CowrieError::InvalidUtf8.code();
            };
            let Ok(crate::canonical::Value::Array(arr)) =
                crate::canonical::parse_plain_json_to_value(dg_str)
            else {
                return CowrieError::InvalidContract.code();
            };
            for item in arr {
                if let Some(s) = item.as_str() {
                    denied_globs.push(s.to_string());
                } else {
                    return CowrieError::InvalidContract.code();
                }
            }
        }
        let pinned = match crate::lease::host::pin_canonical_workspace_root(ws_str) {
            Ok(p) => p,
            Err(d) => {
                let obj = crate::canonical::Value::Map(vec![
                    ("allowed_t1".to_string(), crate::canonical::Value::Bool(false)),
                    ("code".to_string(), crate::canonical::Value::Str(d.code.to_string())),
                    ("detail".to_string(), crate::canonical::Value::Str(d.detail)),
                    ("reason".to_string(), crate::canonical::Value::Str(d.reason.to_string())),
                ]);
                *out_json = CowrieBuf::from_string(crate::canonical::value_to_plain_json(&obj));
                return 0;
            }
        };
        let obj = match crate::lease::host::inspect_workspace_write_path(
            &pinned,
            raw_str,
            &denied_globs,
            &[],
            &[],
        ) {
            Ok((res, surf_opt)) => crate::canonical::Value::Map(vec![
                ("allowed_t1".to_string(), crate::canonical::Value::Bool(surf_opt.is_none())),
                ("canonical_rel".to_string(), crate::canonical::Value::Str(res.canonical_rel)),
                ("requested_rel".to_string(), crate::canonical::Value::Str(res.requested_rel)),
                (
                    "t2_surface".to_string(),
                    match surf_opt {
                        Some(s) => crate::canonical::Value::Str(s.to_string()),
                        None => crate::canonical::Value::Null,
                    },
                ),
            ]),
            Err(d) => crate::canonical::Value::Map(vec![
                ("allowed_t1".to_string(), crate::canonical::Value::Bool(false)),
                ("code".to_string(), crate::canonical::Value::Str(d.code.to_string())),
                ("detail".to_string(), crate::canonical::Value::Str(d.detail)),
                ("reason".to_string(), crate::canonical::Value::Str(d.reason.to_string())),
            ]),
        };
        *out_json = CowrieBuf::from_string(crate::canonical::value_to_plain_json(&obj));
        0
    })
}

#[cfg(unix)]
mod unix_wal_zm_ffi {
use super::*;

pub struct CowrieWalHandle {
    inner: WalStore,
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_wal_open(
    path_cstr: *const c_char,
    recover_torn_tail: u8,
    out_handle: *mut *mut CowrieWalHandle,
) -> c_int {
    ffi_code(|| {
        if path_cstr.is_null() || out_handle.is_null() {
            return CowrieError::InvalidContract.code();
        }
        *out_handle = ptr::null_mut();
        let path = match CStr::from_ptr(path_cstr).to_str() {
            Ok(s) => Path::new(s),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        match WalStore::open(path, recover_torn_tail != 0) {
            Ok(w) => {
                *out_handle = Box::into_raw(Box::new(CowrieWalHandle { inner: w }));
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_wal_append_frame(
    handle: *mut CowrieWalHandle,
    frame_data: *const u8,
    frame_len: usize,
    fsync_now: u8,
    out_seq: *mut u64,
    out_cid_34: *mut u8,
) -> c_int {
    ffi_code(|| {
        if handle.is_null() || (frame_data.is_null() && frame_len > 0) {
            return CowrieError::InvalidContract.code();
        }
        let slice = if frame_len == 0 { &[] } else { std::slice::from_raw_parts(frame_data, frame_len) };
        match (*handle).inner.append_frame(slice, fsync_now != 0) {
            Ok((seq, cid)) => {
                if !out_seq.is_null() {
                    *out_seq = seq;
                }
                if !out_cid_34.is_null() {
                    ptr::copy_nonoverlapping(cid.as_ptr(), out_cid_34, 34);
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_wal_append_tombstone(
    handle: *mut CowrieWalHandle,
    cid_34: *const u8,
    fsync_now: u8,
    out_seq: *mut u64,
) -> c_int {
    ffi_code(|| {
        if handle.is_null() || cid_34.is_null() {
            return CowrieError::InvalidContract.code();
        }
        let mut cid = [0u8; 34];
        cid.copy_from_slice(std::slice::from_raw_parts(cid_34, 34));
        match (*handle).inner.append_tombstone(&cid, fsync_now != 0) {
            Ok(seq) => {
                if !out_seq.is_null() {
                    *out_seq = seq;
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_wal_len(handle: *const CowrieWalHandle) -> usize {
    if handle.is_null() { return 0; }
    (*handle).inner.len()
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_wal_live_len(handle: *const CowrieWalHandle) -> usize {
    if handle.is_null() { return 0; }
    catch_unwind(AssertUnwindSafe(|| (*handle).inner.live_frames().len())).unwrap_or(0)
}

/// Copy the `idx`-th live (non-tombstoned) canonical frame from the WAL into `out_buf` (free with `cowrie_buf_free`).
#[no_mangle]
pub unsafe extern "C" fn cowrie_wal_live_frame_at(
    handle: *const CowrieWalHandle,
    idx: usize,
    out_buf: *mut CowrieBuf,
) -> c_int {
    ffi_code(|| {
        if handle.is_null() || out_buf.is_null() {
            return CowrieError::InvalidContract.code();
        }
        *out_buf = CowrieBuf::empty();
        let live = (*handle).inner.live_frames();
        let Some(frame) = live.get(idx) else {
            return CowrieError::Truncated.code();
        };
        *out_buf = CowrieBuf::from_vec(frame.to_vec());
        0
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_wal_compact_shard(
    handle: *const CowrieWalHandle,
    out_shard_path_cstr: *const c_char,
    out_root_34: *mut u8,
) -> c_int {
    ffi_code(|| {
        if handle.is_null() || out_shard_path_cstr.is_null() {
            return CowrieError::InvalidContract.code();
        }
        let out_path = match CStr::from_ptr(out_shard_path_cstr).to_str() {
            Ok(s) => Path::new(s),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        match (*handle).inner.compact_to_shard(out_path) {
            Ok(root) => {
                if !out_root_34.is_null() {
                    ptr::copy_nonoverlapping(root.as_ptr(), out_root_34, 34);
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_wal_close(handle: *mut CowrieWalHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !handle.is_null() {
            let _ = Box::from_raw(handle);
        }
    }));
}

} // mod unix_wal_ffi
#[cfg(unix)]
pub use unix_wal_zm_ffi::*;

#[cfg(all(unix, feature = "zonemap"))]
mod unix_zm_ffi {
use super::*;

#[repr(C)]
pub struct CowrieZonedInput {
    pub primary_key: i64,
    pub secondary_val: i64,
    pub frame_data: *const u8,
    pub frame_len: usize,
}

pub struct CowrieZonedHandle {
    inner: ZonedShardReader,
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_zoned_write(
    path_cstr: *const c_char,
    inputs: *const CowrieZonedInput,
    count: usize,
    out_total_bytes: *mut u64,
    out_page_count: *mut u32,
    out_root_34: *mut u8,
) -> c_int {
    ffi_code(|| {
        if path_cstr.is_null() || (inputs.is_null() && count > 0) {
            return CowrieError::InvalidContract.code();
        }
        let path = match CStr::from_ptr(path_cstr).to_str() {
            Ok(s) => Path::new(s),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        let raw_in = if count == 0 { &[] } else { std::slice::from_raw_parts(inputs, count) };
        let mut recs = Vec::with_capacity(count);
        for item in raw_in {
            if item.frame_data.is_null() && item.frame_len > 0 {
                return CowrieError::InvalidContract.code();
            }
            let fb = if item.frame_len == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(item.frame_data, item.frame_len)
            };
            recs.push(crate::zonemap::ZonedRecord {
                primary_key: item.primary_key,
                secondary_val: item.secondary_val,
                frame: fb,
            });
        }
        match crate::zonemap::write_zoned_shard(path, &mut recs) {
            Ok((tot, pages, root)) => {
                if !out_total_bytes.is_null() {
                    *out_total_bytes = tot;
                }
                if !out_page_count.is_null() {
                    *out_page_count = pages;
                }
                if !out_root_34.is_null() {
                    ptr::copy_nonoverlapping(root.as_ptr(), out_root_34, 34);
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_zoned_open(
    path_cstr: *const c_char,
    out_handle: *mut *mut CowrieZonedHandle,
) -> c_int {
    ffi_code(|| {
        if path_cstr.is_null() || out_handle.is_null() {
            return CowrieError::InvalidContract.code();
        }
        *out_handle = ptr::null_mut();
        let path = match CStr::from_ptr(path_cstr).to_str() {
            Ok(s) => Path::new(s),
            Err(_) => return CowrieError::InvalidUtf8.code(),
        };
        match ZonedShardReader::open(path) {
            Ok(r) => {
                *out_handle = Box::into_raw(Box::new(CowrieZonedHandle { inner: r }));
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_zoned_query_keys(
    handle: *const CowrieZonedHandle,
    lo: i64,
    hi: i64,
    trusted_only: u8,
    verify_merkle: u8,
    out_hit_count: *mut usize,
    out_bytes_read: *mut usize,
) -> c_int {
    ffi_code(|| {
        if handle.is_null() || out_hit_count.is_null() {
            return CowrieError::InvalidContract.code();
        }
        match (*handle).inner.query_key_range(lo, hi, trusted_only != 0, verify_merkle != 0) {
            Ok((hits, bread)) => {
                *out_hit_count = hits.len();
                if !out_bytes_read.is_null() {
                    *out_bytes_read = bread;
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_zoned_query_secondary(
    handle: *const CowrieZonedHandle,
    lo: i64,
    hi: i64,
    trusted_only: u8,
    verify_merkle: u8,
    out_hit_count: *mut usize,
    out_bytes_read: *mut usize,
) -> c_int {
    ffi_code(|| {
        if handle.is_null() || out_hit_count.is_null() {
            return CowrieError::InvalidContract.code();
        }
        match (*handle).inner.query_secondary_range(lo, hi, trusted_only != 0, verify_merkle != 0) {
            Ok((hits, bread)) => {
                *out_hit_count = hits.len();
                if !out_bytes_read.is_null() {
                    *out_bytes_read = bread;
                }
                0
            }
            Err(e) => e.code(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn cowrie_zoned_close(handle: *mut CowrieZonedHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !handle.is_null() {
            let _ = Box::from_raw(handle);
        }
    }));
}

} // mod unix_zm_ffi
#[cfg(all(unix, feature = "zonemap"))]
pub use unix_zm_ffi::*;
