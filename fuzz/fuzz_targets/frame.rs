#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use cowrie_core::canonical::{
    decode_frame_strict, encode_frame, value_to_compact_json, verify_frame_zero_alloc,
};
use cowrie_core::ffi::cowrie_frame_verify;
use cowrie_fuzz::wire_model::{RuleViolation, WireModel};
use libfuzzer_sys::fuzz_target;

fn check_frame(buf: &[u8]) {
    let ver = verify_frame_zero_alloc(buf);
    let dec = decode_frame_strict(buf);

    let mut auth_ffi: u8 = 0;
    let mut epi_ffi: u8 = 0;
    let mut cid_ffi = [0u8; 34];
    let rc_ffi = unsafe {
        cowrie_frame_verify(
            buf.as_ptr(),
            buf.len(),
            &mut auth_ffi,
            &mut epi_ffi,
            cid_ffi.as_mut_ptr(),
        )
    };

    match (ver, dec) {
        (Ok((va, ve)), Ok(df)) => {
            assert_eq!(rc_ffi, 0, "FFI verify disagreed with Rust verify_frame_zero_alloc");
            assert_eq!(va, df.authority);
            assert_eq!(ve, df.epistemic);
            assert_eq!(va, auth_ffi);
            assert_eq!(ve, epi_ffi);

            // Bijective canonicality invariant: decode -> encode must match wire bytes identically.
            let reenc = encode_frame(&df.value, df.authority, df.epistemic)
                .expect("accepted canonical frame must re-encode");
            assert_eq!(reenc.as_slice(), buf, "canonical bijectivity violation");

            // JSON projection must never panic on any valid canonical Value.
            let _ = value_to_compact_json(&df.value);
        }
        (Err(e1), Err(e2)) => {
            assert_eq!(
                e1, e2,
                "verify_frame_zero_alloc ({:?}) != decode_frame_strict ({:?})",
                e1, e2
            );
            assert_eq!(rc_ffi, e1.code(), "FFI error code mismatch");
        }
        (v, d) => {
            panic!(
                "internal divergence between verify_frame_zero_alloc ({:?}) and decode_frame_strict ({:?})",
                v, d
            );
        }
    }
}

fuzz_target!(|data: &[u8]| {
    // Path 1: Raw bytes directly (exercises manifest-derived seed corpus & raw byte mutations).
    check_frame(data);

    // Path 2: Structure-aware WireModel with canonicality knobs + single-rule post-processors.
    let mut u = Unstructured::new(data);
    if let Ok(model) = WireModel::arbitrary(&mut u) {
        // 2a. Canonical emission must always be accepted when emitted without violations.
        if let Ok(canon) = model.emit_canonical() {
            assert!(
                verify_frame_zero_alloc(&canon).is_ok(),
                "WireModel::emit_canonical produced non-canonical bytes"
            );
            check_frame(&canon);
        }

        // 2b. Single-rule post-processor output (breaks exactly one rule).
        let single = model.emit_single_rule();
        check_frame(&single);
        if !matches!(model.violation, RuleViolation::None) {
            assert!(
                verify_frame_zero_alloc(&single).is_err(),
                "single-rule violation {:?} was unexpectedly accepted!",
                model.violation
            );
        }

        // 2c. Knob-controlled emission.
        let knobbed = model.emit_with_knobs();
        check_frame(&knobbed);
    }
});
