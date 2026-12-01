#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use cowrie_core::ffi::cowrie_shard_verify;
use cowrie_core::shard::{resolved_frame_cid, verify_shard_and_localize};
use cowrie_core::CowrieError;
use cowrie_fuzz::container_models::ShardModel;
use libfuzzer_sys::fuzz_target;

fn check_shard(buf: &[u8]) {
    let rep = verify_shard_and_localize(buf);
    let mut ffi_root = [0u8; 34];
    let rc_ffi = unsafe { cowrie_shard_verify(buf.as_ptr(), buf.len(), ffi_root.as_mut_ptr()) };

    match rep {
        Ok(r) => {
            if r.ok {
                assert_eq!(rc_ffi, 0);
                assert_eq!(r.stored_root, r.computed_root);
                assert_eq!(ffi_root, r.computed_root);
                assert!(r.bad_frames.is_empty() && r.bad_tensors.is_empty());
                for idx in 0..r.frames.len() {
                    assert!(
                        resolved_frame_cid(buf, idx).is_ok(),
                        "resolved_frame_cid failed on verified shard frame {}",
                        idx
                    );
                }
            } else {
                assert_eq!(rc_ffi, CowrieError::RootMismatch.code());
            }
        }
        Err(e) => {
            assert_eq!(rc_ffi, e.code(), "shard FFI error code mismatch");
        }
    }
}

fuzz_target!(|data: &[u8]| {
    // Path 1: Raw bytes directly (exercises manifest-derived CWRF seed corpus).
    check_shard(data);

    // Path 2: Structure-aware ShardModel using `build_shard_16kb` + single-rule mutations.
    let mut u = Unstructured::new(data);
    if let Ok(model) = ShardModel::arbitrary(&mut u) {
        let built = model.emit();
        check_shard(&built);
    }
});
