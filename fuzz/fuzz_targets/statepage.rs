#![no_main]

use std::ptr;

use arbitrary::{Arbitrary, Unstructured};
use cowrie_core::ffi::cowrie_statepage_verify_bytes;
use cowrie_core::shard::{verify_statepage_bytes, PAGE_ALIGN, STATEPAGE_FOOTER_BYTES};
use cowrie_core::CowrieError;
use cowrie_fuzz::container_models::{StatePageModel, FUZZ_HMAC_KEY};
use libfuzzer_sys::fuzz_target;

fn check_statepage(buf: &[u8], hmac_key: Option<&[u8]>) {
    // Fail-closed: verify_hash == false must ALWAYS return InvalidContract.
    assert_eq!(
        verify_statepage_bytes(buf, hmac_key, false).err(),
        Some(CowrieError::InvalidContract)
    );

    let res = verify_statepage_bytes(buf, hmac_key, true);
    let (kptr, klen) = match hmac_key {
        Some(k) if !k.is_empty() => (k.as_ptr(), k.len()),
        _ => (ptr::null(), 0),
    };
    let mut ctx_tokens: u32 = 0;
    let rc_ffi = unsafe {
        cowrie_statepage_verify_bytes(buf.as_ptr(), buf.len(), kptr, klen, 1, &mut ctx_tokens)
    };

    match &res {
        Ok(meta) => {
            assert_eq!(rc_ffi, 0);
            assert_eq!(ctx_tokens, meta.ctx_tokens);
        }
        Err(e) => {
            assert_eq!(rc_ffi, e.code(), "statepage FFI error code mismatch");
        }
    }

    // L36 / F13 HMAC-first precedence invariant on full-sized buffers:
    if buf.len() >= PAGE_ALIGN + STATEPAGE_FOOTER_BYTES {
        let hmac_flag = buf[75];
        if hmac_key.is_some() && hmac_flag != 1 {
            assert_eq!(
                res.as_ref().err(),
                Some(&CowrieError::AuthMacMismatch),
                "HMAC-first precedence violated when key provided with hmac_flag={}",
                hmac_flag
            );
        }
        if hmac_key.is_none() && hmac_flag == 1 {
            assert_eq!(
                res.as_ref().err(),
                Some(&CowrieError::AuthMacMismatch),
                "HMAC-first precedence violated when key absent with hmac_flag=1"
            );
        }
    }
}

fuzz_target!(|data: &[u8]| {
    // Path 1: Raw bytes directly (unsigned and with test key).
    check_statepage(data, None);
    check_statepage(data, Some(FUZZ_HMAC_KEY));

    // Path 2: Structure-aware StatePageModel (unsigned/signed + targeted mutations).
    let mut u = Unstructured::new(data);
    if let Ok(model) = StatePageModel::arbitrary(&mut u) {
        let (built, key) = model.emit();
        check_statepage(&built, key);
    }
});
