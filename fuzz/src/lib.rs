//! Structure-aware fuzzing library for Cowrie (`fuzz/` standalone workspace).

pub mod container_models;
pub mod wire_model;

#[cfg(test)]
mod tests {
    use cowrie_core::canonical::{decode_frame_strict, encode_frame, verify_frame_zero_alloc, Value};
    use cowrie_core::shard::{save_statepage_atomic_ext_opts, verify_statepage_bytes};
    use cowrie_core::trust::{AUTH_VERIFIED_TOOL, EPI_OBSERVED};
    use cowrie_core::CowrieError;

    use crate::container_models::{build_statepage_in_memory, FUZZ_HMAC_KEY};
    use crate::wire_model::{
        apply_single_violation, LengthLieKind, NonCanonFloatKind, RuleViolation,
    };

    #[test]
    fn every_single_rule_post_processor_breaks_exactly_its_own_rule() {
        let base_val = Value::Map(vec![
            ("a".into(), Value::Int(1)),
            ("b".into(), Value::Str("ok".into())),
        ]);
        let canon = encode_frame(&base_val, AUTH_VERIFIED_TOOL, EPI_OBSERVED).unwrap();
        assert!(verify_frame_zero_alloc(&canon).is_ok());

        let checks: Vec<(RuleViolation, Result<(), CowrieError>)> = vec![
            (RuleViolation::None, Ok(())),
            (RuleViolation::NonMinimalVarint, Err(CowrieError::NonCanonicalVarint)),
            (RuleViolation::UnsortedDict, Err(CowrieError::UnsortedDict)),
            (RuleViolation::DuplicateDictKey, Err(CowrieError::DuplicateKey)),
            (RuleViolation::NonCanonicalFloat(NonCanonFloatKind::NegZero), Err(CowrieError::NonCanonicalFloat)),
            (RuleViolation::NonCanonicalFloat(NonCanonFloatKind::PosSNaN), Err(CowrieError::NonCanonicalFloat)),
            (RuleViolation::NonCanonicalFloat(NonCanonFloatKind::NegQNaN), Err(CowrieError::NonCanonicalFloat)),
            (RuleViolation::NonCanonicalFloat(NonCanonFloatKind::PayloadQNaN(7)), Err(CowrieError::NonCanonicalFloat)),
            (RuleViolation::NonCanonicalInt(42), Err(CowrieError::NonCanonicalInt)),
            (RuleViolation::NonCanonicalUint(12345), Err(CowrieError::NonCanonicalUint)),
            (RuleViolation::NonCanonicalFlags(0x01), Err(CowrieError::NonCanonicalFlags)),
            (RuleViolation::UnsortedMapKeys, Err(CowrieError::UnsortedMapKeys)),
            (RuleViolation::UnusedDictKey, Err(CowrieError::UnusedDictKey)),
            (RuleViolation::BadDictIndex, Err(CowrieError::BadDictIndex)),
            (RuleViolation::ReservedTag(0), Err(CowrieError::ReservedTag)),
            (RuleViolation::ReservedTag(52), Err(CowrieError::ReservedTag)),
            (RuleViolation::ReservedTag(53), Err(CowrieError::ReservedTag)),
            (RuleViolation::ReservedTag(116), Err(CowrieError::ReservedTag)),
            (RuleViolation::TrailingBytes(1), Err(CowrieError::TrailingBytes)),
            (RuleViolation::MaxDepth(0), Err(CowrieError::MaxDepth)),
            (RuleViolation::Truncate(5), Err(CowrieError::Truncated)),
            (RuleViolation::InvalidUtf8, Err(CowrieError::InvalidUtf8)),
            (RuleViolation::LengthLie(LengthLieKind::Nkeys2p61), Err(CowrieError::AllocLimit)),
            (RuleViolation::LengthLie(LengthLieKind::ArrCnt2p60), Err(CowrieError::AllocLimit)),
            (RuleViolation::LengthLie(LengthLieKind::MapCnt2xGtRem), Err(CowrieError::Truncated)),
            (RuleViolation::LengthLie(LengthLieKind::StrLenU32Max), Err(CowrieError::Truncated)),
            (RuleViolation::LengthLie(LengthLieKind::TensorNdim9), Err(CowrieError::AllocLimit)),
            (RuleViolation::LengthLie(LengthLieKind::TensorDimsOverflow), Err(CowrieError::AllocLimit)),
            (RuleViolation::LengthLie(LengthLieKind::TensorSpaceZero), Err(CowrieError::InvalidContract)),
            (RuleViolation::LengthLie(LengthLieKind::TensorArena2p32), Err(CowrieError::InvalidContract)),
        ];

        for (viol, expected) in checks {
            let mutated = apply_single_violation(&canon, viol);
            let r_ver = verify_frame_zero_alloc(&mutated).map(|_| ());
            let r_dec = decode_frame_strict(&mutated).map(|_| ());
            assert_eq!(r_ver, expected, "verify mismatch for {:?}", viol);
            assert_eq!(r_dec, expected, "decode mismatch for {:?}", viol);
        }
    }

    #[test]
    fn in_memory_statepage_matches_disk_writer_byte_for_byte() {
        let model_sha = "a".repeat(64);
        let doc_cid = "b".repeat(64);
        let payload = vec![0x42u8; 96];
        let tmp = std::env::temp_dir().join(format!("cowrie_fuzz_sp_parity_{}.cwsp", std::process::id()));
        for key in [None, Some(FUZZ_HMAC_KEY)] {
            let _ = save_statepage_atomic_ext_opts(
                &tmp, &model_sha, &doc_cid, "fuzz-rt", 2, 128, 1, 2, &payload, key, false,
            )
            .unwrap();
            let disk = std::fs::read(&tmp).unwrap();
            let _ = std::fs::remove_file(&tmp);
            let mem = build_statepage_in_memory(&model_sha, &doc_cid, "fuzz-rt", 2, 128, 1, 2, &payload, key);
            assert_eq!(mem, disk, "in-memory statepage must match save_statepage_atomic_ext_opts bit-for-bit");
            assert!(verify_statepage_bytes(&mem, key, true).is_ok());
        }
    }
}
