#![no_main]

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use arbitrary::{Arbitrary, Unstructured};
use cowrie_core::ivf::ColocatedIvfReader;
use cowrie_core::shard::PAGE_ALIGN;
use cowrie_core::trust::is_tainted;
use cowrie_fuzz::container_models::IvfModel;
use libfuzzer_sys::fuzz_target;

fn fuzz_ivf_path() -> &'static PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| {
        let base = if Path::new("/dev/shm").is_dir() {
            PathBuf::from("/dev/shm")
        } else {
            std::env::temp_dir()
        };
        base.join(format!("cowrie_fuzz_ivf_{}.cwiv", std::process::id()))
    })
}

fn check_ivf_bytes(raw: &[u8], query: &[i8], nprobe: usize, top_k: usize, conf_thresh: f32) {
    let path = fuzz_ivf_path();
    if std::fs::write(path, raw).is_err() {
        return;
    }
    if let Ok(reader) = ColocatedIvfReader::open(path) {
        // Assert TOC alignment & non-overlap invariants hold on any accepted index.
        let mut spans: Vec<(u64, u64)> = reader
            .toc
            .iter()
            .map(|e| {
                assert_eq!(e.disk_off % (PAGE_ALIGN as u64), 0);
                assert_eq!(e.disk_len % (PAGE_ALIGN as u64), 0);
                assert!(e.disk_len > 0);
                (e.disk_off, e.disk_off + e.disk_len)
            })
            .collect();
        spans.sort_unstable_by_key(|&(s, _)| s);
        for w in spans.windows(2) {
            assert!(w[0].1 <= w[1].0, "overlapping cluster spans accepted by ColocatedIvfReader");
        }

        // Run trusted search (matching query dim) and assert no panic + trust/finiteness invariants.
        if reader.dim > 0 {
            let q: Vec<i8> = if query.len() == reader.dim {
                query.to_vec()
            } else {
                vec![1i8; reader.dim]
            };
            if let Ok((hits, _bytes)) = reader.search_trusted(&q, nprobe.min(4), top_k.min(16), conf_thresh) {
                for h in &hits {
                    assert!(h.score.is_finite(), "non-finite search score");
                    assert!(h.conf.is_finite() && h.conf >= conf_thresh, "conf filter violated");
                    assert!(!is_tainted(h.auth), "tainted vector leaked through search_trusted");
                }
            }
        }
    }
}

fuzz_target!(|data: &[u8]| {
    // Path 1: Raw bytes directly (exercises manifest-derived CWIV seed corpus).
    if data.starts_with(b"CWIV") || data.len() <= 256 {
        check_ivf_bytes(data, &[], 2, 4, 0.0);
    }

    // Path 2: Structure-aware IvfModel using `write_colocated_ivf_shard` + targeted mutations.
    let mut u = Unstructured::new(data);
    if let Ok(model) = IvfModel::arbitrary(&mut u) {
        let path = fuzz_ivf_path();
        if let Some(raw) = model.emit_into_file(path) {
            check_ivf_bytes(&raw, &model.query, model.nprobe, model.top_k, model.conf_thresh);
        }
    }
});
