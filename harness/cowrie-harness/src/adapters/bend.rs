//! Bend 2.0.35 + optional Lean 4.34 formal kernel adapter reusing `formal/differential_lockstep.mjs` invocation.
//! If the toolchain / compiled kernel module is absent, reports `UNAVAILABLE` — never `PASS`.

use std::path::{Path, PathBuf};

use crate::adapters::JsonlSubprocess;
use crate::oracle::{EvalContext, Oracle, Outcome};

pub struct BendLeanOracle {
    proc: JsonlSubprocess,
}

impl BendLeanOracle {
    pub fn new(repo_root: &Path) -> Self {
        let script = repo_root.join("harness/adapters/bend_oracle.mjs");
        if !script.exists() {
            return Self {
                proc: JsonlSubprocess::unavailable(format!("missing {}", script.display())),
            };
        }

        let bend_mjs = match resolve_or_compile_bend_mjs(repo_root) {
            Ok(p) => p,
            Err(reason) => {
                return Self {
                    proc: JsonlSubprocess::unavailable(reason),
                };
            }
        };

        let lean_bin = resolve_lean_bin(repo_root);
        let node_bin = std::env::var("COWRIE_NODE_BIN").unwrap_or_else(|_| "node".to_string());
        let mut args = vec![
            script.to_string_lossy().to_string(),
            bend_mjs.to_string_lossy().to_string(),
        ];
        if let Some(lb) = lean_bin {
            if lb.exists() {
                args.push(lb.to_string_lossy().to_string());
            }
        }
        Self {
            proc: JsonlSubprocess::spawn(&node_bin, &args, "bend-2.0.35"),
        }
    }

    pub fn detail(&self) -> String {
        self.proc.detail()
    }
}

fn resolve_or_compile_bend_mjs(repo_root: &Path) -> Result<PathBuf, String> {
    if let Ok(explicit) = std::env::var("COWRIE_BEND_MJS") {
        let p = PathBuf::from(&explicit);
        return if p.exists() {
            Ok(p)
        } else {
            Err(format!("COWRIE_BEND_MJS not found at {}", p.display()))
        };
    }
    if let Ok(td) = std::env::var("CARGO_TARGET_DIR") {
        let cand = PathBuf::from(td).join("cowrie_kernel_verified.mjs");
        if cand.exists() {
            return Ok(cand);
        }
    }
    // Committed, provenance-stamped artifact (harness/kernel/PROVENANCE.json).
    // Bend output is deterministic: the artifact is verified by `make kernel-verify`,
    // which recompiles from formal/CowrieKernel.bend and compares sha256.
    let repo_mjs = repo_root.join("harness/kernel/cowrie_kernel_verified.mjs");
    if repo_mjs.exists() {
        return Ok(repo_mjs);
    }
    let default_mjs = PathBuf::from("/tmp/cowrie-cargo-target/cowrie_kernel_verified.mjs");
    if default_mjs.exists() {
        return Ok(default_mjs);
    }
    let bend_bin = std::env::var("BEND_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/home/omen/toolchains/bend-2.0.35/rel/bend/bin/bend"));
    let kernel_src = repo_root.join("formal/CowrieKernel.bend");
    if bend_bin.exists() && kernel_src.exists() {
        if let Some(parent) = default_mjs.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let status = std::process::Command::new(&bend_bin)
            .arg(&kernel_src)
            .arg("-o")
            .arg(&default_mjs)
            .status();
        if matches!(status, Ok(s) if s.success()) && default_mjs.exists() {
            return Ok(default_mjs);
        }
    }
    Err(format!(
        "Bend toolchain/kernel absent (checked {} and {})",
        default_mjs.display(),
        bend_bin.display()
    ))
}

fn resolve_lean_bin(repo_root: &Path) -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("COWRIE_LEAN_BIN") {
        if explicit.is_empty() {
            return None;
        }
        return Some(PathBuf::from(explicit));
    }
    Some(repo_root.join("formal/lean/.lake/build/bin/cowrie-lean-oracle"))
}

impl Oracle for BendLeanOracle {
    fn name(&self) -> &'static str {
        "bend"
    }

    fn is_available(&self) -> bool {
        self.proc.is_available()
    }

    fn detail(&self) -> String {
        self.proc.detail()
    }

    fn eval(&self, bytes: &[u8]) -> Outcome {
        self.proc.eval(bytes)
    }

    fn eval_with_ctx(&self, bytes: &[u8], ctx: &EvalContext<'_>) -> Outcome {
        self.proc.eval_with_ctx(bytes, ctx)
    }
}
