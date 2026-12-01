//! wasm32-unknown-unknown adapter running under Node.js via `wasm/cowrie.mjs`.

use std::path::{Path, PathBuf};

use crate::adapters::JsonlSubprocess;
use crate::oracle::{EvalContext, Oracle, Outcome};

pub struct WasmOracle {
    proc: JsonlSubprocess,
}

impl WasmOracle {
    pub fn new(repo_root: &Path) -> Self {
        let script = repo_root.join("harness/adapters/wasm_oracle.mjs");
        if !script.exists() {
            return Self {
                proc: JsonlSubprocess::unavailable(format!("missing {}", script.display())),
            };
        }

        let wasm_path = resolve_wasm_path(repo_root);
        let wasm_path = match wasm_path {
            Some(p) if p.exists() => p,
            Some(p) => {
                return Self {
                    proc: JsonlSubprocess::unavailable(format!(
                        "cowrie_core.wasm not found at {}",
                        p.display()
                    )),
                };
            }
            None => {
                return Self {
                    proc: JsonlSubprocess::unavailable(
                        "cowrie_core.wasm not found (run `make wasm` or set COWRIE_WASM_PATH)",
                    ),
                };
            }
        };

        let node_bin = std::env::var("COWRIE_NODE_BIN").unwrap_or_else(|_| "node".to_string());
        let args = vec![
            script.to_string_lossy().to_string(),
            wasm_path.to_string_lossy().to_string(),
        ];
        Self {
            proc: JsonlSubprocess::spawn(&node_bin, &args, "wasm32-node"),
        }
    }

    pub fn detail(&self) -> String {
        self.proc.detail()
    }
}

fn resolve_wasm_path(repo_root: &Path) -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("COWRIE_WASM_PATH") {
        return Some(PathBuf::from(explicit));
    }
    let rel = "wasm32-unknown-unknown/release/cowrie_core.wasm";
    if let Ok(td) = std::env::var("CARGO_TARGET_DIR") {
        let cand = PathBuf::from(td).join(rel);
        if cand.exists() {
            return Some(cand);
        }
    }
    let default_target = PathBuf::from("/tmp/cowrie-cargo-target").join(rel);
    if default_target.exists() {
        return Some(default_target);
    }
    let cand2 = repo_root.join("wasm/cowrie_core.wasm");
    if cand2.exists() {
        return Some(cand2);
    }
    Some(default_target)
}

impl Oracle for WasmOracle {
    fn name(&self) -> &'static str {
        "wasm"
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
