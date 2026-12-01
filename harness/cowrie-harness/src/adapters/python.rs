//! Python independent oracle adapter wrapping `tests/independent_cowr_oracle.py` (untouched).

use std::path::Path;

use crate::adapters::JsonlSubprocess;
use crate::oracle::{Oracle, Outcome};

pub struct PythonOracle {
    proc: JsonlSubprocess,
}

impl PythonOracle {
    pub fn new(repo_root: &Path) -> Self {
        let script = repo_root.join("harness/adapters/py_oracle.py");
        let oracle_py = repo_root.join("tests/independent_cowr_oracle.py");
        if !script.exists() || !oracle_py.exists() {
            return Self {
                proc: JsonlSubprocess::unavailable(format!(
                    "missing {} or {}",
                    script.display(),
                    oracle_py.display()
                )),
            };
        }
        let py_bin = std::env::var("COWRIE_PYTHON_BIN").unwrap_or_else(|_| "python3".to_string());
        let args = vec!["-u".to_string(), script.to_string_lossy().to_string()];
        Self {
            proc: JsonlSubprocess::spawn(&py_bin, &args, "python-oracle"),
        }
    }

    pub fn detail(&self) -> String {
        self.proc.detail()
    }
}

impl Oracle for PythonOracle {
    fn name(&self) -> &'static str {
        "py"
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
}
