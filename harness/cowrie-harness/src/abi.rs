//! Disposition ABI loader (`harness/err_codes.json`) and name<->code lookup.

use std::collections::HashMap;
use std::path::Path;

use crate::json::parse_json;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ErrCodeEntry {
    pub variant: String,
    pub name: String,
    pub code: u32,
    pub meaning: String,
}

#[derive(Clone, Debug)]
pub struct AbiTable {
    pub entries: Vec<ErrCodeEntry>,
    by_name: HashMap<String, u32>,
    by_code: HashMap<u32, String>,
}

impl AbiTable {
    pub fn load(path: &Path) -> Result<Self, String> {
        let txt = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read {}: {}", path.display(), e))?;
        let root = parse_json(&txt)?;
        let codes = root
            .get("codes")
            .and_then(|v| v.as_arr())
            .ok_or_else(|| "err_codes.json missing `codes` array".to_string())?;

        let mut entries = Vec::with_capacity(codes.len());
        let mut by_name = HashMap::new();
        let mut by_code = HashMap::new();
        by_name.insert("OK".to_string(), 0);
        by_name.insert("ACCEPT".to_string(), 0);
        by_code.insert(0, "OK".to_string());

        for item in codes {
            let variant = item
                .get("variant")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "err_codes.json entry missing `variant`".to_string())?
                .to_string();
            let name = item
                .get("name")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "err_codes.json entry missing `name`".to_string())?
                .to_string();
            let code = item
                .get("code")
                .and_then(|v| v.as_u64())
                .and_then(|u| u32::try_from(u).ok())
                .ok_or_else(|| "err_codes.json entry missing numeric `code`".to_string())?;
            let meaning = item
                .get("meaning")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "err_codes.json entry missing `meaning`".to_string())?
                .to_string();

            if by_name.insert(name.clone(), code).is_some() {
                return Err(format!("duplicate error name in err_codes.json: {}", name));
            }
            if by_code.insert(code, name.clone()).is_some() {
                return Err(format!("duplicate error code in err_codes.json: {}", code));
            }
            entries.push(ErrCodeEntry {
                variant,
                name,
                code,
                meaning,
            });
        }

        Ok(Self {
            entries,
            by_name,
            by_code,
        })
    }

    pub fn code_for_name(&self, name: &str) -> Option<u32> {
        self.by_name.get(name).copied()
    }

    pub fn name_for_code(&self, code: u32) -> &str {
        self.by_code
            .get(&code)
            .map(|s| s.as_str())
            .unwrap_or("ERR_UNKNOWN")
    }
}
