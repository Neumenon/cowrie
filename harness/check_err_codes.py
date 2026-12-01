#!/usr/bin/env python3
"""Step 0 ABI freeze verifier: ensures every CowrieError variant in
crates/cowrie-core/src/lib.rs has an exact matching entry in harness/err_codes.json
and agrees with crates/cowrie-core/src/ffi.rs::cowrie_err_name.

Exits non-zero if any variant is missing, added without an entry, renamed, or renumbered.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LIB_RS = ROOT / "crates" / "cowrie-core" / "src" / "lib.rs"
FFI_RS = ROOT / "crates" / "cowrie-core" / "src" / "ffi.rs"
ERR_CODES_JSON = ROOT / "harness" / "err_codes.json"


def parse_lib_rs(src: str) -> tuple[list[str], dict[str, str], dict[str, int]]:
    enum_m = re.search(r"pub enum CowrieError\s*\{([^}]*)\}", src, flags=re.S)
    if not enum_m:
        raise RuntimeError("Could not find `pub enum CowrieError` in lib.rs")
    variants: list[str] = []
    for raw_line in enum_m.group(1).splitlines():
        line = raw_line.split("//", 1)[0].strip()
        if not line:
            continue
        m = re.match(r"^([A-Za-z0-9_]+)\s*,?$", line)
        if m:
            variants.append(m.group(1))

    as_str_m = re.search(r"pub fn as_str\(self\).*?match self\s*\{([^}]*)\}", src, flags=re.S)
    if not as_str_m:
        raise RuntimeError("Could not find `CowrieError::as_str` in lib.rs")
    names: dict[str, str] = {}
    for m in re.finditer(r"Self::([A-Za-z0-9_]+)\s*=>\s*\"([A-Z0-9_]+)\"", as_str_m.group(1)):
        names[m.group(1)] = m.group(2)

    code_m = re.search(r"pub fn code\(self\).*?match self\s*\{([^}]*)\}", src, flags=re.S)
    if not code_m:
        raise RuntimeError("Could not find `CowrieError::code` in lib.rs")
    codes: dict[str, int] = {}
    for m in re.finditer(r"Self::([A-Za-z0-9_]+)\s*=>\s*(\d+)", code_m.group(1)):
        codes[m.group(1)] = int(m.group(2))

    return variants, names, codes


def parse_ffi_err_names(src: str) -> dict[int, str]:
    m = re.search(r"pub extern \"C\" fn cowrie_err_name\(.*?match code\s*\{([^}]*)\}", src, flags=re.S)
    if not m:
        raise RuntimeError("Could not find `cowrie_err_name` in ffi.rs")
    out: dict[int, str] = {}
    for arm in re.finditer(r"(\d+)\s*=>\s*b\"([A-Z0-9_]+)\\0\"", m.group(1)):
        out[int(arm.group(1))] = arm.group(2)
    return out


def main() -> int:
    variants, lib_names, lib_codes = parse_lib_rs(LIB_RS.read_text(encoding="utf-8"))
    ffi_names = parse_ffi_err_names(FFI_RS.read_text(encoding="utf-8"))
    data = json.loads(ERR_CODES_JSON.read_text(encoding="utf-8"))

    entries = data.get("codes", [])
    by_variant: dict[str, dict] = {}
    errors: list[str] = []

    for entry in entries:
        var = entry.get("variant")
        if var in by_variant:
            errors.append(f"Duplicate variant in err_codes.json: {var}")
        by_variant[var] = entry

    # Every variant in lib.rs MUST exist in err_codes.json with exact name + code + non-empty meaning
    for var in variants:
        if var not in lib_names or var not in lib_codes:
            errors.append(f"lib.rs variant `{var}` missing as_str() or code() arm")
            continue
        if var not in by_variant:
            errors.append(f"MISSING entry in harness/err_codes.json for lib.rs variant `{var}` ({lib_names[var]} = {lib_codes[var]})")
            continue
        e = by_variant[var]
        if e.get("name") != lib_names[var]:
            errors.append(f"Name mismatch for `{var}`: json={e.get('name')!r} vs lib.rs={lib_names[var]!r}")
        if e.get("code") != lib_codes[var]:
            errors.append(f"Code mismatch for `{var}`: json={e.get('code')!r} vs lib.rs={lib_codes[var]!r}")
        meaning = e.get("meaning")
        if not isinstance(meaning, str) or not meaning.strip():
            errors.append(f"Empty or missing one-line meaning for `{var}`")
        if ffi_names.get(lib_codes[var]) != lib_names[var]:
            errors.append(
                f"FFI cowrie_err_name mismatch for code {lib_codes[var]}: "
                f"ffi.rs={ffi_names.get(lib_codes[var])!r} vs lib.rs={lib_names[var]!r}"
            )

    # Check for stale entries in err_codes.json not in lib.rs
    variant_set = set(variants)
    for var in by_variant:
        if var not in variant_set:
            errors.append(f"Extra entry in harness/err_codes.json not present in lib.rs: `{var}`")

    # Check unique numeric codes and unique code names
    seen_codes: set[int] = set()
    seen_names: set[str] = set()
    for e in entries:
        c = e.get("code")
        n = e.get("name")
        if c in seen_codes:
            errors.append(f"Duplicate numeric code in err_codes.json: {c}")
        seen_codes.add(c)
        if n in seen_names:
            errors.append(f"Duplicate code name in err_codes.json: {n}")
        seen_names.add(n)

    if errors:
        for err in errors:
            print(f"FAIL: {err}", file=sys.stderr)
        return 1

    print(
        f"ERR_CODES ABI CHECK PASS: {len(variants)}/{len(variants)} CowrieError variants "
        f"(codes 1..={max(lib_codes.values())}) match lib.rs, ffi.rs, and harness/err_codes.json"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
