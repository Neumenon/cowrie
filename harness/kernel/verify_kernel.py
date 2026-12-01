#!/usr/bin/env python3
"""Verify the committed Bend kernel artifact against formal/CowrieKernel.bend.

Exit codes:
  0  KERNEL PROVENANCE OK       — recompiled artifact is bit-identical
  1  KERNEL PROVENANCE MISMATCH — same compiler build, different output (source/toolchain drift)
  3  TOOLCHAIN-DIFF             — compiler build differs from the pinned one; not comparable
"""
import hashlib
import json
import os
import pathlib
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
PROV = json.load(open(ROOT / "harness/kernel/PROVENANCE.json"))
BEND_BIN = os.environ.get("BEND_BIN", "/home/omen/toolchains/bend-2.0.35/rel/bend/bin/bend")


def sha(p):
    return hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()


compiler = pathlib.Path(BEND_BIN).resolve().parent / "bend-runtime"
want_compiler = PROV.get("compiler_sha256")
if not pathlib.Path(BEND_BIN).exists():
    print(f"TOOLCHAIN-DIFF: bend compiler not found at {BEND_BIN} — cannot verify provenance")
    sys.exit(3)
if want_compiler and compiler.exists():
    got_compiler = sha(compiler)
    if got_compiler != want_compiler:
        print(
            f"TOOLCHAIN-DIFF: compiler {got_compiler[:12]} != pinned {want_compiler[:12]}\n"
            f"  artifact is not comparable under this compiler build; rerun with the pinned bundle\n"
            f"  (or update PROVENANCE.json deliberately with `make kernel-build`)"
        )
        sys.exit(3)

out = pathlib.Path(tempfile.gettempdir()) / "k-verify.mjs"
if out.exists():
    out.unlink()  # never let a stale artifact stand in for a fresh compile
subprocess.run([BEND_BIN, str(ROOT / "formal/CowrieKernel.bend"), "-o", str(out)], check=True)
if not out.exists():
    print(f"TOOLCHAIN-DIFF: compiler produced no output at {out} — cannot verify")
    sys.exit(3)
got = sha(out)
print(f"want={PROV['sha256']}\ngot ={got}")
if got == PROV["sha256"]:
    print("KERNEL PROVENANCE OK")
    sys.exit(0)
print("KERNEL PROVENANCE MISMATCH — source or compiler produced a different kernel; update PROVENANCE.json deliberately if this is intended")
sys.exit(1)
