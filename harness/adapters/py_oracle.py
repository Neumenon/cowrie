#!/usr/bin/env python3
"""Persistent JSONL wrapper around the untouched independent pure-Python COWR v1 oracle
(`tests/independent_cowr_oracle.py`).

Protocol (stdin -> stdout, one JSON object per line):
  Request:  {"ping": true}       -> Response: {"ready": true}
  Request:  {"hex": "<bytes>"}   -> Response: {"code": <int|null>, "cid_hex": <str|null>, "bytes_hex": null}
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
TESTS_DIR = ROOT / "tests"
ERR_CODES_PATH = ROOT / "harness" / "err_codes.json"

if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

from independent_cowr_oracle import OracleError, verify_and_decode_cowr  # noqa: E402


def load_code_map() -> dict[str, int]:
    data = json.loads(ERR_CODES_PATH.read_text(encoding="utf-8"))
    mapping = {"OK": 0, "ACCEPT": 0}
    for entry in data["codes"]:
        mapping[entry["name"]] = int(entry["code"])
    return mapping


def main() -> int:
    code_map = load_code_map()
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        req = json.loads(line)
        if req.get("ping"):
            sys.stdout.write(json.dumps({"ready": True}) + "\n")
            sys.stdout.flush()
            continue

        buf = bytes.fromhex(req["hex"])
        try:
            res = verify_and_decode_cowr(buf)
            out = {
                "code": 0,
                "cid_hex": res["cid"].hex(),
                "bytes_hex": None,
            }
        except OracleError as oe:
            num = code_map.get(oe.code)
            if num is None:
                out = {
                    "code": 33,
                    "cid_hex": None,
                    "bytes_hex": None,
                    "error": f"unmapped OracleError code: {oe.code}",
                }
            else:
                out = {
                    "code": num,
                    "cid_hex": None,
                    "bytes_hex": None,
                }
        except Exception as exc:  # pragma: no cover - surface unexpected oracle crash
            out = {
                "code": 33,
                "cid_hex": None,
                "bytes_hex": None,
                "error": f"unexpected python oracle exception: {exc!r}",
            }

        sys.stdout.write(json.dumps(out) + "\n")
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
