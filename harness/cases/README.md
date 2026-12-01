# Cowrie Adversarial Case Manifests (`harness/cases/`)

> **Rule: Expectations are frozen ABI; changing one requires a [`FINDINGS.md`](../FINDINGS.md) entry and a code commit that justifies it.**

Never edit an `expect` field in `harness/cases/*.jsonl` just to make a failing build green. Every `expect` entry pins Cowrie's wire-level disposition contract (`OK(0)` + `cid`, or an exact `ERR_*` numeric code from [`harness/err_codes.json`](../err_codes.json)).

## Required Procedure to Change an Expectation

1. **Record the finding first** in [`harness/FINDINGS.md`](../FINDINGS.md) — document the exact case ID(s), input bytes, observed vs. expected disposition across oracles, and root cause in the codec or oracle.
2. **Land the justifying code commit** fixing the codec / oracle behavior (with unit regression coverage in `crates/cowrie-core/`).
3. **Update the expectation + add a regression case** in a dedicated follow-up commit referencing the `FINDINGS.md` ID and the code commit hash, and mark the finding resolved in `FINDINGS.md`.

Reference examples in git history:
- `FINDING-01` → codec/oracle fix [`65a481b`] → expectation update & regression `R01_map_trunc_alloc_lie` [`760ce22`].
- `FINDING-02` → codec fix [`75c3c94`] → expectation update & regression `H16b_cwrf_wrong_start_magic` [`760ce22`].

## Manifest Layout (146 Cases, Text-Only JSONL)

| File | Cases | Scope |
|---|---:|---|
| `00_ported_vectors.jsonl` | 34 | Ported `tests/vectors.json` negatives (`N01`–`N12`), DoS bombs (`D01`–`D08`), and shard/tensor bitflips (`C00`–`C09`, `CT00`–`CT03`) with verbatim IDs |
| `01_varint_aliasing.jsonl` | 18 | LEB128 overflows, non-minimal encodings, EOF continuations, `TAG_INT`/`TAG_UINT`/fixint aliasing boundaries |
| `02_float_canonicality.jsonl` | 14 | `-0.0`, sNaN/qNaN payloads, width/endian traps, and canonical `+0.0`/`qNaN`/`±Inf` accepts |
| `03_prefix_truncation.jsonl` | 51 | Exhaustive prefix-cut sweeps across UTF-8, float64, and map-with-array frames + `R01_map_trunc_alloc_lie` |
| `04_header_meta_and_abi.jsonl` | 29 | Header/meta/padding/reserved tags, CWRF/CWSP trailer & HMAC precedence, and error-ABI gap fillers |

## JSONL Case Schema

One JSON object per line; **no binary payloads are committed** — all payloads are derived deterministically at load time from hex seeds + `ops`:

```json
{
  "id": "UNIQUE_CASE_ID",
  "cls": "family_name",
  "seed_hex": "434f5752010201000040",
  "ops": [{"op": "set", "off": 7, "val": "01"}],
  "expect": {"code": "ERR_NON_CANONICAL_FLAGS"},
  "oracles": ["rust", "py", "wasm", "bend"],
  "max_allocs": 0,
  "note": "Short justification"
}
```

- `ops`: ordered list of load-time mutations (`flip`, `set`, `insert`, `delete`, `truncate`, `splice`, `repeat`, `permute`).
- `expect`: one or more of `code` (`ERR_*` name or numeric code), `cid` (68-hex-char 34-byte multihash), `accept` (`true`/`false`), or `any_of` (list of codes).
- `oracles`: required oracles for the case (`rust`, `py`, `wasm`, `bend`). Every listed active oracle must agree and match `expect`; an unavailable required oracle fails with exit code `2`.
- `max_allocs`: optional heap allocation ceiling enforced on `rust` (`cowrie_frame_verify`).
