#!/usr/bin/env node
/**
 * Persistent JSONL wrapper around the formally verified Bend 2.0.35 kernel
 * (`cowrie_kernel_verified.mjs`, reusing the exact invocation from `formal/differential_lockstep.mjs`)
 * with optional lockstep cross-check against the Lean 4.34 native oracle (`cowrie-lean-oracle`).
 *
 * Usage: node harness/adapters/bend_oracle.mjs <path-to-cowrie_kernel_verified.mjs> [path-to-cowrie-lean-oracle]
 *
 * Honesty contract:
 *   - If the Bend kernel module is missing, exits non-zero so the Rust adapter reports UNAVAILABLE (never PASS).
 *   - Only returns a numeric `code` when one of the formally verified Bend predicates
 *     (`is_valid_header_meta`, `verify_canon_int_zero_alloc`, `verify_canon_f64`,
 *      `verify_map_keys`, `all_dict_keys_used`, `statepage_parse_precedence`) directly decides the input.
 *   - For inputs outside the formal model's scope (e.g. raw LEB128 overlong bytes, UTF-8 errors,
 *     depth bombs, OOM counts, SHA-256 Merkle bitflips), returns `{"code": null}` (UNAVAILABLE, never PASS).
 */

import fs from "node:fs";
import readline from "node:readline";
import { spawnSync } from "node:child_process";
import { pathToFileURL } from "node:url";

const kernelMjsPath = process.argv[2];
const leanBinPath = process.argv[3] || "";

if (!kernelMjsPath || !fs.existsSync(kernelMjsPath)) {
  process.stderr.write(`Bend kernel module not found: ${kernelMjsPath || "<unset>"}\n`);
  process.exit(2);
}

const bendMod = await import(pathToFileURL(kernelMjsPath).href);
const B = bendMod.default || bendMod;

// Exact Bend runtime interop helpers from `formal/differential_lockstep.mjs`
let useTaggedBool = false;
try {
  const probe = B["SPEC.bnot"](true);
  useTaggedBool = typeof probe !== "boolean";
} catch {
  useTaggedBool = true;
}
const toB = (b) => (useTaggedBool ? { $: b ? "True" : "False" } : Boolean(b));
const fromB = (v) => (typeof v === "boolean" ? v : v.$ === "True");
const ST = (tag, fields = {}) => ({ $: `SPEC.${tag}`, ...fields });
const tagOf = (v) => (v && typeof v.$ === "string" && v.$.startsWith("SPEC.") ? v.$.slice(5) : v.$);
const toList = (arr) => {
  let out = { $: "Nil" };
  for (let i = arr.length - 1; i >= 0; i--) {
    out = { $: "Con", head: arr[i], tail: out };
  }
  return out;
};

const hasLean = Boolean(leanBinPath && fs.existsSync(leanBinPath));

function queryLean(cmd) {
  if (!hasLean) return null;
  const r = spawnSync(leanBinPath, { input: cmd + "\n", encoding: "utf8" });
  if (r.status !== 0) return null;
  return r.stdout.trim();
}

function fromHex(hex) {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = parseInt(hex.slice(2 * i, 2 * i + 2), 16);
  }
  return out;
}

function asciiAt(u8, off, len) {
  if (u8.length < off + len) return "";
  let s = "";
  for (let i = 0; i < len; i++) s += String.fromCharCode(u8[off + i]);
  return s;
}

/**
 * Decode a strictly minimal u64 LEB128 varint ONLY to feed syntactically valid values
 * into the formal Bend/Lean AST predicates. Returns `null` if truncated or non-canonical
 * (because LEB128 wire encoding is outside Bend/Lean's modeled AST domain).
 */
function decodeMinimalUvarint(u8, pos) {
  let val = 0n;
  let shift = 0n;
  const start = pos;
  while (true) {
    if (pos >= u8.length) return null;
    const b = u8[pos++];
    if (shift >= 64n || (shift === 63n && (b & 0x7f) > 1)) return null;
    val |= BigInt(b & 0x7f) << shift;
    if ((b & 0x80) === 0) {
      if (pos - start > 1 && b === 0) return null;
      return { val, pos };
    }
    shift += 7n;
  }
}

const I64_MAX = (1n << 63n) - 1n;
const UNAVAIL = { code: null, cid_hex: null, bytes_hex: null };
const utf8Dec = new TextDecoder("utf-8", { fatal: true });

function bytesCmp(a, b) {
  const m = Math.min(a.length, b.length);
  for (let i = 0; i < m; i++) {
    if (a[i] !== b[i]) return a[i] < b[i] ? -1 : 1;
  }
  return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
}

function evalBytes(u8, hmacKeyHex) {
  // 1. CWSP StatePage HMAC-first precedence (`L36` / `F13`)
  if (u8.length >= 16478 && asciiAt(u8, 0, 4) === "CWRF" && asciiAt(u8, 64, 4) === "CWSP") {
    const dv = new DataView(u8.buffer, u8.byteOffset, u8.byteLength);
    const flags = dv.getUint16(6, true);
    const frameCount = dv.getUint32(8, true);
    const tensorCount = dv.getUint32(12, true);
    const planeAOff = dv.getBigUint64(16, true);
    const planeALen = dv.getBigUint64(24, true);
    const hdrValid =
      flags === 1 && frameCount === 0 && tensorCount === 1 && planeAOff === 64n && planeALen === 276n;
    const hmacFlag = u8[75];
    const hasKey = Boolean(hmacKeyHex && hmacKeyHex.length > 0);
    // Bend/Lean model does not compute cryptographic HMAC-SHA256; when hasKey && hmacFlag===1,
    // macValid cannot be decided without SHA-256, so return UNAVAIL honestly.
    if (hasKey && hmacFlag === 1) {
      return UNAVAIL;
    }
    const macValid = false;

    const bendTag = tagOf(
      B.statepage_parse_precedence(toB(hasKey), BigInt(hmacFlag), toB(macValid), toB(hdrValid))
    );
    if (hasLean) {
      const leanTag = queryLean(`SP_PRECEDENCE ${hasKey ? 1 : 0} ${hmacFlag} 0 ${hdrValid ? 1 : 0}`);
      if (leanTag !== null && leanTag !== bendTag) {
        return { code: 33, cid_hex: null, bytes_hex: null, error: `bend(${bendTag}) != lean(${leanTag})` };
      }
    }
    if (bendTag === "SpAuthMacMismatch") return { code: 32, cid_hex: null, bytes_hex: null };
    if (bendTag === "SpNonCanonicalFlags") return { code: 4, cid_hex: null, bytes_hex: null };
    if (bendTag === "SpInvalidContract") return { code: 27, cid_hex: null, bytes_hex: null };
    // SpOk requires SHA-256 payload verification, outside Bend/Lean scope
    return UNAVAIL;
  }

  // 2. Plane A COWR v1 frames
  if (u8.length < 8 || asciiAt(u8, 0, 4) !== "COWR" || u8[4] !== 1) {
    return UNAVAIL;
  }

  // 2a. Header metadata (`L26`): B.is_valid_header_meta + Lean HEADER_META_BYTE
  const authByte = u8[5];
  const epi = u8[6];
  const flags = u8[7];
  const low4 = BigInt(authByte & 0x0f);
  const res3 = BigInt((authByte >>> 4) & 0x07);
  const bendMetaOk = fromB(B.is_valid_header_meta(low4, res3, BigInt(epi), BigInt(flags)));
  if (hasLean) {
    const leanMeta = queryLean(`HEADER_META_BYTE ${authByte} ${epi} ${flags}`);
    if (leanMeta !== null && (leanMeta === "1") !== bendMetaOk) {
      return { code: 33, cid_hex: null, bytes_hex: null, error: `header_meta bend(${bendMetaOk}) != lean(${leanMeta})` };
    }
  }
  if (!bendMetaOk) {
    return { code: 4, cid_hex: null, bytes_hex: null };
  }

  // Parse header key dictionary (strictly valid minimal UTF-8 sorted keys only; otherwise UNAVAIL)
  let pos = 8;
  const nkRes = decodeMinimalUvarint(u8, pos);
  if (!nkRes) return UNAVAIL;
  const nkeysBig = nkRes.val;
  pos = nkRes.pos;
  if (nkeysBig > 64n) return UNAVAIL; // Keep unary Peano Nat in Bend fast
  const nkeys = Number(nkeysBig);

  let prevKey = null;
  for (let i = 0; i < nkeys; i++) {
    const klRes = decodeMinimalUvarint(u8, pos);
    if (!klRes) return UNAVAIL;
    if (klRes.val > BigInt(u8.length - klRes.pos)) return UNAVAIL;
    const klen = Number(klRes.val);
    pos = klRes.pos;
    const kb = u8.subarray(pos, pos + klen);
    pos += klen;
    if (prevKey !== null && bytesCmp(kb, prevKey) <= 0) {
      // Unsorted or duplicate dictionary key is byte-lexicographical (not modeled by Bend AST)
      return UNAVAIL;
    }
    try {
      utf8Dec.decode(kb);
    } catch {
      return UNAVAIL;
    }
    prevKey = kb;
  }

  if (pos >= u8.length) return UNAVAIL;
  const tag = u8[pos++];

  // 2b. Canonical integers (`L10`/`L11`): WFix / WTagIntPos / WTagIntNeg / WTagUint
  if (nkeys === 0 && ((tag >= 0x40 && tag <= 0xbf) || tag === 0x03 || tag === 0x09)) {
    let wObj = null;
    let leanKind = "";
    let leanVal = 0n;
    let rejectCode = 0;

    if (tag >= 0x40 && tag <= 0xbf) {
      if (pos !== u8.length) return UNAVAIL;
      const n = BigInt(tag - 0x40);
      wObj = ST("WFix", { n });
      leanKind = "WFix";
      leanVal = n;
    } else if (tag === 0x03) {
      const uRes = decodeMinimalUvarint(u8, pos);
      if (!uRes || uRes.pos !== u8.length) return UNAVAIL;
      const u = uRes.val;
      const v = (u >> 1n) ^ -(u & 1n);
      if (hasLean) {
        const zz = queryLean(`ZIGZAG ${v.toString()}`);
        if (zz !== null) {
          const [encU, decI] = zz.split(" ");
          if (encU !== u.toString() || decI !== v.toString()) {
            return { code: 33, cid_hex: null, bytes_hex: null, error: `lean zigzag mismatch on ${v}` };
          }
        }
      }
      if (v >= 0n) {
        const clamped = v < 128n ? v : 128n;
        wObj = ST("WTagIntPos", { n: clamped });
        leanKind = "WTagIntPos";
        leanVal = clamped;
      } else {
        wObj = ST("WTagIntNeg", { m: 1n });
        leanKind = "WTagIntNeg";
        leanVal = 1n;
      }
      rejectCode = 6; // ERR_NON_CANONICAL_INT
    } else if (tag === 0x09) {
      const uRes = decodeMinimalUvarint(u8, pos);
      if (!uRes || uRes.pos !== u8.length) return UNAVAIL;
      const u = uRes.val;
      const uModel = u <= I64_MAX ? (u < 160n ? u : 159n) : 160n;
      wObj = ST("WTagUint", { u: uModel });
      leanKind = "WTagUint";
      leanVal = uModel;
      rejectCode = 7; // ERR_NON_CANONICAL_UINT
    }

    const bendVer = fromB(B.verify_canon_int_zero_alloc(128n, 160n, wObj));
    const bendDec = B.decode_canon_int(128n, 160n, wObj);
    if (bendVer !== (bendDec.$ === "Some")) {
      return { code: 33, cid_hex: null, bytes_hex: null, error: "bend verify/decode int mismatch" };
    }
    if (hasLean) {
      const leanOk = queryLean(`WIRE_INT ${leanKind} 128 160 ${leanVal.toString()}`);
      if (leanOk !== null && (leanOk === "1") !== bendVer) {
        return { code: 33, cid_hex: null, bytes_hex: null, error: `wire_int bend(${bendVer}) != lean(${leanOk})` };
      }
    }
    return bendVer
      ? { code: 0, cid_hex: null, bytes_hex: null }
      : { code: rejectCode, cid_hex: null, bytes_hex: null };
  }

  // 2c. Canonical Float64 (`L31`): B.verify_canon_f64 + Lean F64_BITS (exact u64)
  if (nkeys === 0 && tag === 0x04) {
    if (pos + 8 !== u8.length) return UNAVAIL;
    const dv = new DataView(u8.buffer, u8.byteOffset, u8.byteLength);
    const bits = dv.getBigUint64(pos, true);
    let fKind;
    if (bits === 0n) {
      fKind = ST("FPosZero");
    } else if (bits === 0x8000_0000_0000_0000n) {
      fKind = ST("FNegZero");
    } else if (bits === 0x7ff0_0000_0000_0000n) {
      fKind = ST("FInf", { pos: toB(true) });
    } else if (bits === 0xfff0_0000_0000_0000n) {
      fKind = ST("FInf", { pos: toB(false) });
    } else if (bits === 0x7ff8_0000_0000_0000n) {
      fKind = ST("FCanonQNaN");
    } else if (
      (bits & 0x7ff0_0000_0000_0000n) === 0x7ff0_0000_0000_0000n &&
      (bits & 0x000f_ffff_ffff_ffffn) !== 0n
    ) {
      fKind = ST("FNonCanonNaN", { payload: 1n });
    } else {
      fKind = ST("FFinite", { bits: 1n });
    }

    const bendOk = fromB(B.verify_canon_f64(fKind));
    if (hasLean) {
      const leanOut = queryLean(`F64_BITS ${bits.toString()}`);
      if (leanOut !== null) {
        const leanOk = leanOut.split(" ")[1] === "1";
        if (leanOk !== bendOk) {
          return { code: 33, cid_hex: null, bytes_hex: null, error: `f64 bend(${bendOk}) != lean(${leanOk})` };
        }
      }
    }
    return bendOk
      ? { code: 0, cid_hex: null, bytes_hex: null }
      : { code: 8, cid_hex: null, bytes_hex: null };
  }

  // 2d. Map key sorting / bounds / unused-dict-key (`L22`): B.verify_map_keys + B.all_dict_keys_used + Lean MAP_KEYS
  if (tag === 0x08) {
    const cntRes = decodeMinimalUvarint(u8, pos);
    if (!cntRes || cntRes.val > 64n) return UNAVAIL;
    const cnt = Number(cntRes.val);
    pos = cntRes.pos;
    if (cnt * 2 > u8.length - pos) return UNAVAIL;

    const ks = [];
    for (let i = 0; i < cnt; i++) {
      const kiRes = decodeMinimalUvarint(u8, pos);
      if (!kiRes || kiRes.val > 128n) return UNAVAIL;
      ks.push(Number(kiRes.val));
      pos = kiRes.pos;
      // Only handle simple scalar map values (null/bool/fixint) to stay strictly inside formal model
      if (pos >= u8.length) return UNAVAIL;
      const vtag = u8[pos++];
      if (!(vtag === 0x00 || vtag === 0x01 || vtag === 0x02 || (vtag >= 0x40 && vtag <= 0xbf))) {
        return UNAVAIL;
      }
    }
    if (pos !== u8.length) return UNAVAIL;

    const ksList = toList(ks.map(BigInt));
    const keysOk = fromB(B.verify_map_keys(BigInt(nkeys), ksList));
    const usedOk = fromB(B.all_dict_keys_used(BigInt(nkeys), ksList));
    const bendAllOk = keysOk && usedOk;
    if (hasLean) {
      const leanCmd = ["MAP_KEYS", String(nkeys), ...ks.map(String)].join(" ");
      const leanOut = queryLean(leanCmd);
      if (leanOut !== null && (leanOut === "1") !== bendAllOk) {
        return { code: 33, cid_hex: null, bytes_hex: null, error: `map_keys bend(${bendAllOk}) != lean(${leanOut})` };
      }
    }
    if (bendAllOk) return { code: 0, cid_hex: null, bytes_hex: null };
    if (!keysOk) {
      let prev = -1;
      for (const k of ks) {
        if (k >= nkeys) return { code: 13, cid_hex: null, bytes_hex: null }; // ERR_BAD_DICT_INDEX
        if (k === prev) return { code: 9, cid_hex: null, bytes_hex: null }; // ERR_DUPLICATE_KEY
        if (k < prev) return { code: 11, cid_hex: null, bytes_hex: null }; // ERR_UNSORTED_MAP_KEYS
        prev = k;
      }
      return { code: 11, cid_hex: null, bytes_hex: null };
    }
    return { code: 14, cid_hex: null, bytes_hex: null }; // ERR_UNUSED_DICT_KEY
  }

  // 2e. Unused dict key on simple scalar root (`nkeys > 0`, root is null/bool/fixint)
  if (nkeys > 0 && (tag === 0x00 || tag === 0x01 || tag === 0x02 || (tag >= 0x40 && tag <= 0xbf))) {
    if (pos !== u8.length) return UNAVAIL;
    const usedOk = fromB(B.all_dict_keys_used(BigInt(nkeys), toList([])));
    if (hasLean) {
      const leanOut = queryLean(`MAP_KEYS ${nkeys}`);
      if (leanOut !== null && (leanOut === "1") !== usedOk) {
        return { code: 33, cid_hex: null, bytes_hex: null, error: `unused_dict bend(${usedOk}) != lean(${leanOut})` };
      }
    }
    return usedOk
      ? { code: 0, cid_hex: null, bytes_hex: null }
      : { code: 14, cid_hex: null, bytes_hex: null };
  }

  return UNAVAIL;
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (rawLine) => {
  const line = rawLine.trim();
  if (!line) return;
  const req = JSON.parse(line);
  if (req.ping) {
    process.stdout.write(JSON.stringify({ ready: true, lean: hasLean }) + "\n");
    return;
  }
  const u8 = fromHex(req.hex);
  const out = evalBytes(u8, req.hmac_key_hex || null);
  process.stdout.write(JSON.stringify(out) + "\n");
});
