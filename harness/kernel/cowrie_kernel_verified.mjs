function word_to_u32(w) {
  let x = 0;
  for (let i = 0; w.$ === "WCon"; i++) {
    x |= Number(w.head) << i;
    w = w.tail;
  }
  return x >>> 0;
}

function u32_to_word(x) {
  let w = {$: "WNil"};
  for (let i = 31; i >= 0; i--) {
    w = {$: "WCon", head: ((x >>> i) & 1) === 1, tail: w};
  }
  return w;
}

function cmp_new(a, b) {
  return {$: a < b ? "LT"
    : a === b ? "EQ" : "GT"};
}

function nat_divmod(a, b) {
  return b === 0 ? {$: "Tuple", fst: 0, snd: a}
    : {$: "Tuple", fst: Math.trunc(a / b), snd: a % b};
}

function nat_chk(n) {
  if (n > 281474976710655) {
    throw "bend: a Nat past the largest immediate 2^48-1";
  }
  return n;
}

function nat_host(n) {
  const int = typeof n === "bigint" || Number.isInteger(n);
  if (int && n >= 0 && n <= 2 ** 53) {
    return Number(n);
  }
  return { [Symbol.toPrimitive]() { throw "bend: a Nat past the largest immediate 2^48-1"; } };
}

function f32_show(x) {
  if (x !== x) {
    return "nan";
  }
  if (!Number.isFinite(x) || Object.is(x, -0)) {
    return x < 0 ? "-inf"
      : x === 0 ? "-0" : "inf";
  }
  let s = "x";
  for (let p = 1; p <= 9 && f32_round(s) !== x; p += 1) {
    s = String(Number(x.toExponential(p - 1)));
  }
  return s;
}

function f32_bits(x) {
  return new Uint32Array(new Float32Array([x]).buffer)[0];
}

function f32_from_bits(u) {
  return new Float32Array(new Uint32Array([u]).buffer)[0];
}

function f32_read(s) {
  const re = /^\s*[+-]?((\d+\.?\d*|\.\d+)(e[+-]?\d+)?|inf(inity)?|nan)$/i;
  const v = f32_round(s.replace(/inf\w*/i, "Infinity"));
  return re.test(s) ? {$: "Some", value: v} : {$: "None"};
}

const f32_round = function f32_round(s) {
  const d = Number(s);
  const a = Math.abs(d);
  const f = Math.fround(a);
  const g = 2 * a - Math.min(f, 2 ** 128);
  if (g === f || Math.fround(g) !== g || g === Infinity) {
    return Math.sign(d) * f;
  }
  let k = 0;
  while (a * 2 ** k % 1 !== 0) {
    k += 1;
  }
  const [, i, r, e] = /(\d*)\.?(\d*)(?:e([+-]?\d+))?$/i.exec(s);
  const n = Number(e ?? 0) - r.length;
  const x = BigInt(i + r) * 2n ** BigInt(k) * 10n ** BigInt(Math.max(n, 0));
  const y = BigInt(a * 2 ** k) * 10n ** BigInt(Math.max(-n, 0));
  return Math.sign(d) * (x === y || x > y !== g > f ? f : g);
};

function char_new(code) {
  if (code > 0x10FFFF || (code >= 0xD800 && code <= 0xDFFF)) {
    throw "bend: " + code + " is not a Unicode scalar value";
  }
  return String.fromCodePoint(code);
}

// Array
// =====

function array_new(d, v) {
  if (d > 31) {
    throw "bend: an array past the deepest block class 31";
  }
  return Array(2 ** d).fill(v);
}

function array_node(a, b) {
  if (a.length !== b.length) {
    throw "bend: runtime fail-stop";
  }
  return a.concat(b);
}

function array_rmw(a, i, f) {
  const at = i % a.length;
  const old = a[at];
  a[at] = f(old);
  return {$: "Tuple", fst: a, snd: old};
}

// Run
// ===

function run_tail(f, x) {
  return {$: "$JMP", f: f.j?.f === f ? f.j : f, x: [x]};
}

function run_clo(j) {
  const f = (x) => run_loop(j(x));
  f.j = j;
  j.f = f;
  return f;
}

function run_loop(r) {
  while (r !== null && typeof r === "object" && r.$ === "$JMP") {
    r = r.f(...r.x);
  }
  return r;
}

function run_lib(f, n) {
  return (...a) => a.length < n ? run_lib((...b) => f(...a, ...b), n - a.length)
    : f(...a);
}

// Effect
// ======

const $0eff = Object.create(null);

function io_eff(k, run, need) {
  if (k in $0eff) {
    throw new Error("bend: two effects register " + k);
  }
  $0eff[k] = { run, need };
}
// Program
// =======

function $SPEC$058bor$(_a_0, _b_0) {
  if (_a_0) {
    return true;
  } else {
    return _b_0;
  }
}

function $SPEC$058band$(_a_0, _b_0) {
  if (_a_0) {
    return _b_0;
  } else {
    return false;
  }
}

function $SPEC$058bnot$(_a_0) {
  if (_a_0) {
    return false;
  } else {
    return true;
  }
}

function $SPEC$058implies$(_a_0, _b_0) {
  if (_a_0) {
    return _b_0;
  } else {
    return true;
  }
}

function $SPEC$058bool_eq$(_a_0, _b_0) {
  if (_a_0) {
    if (_b_0) {
      return true;
    } else {
      return false;
    }
  } else {
    if (!_b_0) {
      return true;
    } else {
      return false;
    }
  }
}

function $SPEC$058nat_eq$($0, $1) {
  for (;;) {
    {
      const _a_0 = $0;
      const _b_0 = $1;
      if (_a_0 === 0) {
        if (_b_0 === 0) {
          return true;
        } else {
          return false;
        }
      } else {
        const __1 = (_a_0 - 1);
        if (_b_0 === 0) {
          return false;
        } else {
          const _pb_0 = (_b_0 - 1);
          $0 = __1;
          $1 = _pb_0;
          continue;
        }
      }
    }
  }
}

function $SPEC$058nat_le$($0, $1) {
  for (;;) {
    {
      const _a_0 = $0;
      const _b_0 = $1;
      if (_a_0 === 0) {
        return true;
      } else {
        const __0 = (_a_0 - 1);
        if (_b_0 === 0) {
          return false;
        } else {
          const _pb_0 = (_b_0 - 1);
          $0 = __0;
          $1 = _pb_0;
          continue;
        }
      }
    }
  }
}

function $SPEC$058nat_lt$(_a_0, _b_0) {
  return $SPEC$058nat_le$(nat_chk(_a_0 + 1), _b_0);
}

function $SPEC$058nat_add$(_a_0, _b_0) {
  if (_a_0 === 0) {
    return _b_0;
  } else {
    const _p_0 = (_a_0 - 1);
    return nat_chk(($SPEC$058nat_add$(_p_0, _b_0)) + 1);
  }
}

function $SPEC$058nat_sub$($0, $1) {
  for (;;) {
    {
      const _a_0 = $0;
      const _b_0 = $1;
      if (_a_0 === 0) {
        return TAB_0[Math.min(_b_0, 1)];
      } else {
        const _pa_0 = (_a_0 - 1);
        if (_b_0 === 0) {
          return nat_chk(_pa_0 + 1);
        } else {
          const _pb_0 = (_b_0 - 1);
          $0 = _pa_0;
          $1 = _pb_0;
          continue;
        }
      }
    }
  }
}

function $SPEC$058nat_min$(_a_0, _b_0) {
  if (_a_0 === 0) {
    return 0;
  } else {
    const __0 = (_a_0 - 1);
    if (_b_0 === 0) {
      return 0;
    } else {
      const _pb_0 = (_b_0 - 1);
      return nat_chk(($SPEC$058nat_min$(__0, _pb_0)) + 1);
    }
  }
}

function $SPEC$058nat_max$(_a_0, _b_0) {
  if (_a_0 === 0) {
    return _b_0;
  } else {
    const _pa_0 = (_a_0 - 1);
    if (_b_0 === 0) {
      return nat_chk(_pa_0 + 1);
    } else {
      const _pb_0 = (_b_0 - 1);
      return nat_chk(($SPEC$058nat_max$(_pa_0, _pb_0)) + 1);
    }
  }
}

function $SPEC$058is_nonempty_nat$(_xs_0) {
  if (_xs_0.$ === "Nil") {
    return false;
  } else {
    return true;
  }
}

function $SPEC$058append_nat$(_xs_0, _ys_0) {
  if (_xs_0.$ === "Nil") {
    return _ys_0;
  } else {
    const _h_0 = _xs_0["head"];
    const _t_0 = _xs_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_nat$(_t_0, _ys_0))};
  }
}

function $SPEC$058nat_list_eq$(_xs_0, _ys_0) {
  if (_xs_0.$ === "Nil") {
    if (_ys_0.$ === "Nil") {
      return true;
    } else {
      return false;
    }
  } else {
    const _hx_0 = _xs_0["head"];
    const _tx_0 = _xs_0["tail"];
    if (_ys_0.$ === "Con") {
      const _hy_0 = _ys_0["head"];
      const _ty_0 = _ys_0["tail"];
      return $SPEC$058band$(($SPEC$058nat_eq$(_hx_0, _hy_0)), ($SPEC$058nat_list_eq$(_tx_0, _ty_0)));
    } else {
      return false;
    }
  }
}

function $SPEC$058nat_mem$(_xs_0, _target_0) {
  if (_xs_0.$ === "Nil") {
    return false;
  } else {
    const _x_0 = _xs_0["head"];
    const _rest_0 = _xs_0["tail"];
    return $SPEC$058bor$(($SPEC$058nat_eq$(_x_0, _target_0)), ($SPEC$058nat_mem$(_rest_0, _target_0)));
  }
}

function $SPEC$058nat_count_step$(_eq_0, _rest_cnt_0) {
  if (_eq_0) {
    return nat_chk(_rest_cnt_0 + 1);
  } else {
    return _rest_cnt_0;
  }
}

function $SPEC$058nat_count$(_xs_0, _target_0) {
  if (_xs_0.$ === "Nil") {
    return 0;
  } else {
    const _x_0 = _xs_0["head"];
    const _rest_0 = _xs_0["tail"];
    return $SPEC$058nat_count_step$(($SPEC$058nat_eq$(_x_0, _target_0)), ($SPEC$058nat_count$(_rest_0, _target_0)));
  }
}

function $SPEC$058append_lg$(_xs_0, _ys_0) {
  if (_xs_0.$ === "Nil") {
    return _ys_0;
  } else {
    const _h_0 = _xs_0["head"];
    const _t_0 = _xs_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_lg$(_t_0, _ys_0))};
  }
}

function $SPEC$058append_toks$(_xs_0, _ys_0) {
  if (_xs_0.$ === "Nil") {
    return _ys_0;
  } else {
    const _h_0 = _xs_0["head"];
    const _t_0 = _xs_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_toks$(_t_0, _ys_0))};
  }
}

function $SPEC$058append_ops$(_xs_0, _ys_0) {
  if (_xs_0.$ === "Nil") {
    return _ys_0;
  } else {
    const _h_0 = _xs_0["head"];
    const _t_0 = _xs_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_ops$(_t_0, _ys_0))};
  }
}

function $SPEC$058append_sym$(_xs_0, _ys_0) {
  if (_xs_0.$ === "Nil") {
    return _ys_0;
  } else {
    const _h_0 = _xs_0["head"];
    const _t_0 = _xs_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_sym$(_t_0, _ys_0))};
  }
}

function $SPEC$058append_ivf$(_xs_0, _ys_0) {
  if (_xs_0.$ === "Nil") {
    return _ys_0;
  } else {
    const _h_0 = _xs_0["head"];
    const _t_0 = _xs_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_ivf$(_t_0, _ys_0))};
  }
}

function $SPEC$058spec_tainted$(_a_0) {
  const _e_0 = _a_0["ext"];
  const _t_0 = _a_0["tainted"];
  return $SPEC$058bor$(_e_0, _t_0);
}

function $SPEC$058spec_auth_clean_bits$(_a_0) {
  const _c_0 = _a_0["clean_bits"];
  return _c_0;
}

function $SPEC$058spec_auth_ext_bit$(_a_0) {
  const _e_0 = _a_0["ext"];
  return _e_0;
}

function $SPEC$058spec_auth_tainted_bit$(_a_0) {
  const _t_0 = _a_0["tainted"];
  return _t_0;
}

function $SPEC$058spec_set_tainted$(_a_0) {
  const _c_0 = _a_0["clean_bits"];
  const _e_0 = _a_0["ext"];
  return {$: "SPEC.Auth", "clean_bits": _c_0, "ext": _e_0, "tainted": true};
}

function $SPEC$058spec_any_tainted$(_ps_0) {
  if (_ps_0.$ === "Nil") {
    return false;
  } else {
    const _h_0 = _ps_0["head"];
    const _t_0 = _ps_0["tail"];
    return $SPEC$058bor$(($SPEC$058spec_tainted$(_h_0)), ($SPEC$058spec_any_tainted$(_t_0)));
  }
}

function $SPEC$058spec_ledger_has_cid$(_lg_0, _cid_0) {
  if (_lg_0.$ === "Nil") {
    return false;
  } else {
    const _t_0 = _lg_0["head"];
    const _k_0 = _t_0["cid"];
    const _rest_0 = _lg_0["tail"];
    return $SPEC$058bor$(($SPEC$058nat_eq$(_k_0, _cid_0)), ($SPEC$058spec_ledger_has_cid$(_rest_0, _cid_0)));
  }
}

function $SPEC$058spec_select_lookup$(_eq_0, _a_0, _fb_0) {
  if (_eq_0) {
    return {$: "Some", "value": _a_0};
  } else {
    return _fb_0;
  }
}

function $SPEC$058spec_ledger_lookup$(_lg_0, _cid_0) {
  if (_lg_0.$ === "Nil") {
    return {$: "None"};
  } else {
    const _t_0 = _lg_0["head"];
    const _k_0 = _t_0["cid"];
    const _a_0 = _t_0["auth"];
    const _rest_0 = _lg_0["tail"];
    return $SPEC$058spec_select_lookup$(($SPEC$058nat_eq$(_k_0, _cid_0)), _a_0, ($SPEC$058spec_ledger_lookup$(_rest_0, _cid_0)));
  }
}

function $SPEC$058spec_opt_tainted$(_ma_0) {
  if (_ma_0.$ === "None") {
    return true;
  } else {
    const _a_0 = _ma_0["value"];
    return $SPEC$058spec_tainted$(_a_0);
  }
}

function $SPEC$058spec_existing_tainted$(_ma_0) {
  if (_ma_0.$ === "None") {
    return false;
  } else {
    const _a_0 = _ma_0["value"];
    return $SPEC$058spec_tainted$(_a_0);
  }
}

function $SPEC$058spec_parents_tainted$(_ps_0, _lg_0) {
  if (_ps_0.$ === "Nil") {
    return false;
  } else {
    const _p_0 = _ps_0["head"];
    const _rest_0 = _ps_0["tail"];
    return $SPEC$058bor$(($SPEC$058spec_opt_tainted$(($SPEC$058spec_ledger_lookup$(_lg_0, _p_0)))), ($SPEC$058spec_parents_tainted$(_rest_0, _lg_0)));
  }
}

function $SPEC$058spec_is_privileged$(_act_0) {
  if (_act_0.$ === "SPEC.ReadOnly") {
    return false;
  } else if (_act_0.$ === "SPEC.ShellExec") {
    return true;
  } else if (_act_0.$ === "SPEC.CredRead") {
    return true;
  } else if (_act_0.$ === "SPEC.FsWrite") {
    return true;
  } else {
    return true;
  }
}

function $SPEC$058spec_action_eq$(_a_0, _b_0) {
  if (_a_0.$ === "SPEC.ReadOnly") {
    if (_b_0.$ === "SPEC.ReadOnly") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.ShellExec") {
    if (_b_0.$ === "SPEC.ShellExec") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.CredRead") {
    if (_b_0.$ === "SPEC.CredRead") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.FsWrite") {
    if (_b_0.$ === "SPEC.FsWrite") {
      return true;
    } else {
      return false;
    }
  } else {
    if (_b_0.$ === "SPEC.NetExfil") {
      return true;
    } else {
      return false;
    }
  }
}

function $SPEC$058spec_tok_valid$(_tok_0, _cid_0, _act_0, _now_0) {
  const _tcid_0 = _tok_0["cid"];
  const _tact_0 = _tok_0["act"];
  const _texp_0 = _tok_0["expiry"];
  const _tsig_0 = _tok_0["sig_valid"];
  return $SPEC$058band$(_tsig_0, ($SPEC$058band$(($SPEC$058nat_eq$(_tcid_0, _cid_0)), ($SPEC$058band$(($SPEC$058spec_action_eq$(_tact_0, _act_0)), ($SPEC$058nat_le$(_now_0, _texp_0)))))));
}

function $SPEC$058spec_has_valid_tok$(_toks_0, _cid_0, _act_0, _now_0) {
  if (_toks_0.$ === "Nil") {
    return false;
  } else {
    const _tk_0 = _toks_0["head"];
    const _rest_0 = _toks_0["tail"];
    return $SPEC$058bor$(($SPEC$058spec_tok_valid$(_tk_0, _cid_0, _act_0, _now_0)), ($SPEC$058spec_has_valid_tok$(_rest_0, _cid_0, _act_0, _now_0)));
  }
}

function $SPEC$058spec_arg_ok_branch$(_tainted_0, _cid_0, _act_0, _toks_0, _has_pk_0, _now_0) {
  if (!_tainted_0) {
    return true;
  } else {
    return $SPEC$058band$(_has_pk_0, ($SPEC$058spec_has_valid_tok$(_toks_0, _cid_0, _act_0, _now_0)));
  }
}

function $SPEC$058spec_arg_ok$(_cid_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0) {
  return $SPEC$058spec_arg_ok_branch$(($SPEC$058spec_opt_tainted$(($SPEC$058spec_ledger_lookup$(_lg_0, _cid_0)))), _cid_0, _act_0, _toks_0, _has_pk_0, _now_0);
}

function $SPEC$058spec_all_args_ok$(_args_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0) {
  if (_args_0.$ === "Nil") {
    return true;
  } else {
    const _c_0 = _args_0["head"];
    const _rest_0 = _args_0["tail"];
    return $SPEC$058band$(($SPEC$058spec_arg_ok$(_c_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0)), ($SPEC$058spec_all_args_ok$(_rest_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0)));
  }
}

function $SPEC$058spec_valid_header_meta$(_low4_0, _res3_0, _epi_0, _flags_0) {
  return $SPEC$058band$(($SPEC$058nat_eq$(_flags_0, 0)), ($SPEC$058band$(($SPEC$058nat_eq$(_res3_0, 0)), ($SPEC$058band$(($SPEC$058band$(($SPEC$058nat_le$(1, _low4_0)), ($SPEC$058nat_le$(_low4_0, 15)))), ($SPEC$058band$(($SPEC$058nat_le$(1, _epi_0)), ($SPEC$058nat_le$(_epi_0, 3)))))))));
}

function $SPEC$058spec_gate$(_lg_0, _act_0, _args_0, _toks_0, _has_pk_0, _now_0) {
  return $SPEC$058bor$(($SPEC$058bnot$(($SPEC$058spec_is_privileged$(_act_0)))), ($SPEC$058band$(($SPEC$058is_nonempty_nat$(_args_0)), ($SPEC$058spec_all_args_ok$(_args_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0)))));
}

function $SPEC$058spec_action_to_code$(_act_0) {
  if (_act_0.$ === "SPEC.ReadOnly") {
    return 0;
  } else if (_act_0.$ === "SPEC.ShellExec") {
    return 1;
  } else if (_act_0.$ === "SPEC.CredRead") {
    return 2;
  } else if (_act_0.$ === "SPEC.FsWrite") {
    return 3;
  } else {
    return 4;
  }
}

function $SPEC$058spec_classify_ro_branch$(_is_ro_0) {
  if (_is_ro_0) {
    return {$: "SPEC.ReadOnly"};
  } else {
    return {$: "SPEC.ShellExec"};
  }
}

function $SPEC$058spec_classify_mcp_tool$(_pol_0, _verb_0, _allow_ro_0, _builtin_ro_0, _trust_ann_0, _hint_0) {
  if (_pol_0.$ === "Some") {
    const _act_0 = _pol_0["value"];
    return _act_0;
  } else {
    if (_verb_0.$ === "Some") {
      const _vact_0 = _verb_0["value"];
      return _vact_0;
    } else {
      return $SPEC$058spec_classify_ro_branch$(($SPEC$058bor$(_allow_ro_0, ($SPEC$058bor$(_builtin_ro_0, ($SPEC$058band$(_trust_ann_0, _hint_0)))))));
    }
  }
}

function $SPEC$058sym_eq$(_a_0, _b_0) {
  if (_a_0.$ === "SPEC.Lt") {
    if (_b_0.$ === "SPEC.Lt") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.Gt") {
    if (_b_0.$ === "SPEC.Gt") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.Pipe") {
    if (_b_0.$ === "SPEC.Pipe") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.Esc") {
    if (_b_0.$ === "SPEC.Esc") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.Hidden") {
    if (_b_0.$ === "SPEC.Hidden") {
      return true;
    } else {
      return false;
    }
  } else {
    if (_b_0.$ === "SPEC.Other") {
      return true;
    } else {
      return false;
    }
  }
}

function $SPEC$058sym_list_eq$(_xs_0, _ys_0) {
  if (_xs_0.$ === "Nil") {
    if (_ys_0.$ === "Nil") {
      return true;
    } else {
      return false;
    }
  } else {
    const _hx_0 = _xs_0["head"];
    const _tx_0 = _xs_0["tail"];
    if (_ys_0.$ === "Con") {
      const _hy_0 = _ys_0["head"];
      const _ty_0 = _ys_0["tail"];
      return $SPEC$058band$(($SPEC$058sym_eq$(_hx_0, _hy_0)), ($SPEC$058sym_list_eq$(_tx_0, _ty_0)));
    } else {
      return false;
    }
  }
}

function $SPEC$058strip_hidden$($0) {
  for (;;) {
    {
      const _xs_0 = $0;
      if (_xs_0.$ === "Nil") {
        return {$: "Nil"};
      } else {
        const _t_0 = _xs_0["head"];
        if (_t_0.$ === "SPEC.Hidden") {
          const _rest_0 = _xs_0["tail"];
          $0 = _rest_0;
          continue;
        } else if (_t_0.$ === "SPEC.Lt") {
          const _rest_1 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Lt"}, "tail": ($SPEC$058strip_hidden$(_rest_1))};
        } else if (_t_0.$ === "SPEC.Gt") {
          const _rest_2 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($SPEC$058strip_hidden$(_rest_2))};
        } else if (_t_0.$ === "SPEC.Pipe") {
          const _rest_3 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Pipe"}, "tail": ($SPEC$058strip_hidden$(_rest_3))};
        } else if (_t_0.$ === "SPEC.Esc") {
          const _rest_4 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Esc"}, "tail": ($SPEC$058strip_hidden$(_rest_4))};
        } else {
          const _rest_5 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Other"}, "tail": ($SPEC$058strip_hidden$(_rest_5))};
        }
      }
    }
  }
}

function $SPEC$058strip_esc$($0) {
  for (;;) {
    {
      const _xs_0 = $0;
      if (_xs_0.$ === "Nil") {
        return {$: "Nil"};
      } else {
        const _t_0 = _xs_0["head"];
        if (_t_0.$ === "SPEC.Esc") {
          const _rest_0 = _xs_0["tail"];
          $0 = _rest_0;
          continue;
        } else if (_t_0.$ === "SPEC.Hidden") {
          const _rest_1 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Hidden"}, "tail": ($SPEC$058strip_esc$(_rest_1))};
        } else if (_t_0.$ === "SPEC.Lt") {
          const _rest_2 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Lt"}, "tail": ($SPEC$058strip_esc$(_rest_2))};
        } else if (_t_0.$ === "SPEC.Gt") {
          const _rest_3 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($SPEC$058strip_esc$(_rest_3))};
        } else if (_t_0.$ === "SPEC.Pipe") {
          const _rest_4 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Pipe"}, "tail": ($SPEC$058strip_esc$(_rest_4))};
        } else {
          const _rest_5 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Other"}, "tail": ($SPEC$058strip_esc$(_rest_5))};
        }
      }
    }
  }
}

function $SPEC$058sym_subseq_branch$(_eq_0, _r_hit_0, _r_skip_0) {
  if (_eq_0) {
    return _r_hit_0;
  } else {
    return _r_skip_0;
  }
}

function $SPEC$058sym_subseq$(_sub_0, _sup_0) {
  if (_sub_0.$ === "Nil") {
    return true;
  } else {
    const __0 = _sub_0["head"];
    const __1 = _sub_0["tail"];
    if (_sup_0.$ === "Nil") {
      return false;
    } else {
      const _y_0 = _sup_0["head"];
      const _yt_0 = _sup_0["tail"];
      return $SPEC$058sym_subseq_branch$(($SPEC$058sym_eq$(__0, _y_0)), ($SPEC$058sym_subseq$(__1, _yt_0)), ($SPEC$058sym_subseq$({$: "Con", "head": __0, "tail": __1}, _yt_0)));
    }
  }
}

function $SPEC$058has_forbidden_step$($0, $1, $2, $3) {
  for (;;) {
    {
      const _ys_0 = $0;
      const _r_lt_0 = $1;
      const _r_gt_0 = $2;
      const _prev_0 = $3;
      if (_ys_0.$ === "Nil") {
        return false;
      } else {
        const _t_0 = _ys_0["head"];
        if (_t_0.$ === "SPEC.Hidden") {
          return true;
        } else if (_t_0.$ === "SPEC.Lt") {
          const __1 = _ys_0["tail"];
          if (_r_lt_0.$ === "SPEC.R0") {
            $0 = __1;
            $1 = {$: "SPEC.R1"};
            $2 = {$: "SPEC.R0"};
            $3 = {$: "SPEC.PLt"};
            continue;
          } else if (_r_lt_0.$ === "SPEC.R1") {
            $0 = __1;
            $1 = {$: "SPEC.R2"};
            $2 = {$: "SPEC.R0"};
            $3 = {$: "SPEC.PLt"};
            continue;
          } else {
            return true;
          }
        } else if (_t_0.$ === "SPEC.Gt") {
          const __2 = _ys_0["tail"];
          if (_r_gt_0.$ === "SPEC.R0") {
            if (_prev_0.$ === "SPEC.PPipe") {
              return true;
            } else if (_prev_0.$ === "SPEC.PLt") {
              $0 = __2;
              $1 = {$: "SPEC.R0"};
              $2 = {$: "SPEC.R1"};
              $3 = {$: "SPEC.POther"};
              continue;
            } else {
              $0 = __2;
              $1 = {$: "SPEC.R0"};
              $2 = {$: "SPEC.R1"};
              $3 = {$: "SPEC.POther"};
              continue;
            }
          } else if (_r_gt_0.$ === "SPEC.R1") {
            if (_prev_0.$ === "SPEC.PPipe") {
              return true;
            } else if (_prev_0.$ === "SPEC.PLt") {
              $0 = __2;
              $1 = {$: "SPEC.R0"};
              $2 = {$: "SPEC.R2"};
              $3 = {$: "SPEC.POther"};
              continue;
            } else {
              $0 = __2;
              $1 = {$: "SPEC.R0"};
              $2 = {$: "SPEC.R2"};
              $3 = {$: "SPEC.POther"};
              continue;
            }
          } else {
            if (_prev_0.$ === "SPEC.PPipe") {
              return true;
            } else if (_prev_0.$ === "SPEC.PLt") {
              return true;
            } else {
              return true;
            }
          }
        } else if (_t_0.$ === "SPEC.Pipe") {
          const __3 = _ys_0["tail"];
          if (_prev_0.$ === "SPEC.PLt") {
            return true;
          } else if (_prev_0.$ === "SPEC.PPipe") {
            $0 = __3;
            $1 = {$: "SPEC.R0"};
            $2 = {$: "SPEC.R0"};
            $3 = {$: "SPEC.PPipe"};
            continue;
          } else {
            $0 = __3;
            $1 = {$: "SPEC.R0"};
            $2 = {$: "SPEC.R0"};
            $3 = {$: "SPEC.PPipe"};
            continue;
          }
        } else if (_t_0.$ === "SPEC.Esc") {
          const __4 = _ys_0["tail"];
          $0 = __4;
          $1 = {$: "SPEC.R0"};
          $2 = {$: "SPEC.R0"};
          $3 = {$: "SPEC.POther"};
          continue;
        } else {
          const __5 = _ys_0["tail"];
          $0 = __5;
          $1 = {$: "SPEC.R0"};
          $2 = {$: "SPEC.R0"};
          $3 = {$: "SPEC.POther"};
          continue;
        }
      }
    }
  }
}

function $SPEC$058has_forbidden$(_ys_0) {
  return $SPEC$058has_forbidden_step$(_ys_0, {$: "SPEC.R0"}, {$: "SPEC.R0"}, {$: "SPEC.POther"});
}

function $SPEC$058take_sym$(_n_0, _xs_0) {
  if (_n_0 === 0) {
    return {$: "Nil"};
  } else {
    const __0 = (_n_0 - 1);
    if (_xs_0.$ === "Nil") {
      return {$: "Nil"};
    } else {
      const _h_0 = _xs_0["head"];
      const _t_0 = _xs_0["tail"];
      return {$: "Con", "head": _h_0, "tail": ($SPEC$058take_sym$(__0, _t_0))};
    }
  }
}

function $SPEC$058cell_tag_eq$(_a_0, _b_0) {
  if (_a_0.$ === "SPEC.OutNull") {
    if (_b_0.$ === "SPEC.OutNull") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.OutMissing") {
    if (_b_0.$ === "SPEC.OutMissing") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.OutEmptyQuoted") {
    if (_b_0.$ === "SPEC.OutEmptyQuoted") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.OutQuotedStr") {
    const _x_0 = _a_0["s"];
    if (_b_0.$ === "SPEC.OutQuotedStr") {
      const _y_0 = _b_0["s"];
      return $SPEC$058sym_list_eq$(_x_0, _y_0);
    } else {
      return false;
    }
  } else {
    const _x_1 = _a_0["s"];
    if (_b_0.$ === "SPEC.OutPlainStr") {
      const _y_1 = _b_0["s"];
      return $SPEC$058sym_list_eq$(_x_1, _y_1);
    } else {
      return false;
    }
  }
}

function $SPEC$058cell_tag_has_forbidden$(_ct_0) {
  if (_ct_0.$ === "SPEC.OutNull") {
    return false;
  } else if (_ct_0.$ === "SPEC.OutMissing") {
    return false;
  } else if (_ct_0.$ === "SPEC.OutEmptyQuoted") {
    return false;
  } else if (_ct_0.$ === "SPEC.OutQuotedStr") {
    const _s_0 = _ct_0["s"];
    return $SPEC$058has_forbidden$(_s_0);
  } else {
    const _s_1 = _ct_0["s"];
    return $SPEC$058has_forbidden$(_s_1);
  }
}

function $SPEC$058cell_tag_content$(_ct_0) {
  if (_ct_0.$ === "SPEC.OutNull") {
    return {$: "Nil"};
  } else if (_ct_0.$ === "SPEC.OutMissing") {
    return {$: "Nil"};
  } else if (_ct_0.$ === "SPEC.OutEmptyQuoted") {
    return {$: "Nil"};
  } else if (_ct_0.$ === "SPEC.OutQuotedStr") {
    const _s_0 = _ct_0["s"];
    return _s_0;
  } else {
    const _s_1 = _ct_0["s"];
    return _s_1;
  }
}

function $SPEC$058append_path$(_a_0, _b_0) {
  if (_a_0.$ === "Nil") {
    return _b_0;
  } else {
    const _h_0 = _a_0["head"];
    const _t_0 = _a_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_path$(_t_0, _b_0))};
  }
}

function $SPEC$058append_map$(_a_0, _b_0) {
  if (_a_0.$ === "Nil") {
    return _b_0;
  } else {
    const _h_0 = _a_0["head"];
    const _t_0 = _a_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_map$(_t_0, _b_0))};
  }
}

function $SPEC$058append_val$(_a_0, _b_0) {
  if (_a_0.$ === "Nil") {
    return _b_0;
  } else {
    const _h_0 = _a_0["head"];
    const _t_0 = _a_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_val$(_t_0, _b_0))};
  }
}

function $SPEC$058list_len_val$(_xs_0) {
  if (_xs_0.$ === "Nil") {
    return 0;
  } else {
    const _rest_0 = _xs_0["tail"];
    return nat_chk(($SPEC$058list_len_val$(_rest_0)) + 1);
  }
}

function $SPEC$058spec_map_has_key$(_es_0, _key_0) {
  if (_es_0.$ === "Nil") {
    return false;
  } else {
    const _t_0 = _es_0["head"];
    const _ek_0 = _t_0["k"];
    const _rest_0 = _es_0["tail"];
    return $SPEC$058bor$(($SPEC$058nat_eq$(_ek_0, _key_0)), ($SPEC$058spec_map_has_key$(_rest_0, _key_0)));
  }
}

function $SPEC$058spec_select_val$(_eq_0, _v_0, _fb_0) {
  if (_eq_0) {
    return {$: "Some", "value": _v_0};
  } else {
    return _fb_0;
  }
}

function $SPEC$058spec_map_find_val$(_es_0, _key_0) {
  if (_es_0.$ === "Nil") {
    return {$: "None"};
  } else {
    const _t_0 = _es_0["head"];
    const _ek_0 = _t_0["k"];
    const _v_0 = _t_0["v"];
    const _rest_0 = _es_0["tail"];
    return $SPEC$058spec_select_val$(($SPEC$058nat_eq$(_ek_0, _key_0)), _v_0, ($SPEC$058spec_map_find_val$(_rest_0, _key_0)));
  }
}

function $SPEC$058spec_list_nth_val$($0, $1) {
  for (;;) {
    {
      const _items_0 = $0;
      const _idx_0 = $1;
      if (_items_0.$ === "Nil") {
        return {$: "None"};
      } else {
        const _h_0 = _items_0["head"];
        const __0 = _items_0["tail"];
        if (_idx_0 === 0) {
          return {$: "Some", "value": _h_0};
        } else {
          const _pi_0 = (_idx_0 - 1);
          $0 = __0;
          $1 = _pi_0;
          continue;
        }
      }
    }
  }
}

function $SPEC$058spec_extract_step$(_cur_0, _seg_0) {
  if (_cur_0.$ === "SPEC.VMap") {
    const _es_0 = _cur_0["entries"];
    if (_seg_0.$ === "SPEC.PKey") {
      const _k_0 = _seg_0["k"];
      return $SPEC$058spec_map_find_val$(_es_0, _k_0);
    } else {
      return {$: "None"};
    }
  } else if (_cur_0.$ === "SPEC.VArr") {
    const _xs_0 = _cur_0["items"];
    if (_seg_0.$ === "SPEC.PIdx") {
      const _i_0 = _seg_0["i"];
      return $SPEC$058spec_list_nth_val$(_xs_0, _i_0);
    } else {
      return {$: "None"};
    }
  } else {
    return {$: "None"};
  }
}

function $SPEC$058spec_extract_opt_step$(_cur_0, _seg_0) {
  if (_cur_0.$ === "None") {
    return {$: "None"};
  } else {
    const _v_0 = _cur_0["value"];
    return $SPEC$058spec_extract_step$(_v_0, _seg_0);
  }
}

function $SPEC$058spec_extract_field_opt$($0, $1) {
  for (;;) {
    {
      const _path_0 = $0;
      const _cur_0 = $1;
      if (_path_0.$ === "Nil") {
        return _cur_0;
      } else {
        const _seg_0 = _path_0["head"];
        const _rest_0 = _path_0["tail"];
        $0 = _rest_0;
        $1 = ($SPEC$058spec_extract_opt_step$(_cur_0, _seg_0));
        continue;
      }
    }
  }
}

function $SPEC$058spec_extract_field$(_cur_0, _path_0) {
  return $SPEC$058spec_extract_field_opt$(_path_0, {$: "Some", "value": _cur_0});
}

function $SPEC$058spec_maybe_val_is_atom$(_m_0, _a_0) {
  if (_m_0.$ === "Some") {
    const _t_0 = _m_0["value"];
    if (_t_0.$ === "SPEC.VAtom") {
      const _x_0 = _t_0["n"];
      return $SPEC$058nat_eq$(_x_0, _a_0);
    } else {
      return false;
    }
  } else {
    return false;
  }
}

function $SPEC$058wire_int_eq$(_a_0, _b_0) {
  if (_a_0.$ === "SPEC.WFix") {
    const _x_0 = _a_0["n"];
    if (_b_0.$ === "SPEC.WFix") {
      const _y_0 = _b_0["n"];
      return $SPEC$058nat_eq$(_x_0, _y_0);
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.WTagIntPos") {
    const _x_1 = _a_0["n"];
    if (_b_0.$ === "SPEC.WTagIntPos") {
      const _y_1 = _b_0["n"];
      return $SPEC$058nat_eq$(_x_1, _y_1);
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.WTagIntNeg") {
    const _x_2 = _a_0["m"];
    if (_b_0.$ === "SPEC.WTagIntNeg") {
      const _y_2 = _b_0["m"];
      return $SPEC$058nat_eq$(_x_2, _y_2);
    } else {
      return false;
    }
  } else {
    const _x_3 = _a_0["u"];
    if (_b_0.$ === "SPEC.WTagUint") {
      const _y_3 = _b_0["u"];
      return $SPEC$058nat_eq$(_x_3, _y_3);
    } else {
      return false;
    }
  }
}

function $SPEC$058spec_valid_wire$(_lim_0, _ulim_0, _w_0) {
  if (_w_0.$ === "SPEC.WFix") {
    const _n_0 = _w_0["n"];
    return $SPEC$058nat_lt$(_n_0, _lim_0);
  } else if (_w_0.$ === "SPEC.WTagIntPos") {
    const _n_1 = _w_0["n"];
    return $SPEC$058bnot$(($SPEC$058nat_lt$(_n_1, _lim_0)));
  } else if (_w_0.$ === "SPEC.WTagIntNeg") {
    return true;
  } else {
    const _u_0 = _w_0["u"];
    return $SPEC$058bnot$(($SPEC$058nat_lt$(_u_0, _ulim_0)));
  }
}

function $SPEC$058spec_is_some_int$(_m_0) {
  if (_m_0.$ === "None") {
    return false;
  } else {
    return true;
  }
}

function $SPEC$058spec_canonicalize_f64$(_f_0) {
  if (_f_0.$ === "SPEC.FPosZero") {
    return {$: "SPEC.FPosZero"};
  } else if (_f_0.$ === "SPEC.FNegZero") {
    return {$: "SPEC.FPosZero"};
  } else if (_f_0.$ === "SPEC.FFinite") {
    const _b_0 = _f_0["bits"];
    return {$: "SPEC.FFinite", "bits": _b_0};
  } else if (_f_0.$ === "SPEC.FInf") {
    const _p_0 = _f_0["pos"];
    return {$: "SPEC.FInf", "pos": _p_0};
  } else if (_f_0.$ === "SPEC.FCanonQNaN") {
    return {$: "SPEC.FCanonQNaN"};
  } else {
    return {$: "SPEC.FCanonQNaN"};
  }
}

function $SPEC$058spec_verify_canon_f64$(_f_0) {
  if (_f_0.$ === "SPEC.FPosZero") {
    return true;
  } else if (_f_0.$ === "SPEC.FNegZero") {
    return false;
  } else if (_f_0.$ === "SPEC.FFinite") {
    return true;
  } else if (_f_0.$ === "SPEC.FInf") {
    return true;
  } else if (_f_0.$ === "SPEC.FCanonQNaN") {
    return true;
  } else {
    return false;
  }
}

function $SPEC$058append_tdesc$(_a_0, _b_0) {
  if (_a_0.$ === "Nil") {
    return _b_0;
  } else {
    const _h_0 = _a_0["head"];
    const _t_0 = _a_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_tdesc$(_t_0, _b_0))};
  }
}

function $SPEC$058list_len_tdesc$(_xs_0) {
  if (_xs_0.$ === "Nil") {
    return 0;
  } else {
    const _rest_0 = _xs_0["tail"];
    return nat_chk(($SPEC$058list_len_tdesc$(_rest_0)) + 1);
  }
}

function $SPEC$058spec_lookup_tensor$($0, $1) {
  for (;;) {
    {
      const _ts_0 = $0;
      const _idx_0 = $1;
      if (_ts_0.$ === "Nil") {
        return {$: "None"};
      } else {
        const _h_0 = _ts_0["head"];
        const __0 = _ts_0["tail"];
        if (_idx_0 === 0) {
          return {$: "Some", "value": _h_0};
        } else {
          const _pi_0 = (_idx_0 - 1);
          $0 = __0;
          $1 = _pi_0;
          continue;
        }
      }
    }
  }
}

function $SPEC$058spec_cons_resolved$(_idx_0, _td_opt_0, _tail_opt_0) {
  if (_td_opt_0.$ === "Some") {
    const _td_0 = _td_opt_0["value"];
    if (_tail_opt_0.$ === "Some") {
      const _more_0 = _tail_opt_0["value"];
      return {$: "Some", "value": {$: "Con", "head": {$: "SPEC.BTensor", "idx": _idx_0, "td": _td_0}, "tail": _more_0}};
    } else {
      return {$: "None"};
    }
  } else {
    return {$: "None"};
  }
}

function $SPEC$058spec_resolve_tensor_refs$(_refs_0, _ts_0) {
  if (_refs_0.$ === "Nil") {
    return {$: "Some", "value": {$: "Nil"}};
  } else {
    const _idx_0 = _refs_0["head"];
    const _rest_0 = _refs_0["tail"];
    return $SPEC$058spec_cons_resolved$(_idx_0, ($SPEC$058spec_lookup_tensor$(_ts_0, _idx_0)), ($SPEC$058spec_resolve_tensor_refs$(_rest_0, _ts_0)));
  }
}

function $SPEC$058spec_wrap_rcid$(_fcid_0, _bound_opt_0) {
  if (_bound_opt_0.$ === "None") {
    return {$: "None"};
  } else {
    const _bound_0 = _bound_opt_0["value"];
    return {$: "Some", "value": {$: "SPEC.RCid", "frame_cid": _fcid_0, "bound_tensors": _bound_0}};
  }
}

function $SPEC$058spec_resolved_frame_cid$(_fcid_0, _refs_0, _ts_0) {
  return $SPEC$058spec_wrap_rcid$(_fcid_0, ($SPEC$058spec_resolve_tensor_refs$(_refs_0, _ts_0)));
}

function $SPEC$058rcid_is_some$(_m_0) {
  if (_m_0.$ === "None") {
    return false;
  } else {
    return true;
  }
}

function $SPEC$058spec_strictly_asc_from$(_ks_0, _min_a_0, _nkeys_0) {
  if (_ks_0.$ === "Nil") {
    return true;
  } else {
    const _k_0 = _ks_0["head"];
    const _rest_0 = _ks_0["tail"];
    return $SPEC$058band$(($SPEC$058nat_le$(_min_a_0, _k_0)), ($SPEC$058band$(($SPEC$058nat_lt$(_k_0, _nkeys_0)), ($SPEC$058spec_strictly_asc_from$(_rest_0, nat_chk(_k_0 + 1), _nkeys_0)))));
  }
}

function $SPEC$058spec_all_lt_in$(_nkeys_0, _refs_0) {
  if (_nkeys_0 === 0) {
    return true;
  } else {
    const _pk_0 = (_nkeys_0 - 1);
    return $SPEC$058band$(($SPEC$058nat_mem$(_refs_0, _pk_0)), ($SPEC$058spec_all_lt_in$(_pk_0, _refs_0)));
  }
}

function $SPEC$058fkind_eq$(_a_0, _b_0) {
  if (_a_0.$ === "SPEC.FPosZero") {
    if (_b_0.$ === "SPEC.FPosZero") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.FNegZero") {
    if (_b_0.$ === "SPEC.FNegZero") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.FFinite") {
    const _x_0 = _a_0["bits"];
    if (_b_0.$ === "SPEC.FFinite") {
      const _y_0 = _b_0["bits"];
      return $SPEC$058nat_eq$(_x_0, _y_0);
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.FInf") {
    const _x_1 = _a_0["pos"];
    if (_b_0.$ === "SPEC.FInf") {
      const _y_1 = _b_0["pos"];
      return $SPEC$058bool_eq$(_x_1, _y_1);
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.FCanonQNaN") {
    if (_b_0.$ === "SPEC.FCanonQNaN") {
      return true;
    } else {
      return false;
    }
  } else {
    const _x_2 = _a_0["payload"];
    if (_b_0.$ === "SPEC.FNonCanonNaN") {
      const _y_2 = _b_0["payload"];
      return $SPEC$058nat_eq$(_x_2, _y_2);
    } else {
      return false;
    }
  }
}

function $SPEC$058rcid_list_eq$(_xs_0, _ys_0) {
  if (_xs_0.$ === "Nil") {
    if (_ys_0.$ === "Nil") {
      return true;
    } else {
      return false;
    }
  } else {
    const _t_0 = _xs_0["head"];
    const _i1_0 = _t_0["idx"];
    const _t_1 = _t_0["td"];
    const _l1_0 = _t_1["byte_len"];
    const _m1_0 = _t_1["merkle4m"];
    const _t1_0 = _xs_0["tail"];
    if (_ys_0.$ === "Con") {
      const _t_2 = _ys_0["head"];
      const _i2_0 = _t_2["idx"];
      const _t_3 = _t_2["td"];
      const _l2_0 = _t_3["byte_len"];
      const _m2_0 = _t_3["merkle4m"];
      const _t2_0 = _ys_0["tail"];
      return $SPEC$058band$(($SPEC$058nat_eq$(_i1_0, _i2_0)), ($SPEC$058band$(($SPEC$058nat_eq$(_l1_0, _l2_0)), ($SPEC$058band$(($SPEC$058nat_eq$(_m1_0, _m2_0)), ($SPEC$058rcid_list_eq$(_t1_0, _t2_0)))))));
    } else {
      return false;
    }
  }
}

function $SPEC$058rcid_eq$(_a_0, _b_0) {
  if (_a_0.$ === "None") {
    if (_b_0.$ === "None") {
      return true;
    } else {
      return false;
    }
  } else {
    const _t_0 = _a_0["value"];
    const _f1_0 = _t_0["frame_cid"];
    const _ts1_0 = _t_0["bound_tensors"];
    if (_b_0.$ === "Some") {
      const _t_1 = _b_0["value"];
      const _f2_0 = _t_1["frame_cid"];
      const _ts2_0 = _t_1["bound_tensors"];
      return $SPEC$058band$(($SPEC$058nat_eq$(_f1_0, _f2_0)), ($SPEC$058rcid_list_eq$(_ts1_0, _ts2_0)));
    } else {
      return false;
    }
  }
}

function $SPEC$058spec_in_range$(_x_0, _lo_0, _hi_0) {
  return $SPEC$058band$(($SPEC$058nat_le$(_lo_0, _x_0)), ($SPEC$058nat_le$(_x_0, _hi_0)));
}

function $SPEC$058spec_list_has_in_range$(_ks_0, _lo_0, _hi_0) {
  if (_ks_0.$ === "Nil") {
    return false;
  } else {
    const _k_0 = _ks_0["head"];
    const _rest_0 = _ks_0["tail"];
    return $SPEC$058bor$(($SPEC$058spec_in_range$(_k_0, _lo_0, _hi_0)), ($SPEC$058spec_list_has_in_range$(_rest_0, _lo_0, _hi_0)));
  }
}

function $SPEC$058spec_page_has_in_range$(_k0_0, _ks_0, _lo_0, _hi_0) {
  return $SPEC$058bor$(($SPEC$058spec_in_range$(_k0_0, _lo_0, _hi_0)), ($SPEC$058spec_list_has_in_range$(_ks_0, _lo_0, _hi_0)));
}

function $SPEC$058spec_zones_disjoint_from$(_zs_0, _prev_max_0) {
  if (_zs_0.$ === "Nil") {
    return true;
  } else {
    const _t_0 = _zs_0["head"];
    const _mn_0 = _t_0["min_k"];
    const _mx_0 = _t_0["max_k"];
    const _rest_0 = _zs_0["tail"];
    return $SPEC$058band$(($SPEC$058nat_le$(_prev_max_0, _mn_0)), ($SPEC$058band$(($SPEC$058nat_le$(_mn_0, _mx_0)), ($SPEC$058spec_zones_disjoint_from$(_rest_0, _mx_0)))));
  }
}

function $SPEC$058spec_push_if$(_cond_0, _idx_0, _rest_0) {
  if (_cond_0) {
    return {$: "Con", "head": _idx_0, "tail": _rest_0};
  } else {
    return _rest_0;
  }
}

function $SPEC$058spec_filter_zones_at$(_zs_0, _idx_0, _lo_0, _hi_0) {
  if (_zs_0.$ === "Nil") {
    return {$: "Nil"};
  } else {
    const _t_0 = _zs_0["head"];
    const _mn_0 = _t_0["min_k"];
    const _mx_0 = _t_0["max_k"];
    const _rest_0 = _zs_0["tail"];
    return $SPEC$058spec_push_if$(($SPEC$058band$(($SPEC$058nat_le$(_lo_0, _mx_0)), ($SPEC$058nat_le$(_mn_0, _hi_0)))), _idx_0, ($SPEC$058spec_filter_zones_at$(_rest_0, nat_chk(_idx_0 + 1), _lo_0, _hi_0)));
  }
}

function $SPEC$058spec_digest_eq$(_a_0, _b_0) {
  if (_a_0.$ === "SPEC.HEmpty") {
    if (_b_0.$ === "SPEC.HEmpty") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.HLeaf00") {
    const _x_0 = _a_0["payload"];
    if (_b_0.$ === "SPEC.HLeaf00") {
      const _y_0 = _b_0["payload"];
      return $SPEC$058nat_eq$(_x_0, _y_0);
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.HNode01") {
    const _l1_0 = _a_0["left"];
    const _r1_0 = _a_0["right"];
    if (_b_0.$ === "SPEC.HNode01") {
      const _l2_0 = _b_0["left"];
      const _r2_0 = _b_0["right"];
      return $SPEC$058band$(($SPEC$058spec_digest_eq$(_l1_0, _l2_0)), ($SPEC$058spec_digest_eq$(_r1_0, _r2_0)));
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.HRoot02") {
    const _n1_0 = _a_0["f_cnt"];
    const _t1_0 = _a_0["f_tree"];
    if (_b_0.$ === "SPEC.HRoot02") {
      const _n2_0 = _b_0["f_cnt"];
      const _t2_0 = _b_0["f_tree"];
      return $SPEC$058band$(($SPEC$058nat_eq$(_n1_0, _n2_0)), ($SPEC$058spec_digest_eq$(_t1_0, _t2_0)));
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.HTensor03") {
    const _b1_0 = _a_0["byte_len"];
    const _m1_0 = _a_0["m4m"];
    if (_b_0.$ === "SPEC.HTensor03") {
      const _b2_0 = _b_0["byte_len"];
      const _m2_0 = _b_0["m4m"];
      return $SPEC$058band$(($SPEC$058nat_eq$(_b1_0, _b2_0)), ($SPEC$058nat_eq$(_m1_0, _m2_0)));
    } else {
      return false;
    }
  } else {
    const _f1_0 = _a_0["f_cnt"];
    const _ft1_0 = _a_0["f_tree"];
    const _tc1_0 = _a_0["t_cnt"];
    const _tt1_0 = _a_0["t_tree"];
    if (_b_0.$ === "SPEC.HRoot04") {
      const _f2_0 = _b_0["f_cnt"];
      const _ft2_0 = _b_0["f_tree"];
      const _tc2_0 = _b_0["t_cnt"];
      const _tt2_0 = _b_0["t_tree"];
      return $SPEC$058band$(($SPEC$058nat_eq$(_f1_0, _f2_0)), ($SPEC$058band$(($SPEC$058spec_digest_eq$(_ft1_0, _ft2_0)), ($SPEC$058band$(($SPEC$058nat_eq$(_tc1_0, _tc2_0)), ($SPEC$058spec_digest_eq$(_tt1_0, _tt2_0)))))));
    } else {
      return false;
    }
  }
}

function $SPEC$058append_dig$(_a_0, _b_0) {
  if (_a_0.$ === "Nil") {
    return _b_0;
  } else {
    const _h_0 = _a_0["head"];
    const _t_0 = _a_0["tail"];
    return {$: "Con", "head": _h_0, "tail": ($SPEC$058append_dig$(_t_0, _b_0))};
  }
}

function $SPEC$058list_len_dig$(_xs_0) {
  if (_xs_0.$ === "Nil") {
    return 0;
  } else {
    const _rest_0 = _xs_0["tail"];
    return nat_chk(($SPEC$058list_len_dig$(_rest_0)) + 1);
  }
}

function $SPEC$058flatten_leaves$(_d_0) {
  if (_d_0.$ === "SPEC.HEmpty") {
    return {$: "Nil"};
  } else if (_d_0.$ === "SPEC.HLeaf00") {
    const _p_0 = _d_0["payload"];
    return {$: "Con", "head": {$: "SPEC.HLeaf00", "payload": _p_0}, "tail": {$: "Nil"}};
  } else if (_d_0.$ === "SPEC.HNode01") {
    const _l_0 = _d_0["left"];
    const _r_0 = _d_0["right"];
    return $SPEC$058append_dig$(($SPEC$058flatten_leaves$(_l_0)), ($SPEC$058flatten_leaves$(_r_0)));
  } else if (_d_0.$ === "SPEC.HRoot02") {
    const _fc_0 = _d_0["f_cnt"];
    const _ft_0 = _d_0["f_tree"];
    return {$: "Con", "head": {$: "SPEC.HRoot02", "f_cnt": _fc_0, "f_tree": _ft_0}, "tail": {$: "Nil"}};
  } else if (_d_0.$ === "SPEC.HTensor03") {
    const _bl_0 = _d_0["byte_len"];
    const _m_0 = _d_0["m4m"];
    return {$: "Con", "head": {$: "SPEC.HTensor03", "byte_len": _bl_0, "m4m": _m_0}, "tail": {$: "Nil"}};
  } else {
    const _fc_1 = _d_0["f_cnt"];
    const _ft_1 = _d_0["f_tree"];
    const _tc_0 = _d_0["t_cnt"];
    const _tt_0 = _d_0["t_tree"];
    return {$: "Con", "head": {$: "SPEC.HRoot04", "f_cnt": _fc_1, "f_tree": _ft_1, "t_cnt": _tc_0, "t_tree": _tt_0}, "tail": {$: "Nil"}};
  }
}

function $SPEC$058flat_map_leaves$(_xs_0) {
  if (_xs_0.$ === "Nil") {
    return {$: "Nil"};
  } else {
    const _h_0 = _xs_0["head"];
    const _t_0 = _xs_0["tail"];
    return $SPEC$058append_dig$(($SPEC$058flatten_leaves$(_h_0)), ($SPEC$058flat_map_leaves$(_t_0)));
  }
}

function $SPEC$058spec_wal_valid_prefix$(_payloads_0, _start_seq_0, _tail_0) {
  if (_payloads_0.$ === "Nil") {
    return _tail_0;
  } else {
    const _p_0 = _payloads_0["head"];
    const _rest_0 = _payloads_0["tail"];
    return {$: "Con", "head": {$: "SPEC.WalRec", "valid": true, "seq": _start_seq_0, "payload": _p_0}, "tail": ($SPEC$058spec_wal_valid_prefix$(_rest_0, nat_chk(_start_seq_0 + 1), _tail_0))};
  }
}

function $SPEC$058spec_wal_prepend$(_p_0, _r_0) {
  if (_r_0.$ === "SPEC.WalOk") {
    const _ps_0 = _r_0["live"];
    return {$: "SPEC.WalOk", "live": {$: "Con", "head": _p_0, "tail": _ps_0}};
  } else {
    return {$: "SPEC.WalErr"};
  }
}

function $SPEC$058spec_wal_seq_branch$(_ok_0, _p_0, _rest_res_0) {
  if (!_ok_0) {
    return {$: "SPEC.WalErr"};
  } else {
    return $SPEC$058spec_wal_prepend$(_p_0, _rest_res_0);
  }
}

function $SPEC$058spec_wal_torn_branch$(_recover_torn_0) {
  if (_recover_torn_0) {
    return {$: "SPEC.WalOk", "live": {$: "Nil"}};
  } else {
    return {$: "SPEC.WalErr"};
  }
}

function $SPEC$058spec_wal_is_err$(_r_0) {
  if (_r_0.$ === "SPEC.WalOk") {
    return false;
  } else {
    return true;
  }
}

function $SPEC$058spec_wal_recover_mode$(_recs_0, _exp_seq_0, _recover_torn_0) {
  if (_recs_0.$ === "Nil") {
    return {$: "SPEC.WalOk", "live": {$: "Nil"}};
  } else {
    const _t_0 = _recs_0["head"];
    const _t_1 = _t_0["valid"];
    if (_t_1) {
      const _seq_0 = _t_0["seq"];
      const _p_0 = _t_0["payload"];
      const _rest_0 = _recs_0["tail"];
      return $SPEC$058spec_wal_seq_branch$(($SPEC$058nat_eq$(_seq_0, _exp_seq_0)), _p_0, ($SPEC$058spec_wal_recover_mode$(_rest_0, nat_chk(_exp_seq_0 + 1), _recover_torn_0)));
    } else {
      const _t_2 = _recs_0["tail"];
      if (_t_2.$ === "Nil") {
        return $SPEC$058spec_wal_torn_branch$(_recover_torn_0);
      } else {
        return {$: "SPEC.WalErr"};
      }
    }
  }
}

function $SPEC$058spec_sp_runtime$(_exp_0, _file_0) {
  if (_exp_0.$ === "None") {
    return true;
  } else {
    const __0 = _exp_0["value"];
    if (_file_0.$ === "None") {
      return false;
    } else {
      const _g_0 = _file_0["value"];
      return $SPEC$058nat_eq$(__0, _g_0);
    }
  }
}

function $SPEC$058ivf_make_seq_recs$(_ids_0, _start_seq_0) {
  if (_ids_0.$ === "Nil") {
    return {$: "Nil"};
  } else {
    const _v_0 = _ids_0["head"];
    const _rest_0 = _ids_0["tail"];
    return {$: "Con", "head": {$: "SPEC.IvfRec", "seq": _start_seq_0, "vec_id": _v_0}, "tail": ($SPEC$058ivf_make_seq_recs$(_rest_0, nat_chk(_start_seq_0 + 1)))};
  }
}

function $SPEC$058list_len_nat$(_xs_0) {
  if (_xs_0.$ === "Nil") {
    return 0;
  } else {
    const _rest_0 = _xs_0["tail"];
    return nat_chk(($SPEC$058list_len_nat$(_rest_0)) + 1);
  }
}

function $SPEC$058sp_err_eq$(_a_0, _b_0) {
  if (_a_0.$ === "SPEC.SpOk") {
    if (_b_0.$ === "SPEC.SpOk") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.SpAuthMacMismatch") {
    if (_b_0.$ === "SPEC.SpAuthMacMismatch") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.SpNonCanonicalFlags") {
    if (_b_0.$ === "SPEC.SpNonCanonicalFlags") {
      return true;
    } else {
      return false;
    }
  } else {
    if (_b_0.$ === "SPEC.SpInvalidContract") {
      return true;
    } else {
      return false;
    }
  }
}

function $is_tainted$(_a_0) {
  const _t_0 = _a_0["ext"];
  if (_t_0) {
    return true;
  } else {
    const __2 = _a_0["tainted"];
    return __2;
  }
}

function $auth_clean_bits$(_a_0) {
  const _c_0 = _a_0["clean_bits"];
  return _c_0;
}

function $auth_ext_bit$(_a_0) {
  const _e_0 = _a_0["ext"];
  return _e_0;
}

function $set_tainted$(_a_0) {
  const _c_0 = _a_0["clean_bits"];
  const _e_0 = _a_0["ext"];
  return {$: "SPEC.Auth", "clean_bits": _c_0, "ext": _e_0, "tainted": true};
}

function $prop_apply$(_flag_0, _base_0) {
  if (_flag_0) {
    return $set_tainted$(_base_0);
  } else {
    return _base_0;
  }
}

function $any_tainted$(_ps_0) {
  if (_ps_0.$ === "Nil") {
    return false;
  } else {
    const _h_0 = _ps_0["head"];
    const _t_0 = _ps_0["tail"];
    return $SPEC$058bor$(($is_tainted$(_h_0)), ($any_tainted$(_t_0)));
  }
}

function $propagate$(_base_0, _ps_0) {
  return $prop_apply$(($SPEC$058bor$(($is_tainted$(_base_0)), ($any_tainted$(_ps_0)))), _base_0);
}

function $derive_chain$($0, $1) {
  for (;;) {
    {
      const _hops_0 = $0;
      const _cur_0 = $1;
      if (_hops_0.$ === "Nil") {
        return _cur_0;
      } else {
        const _step_base_0 = _hops_0["head"];
        const _rest_0 = _hops_0["tail"];
        $0 = _rest_0;
        $1 = ($propagate$(_step_base_0, {$: "Con", "head": _cur_0, "tail": {$: "Nil"}}));
        continue;
      }
    }
  }
}

function $select_lookup$(_eq_0, _a_0, _fallback_0) {
  if (_eq_0) {
    return {$: "Some", "value": _a_0};
  } else {
    return _fallback_0;
  }
}

function $ledger_lookup$(_lg_0, _cid_0) {
  if (_lg_0.$ === "Nil") {
    return {$: "None"};
  } else {
    const _t_0 = _lg_0["head"];
    const _k_0 = _t_0["cid"];
    const _a_0 = _t_0["auth"];
    const _rest_0 = _lg_0["tail"];
    return $select_lookup$(($SPEC$058nat_eq$(_k_0, _cid_0)), _a_0, ($ledger_lookup$(_rest_0, _cid_0)));
  }
}

function $opt_auth_tainted$(_ma_0) {
  if (_ma_0.$ === "None") {
    return true;
  } else {
    const _a_0 = _ma_0["value"];
    return $is_tainted$(_a_0);
  }
}

function $existing_tainted$(_ma_0) {
  if (_ma_0.$ === "None") {
    return false;
  } else {
    const _a_0 = _ma_0["value"];
    return $is_tainted$(_a_0);
  }
}

function $parents_tainted$(_ps_0, _lg_0) {
  if (_ps_0.$ === "Nil") {
    return false;
  } else {
    const _p_0 = _ps_0["head"];
    const _rest_0 = _ps_0["tail"];
    return $SPEC$058bor$(($opt_auth_tainted$(($ledger_lookup$(_lg_0, _p_0)))), ($parents_tainted$(_rest_0, _lg_0)));
  }
}

function $ledger_record$(_lg_0, _cid_0, _base_0, _ps_0) {
  const _old_t_0 = ($existing_tainted$(($ledger_lookup$(_lg_0, _cid_0))));
  const _par_t_0 = ($parents_tainted$(_ps_0, _lg_0));
  return $prop_apply$(($SPEC$058bor$(($is_tainted$(_base_0)), ($SPEC$058bor$(_old_t_0, _par_t_0)))), _base_0);
}

function $is_privileged$(_act_0) {
  if (_act_0.$ === "SPEC.ReadOnly") {
    return false;
  } else if (_act_0.$ === "SPEC.ShellExec") {
    return true;
  } else if (_act_0.$ === "SPEC.CredRead") {
    return true;
  } else if (_act_0.$ === "SPEC.FsWrite") {
    return true;
  } else {
    return true;
  }
}

function $action_eq$(_a_0, _b_0) {
  if (_a_0.$ === "SPEC.ReadOnly") {
    if (_b_0.$ === "SPEC.ReadOnly") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.ShellExec") {
    if (_b_0.$ === "SPEC.ShellExec") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.CredRead") {
    if (_b_0.$ === "SPEC.CredRead") {
      return true;
    } else {
      return false;
    }
  } else if (_a_0.$ === "SPEC.FsWrite") {
    if (_b_0.$ === "SPEC.FsWrite") {
      return true;
    } else {
      return false;
    }
  } else {
    if (_b_0.$ === "SPEC.NetExfil") {
      return true;
    } else {
      return false;
    }
  }
}

function $token_matches$(_tok_0, _cid_0, _act_0, _now_0) {
  const _tcid_0 = _tok_0["cid"];
  const _tact_0 = _tok_0["act"];
  const _texp_0 = _tok_0["expiry"];
  const _tsig_0 = _tok_0["sig_valid"];
  return $SPEC$058band$(_tsig_0, ($SPEC$058band$(($SPEC$058nat_eq$(_tcid_0, _cid_0)), ($SPEC$058band$(($action_eq$(_tact_0, _act_0)), ($SPEC$058nat_le$(_now_0, _texp_0)))))));
}

function $has_valid_token$(_toks_0, _cid_0, _act_0, _now_0) {
  if (_toks_0.$ === "Nil") {
    return false;
  } else {
    const _tk_0 = _toks_0["head"];
    const _rest_0 = _toks_0["tail"];
    return $SPEC$058bor$(($token_matches$(_tk_0, _cid_0, _act_0, _now_0)), ($has_valid_token$(_rest_0, _cid_0, _act_0, _now_0)));
  }
}

function $arg_auth_branch$(_tainted_0, _cid_0, _act_0, _toks_0, _has_pk_0, _now_0) {
  if (!_tainted_0) {
    return true;
  } else {
    return $SPEC$058band$(_has_pk_0, ($has_valid_token$(_toks_0, _cid_0, _act_0, _now_0)));
  }
}

function $arg_authorized$(_cid_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0) {
  return $arg_auth_branch$(($opt_auth_tainted$(($ledger_lookup$(_lg_0, _cid_0)))), _cid_0, _act_0, _toks_0, _has_pk_0, _now_0);
}

function $all_args_authorized$(_args_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0) {
  if (_args_0.$ === "Nil") {
    return true;
  } else {
    const _c_0 = _args_0["head"];
    const _rest_0 = _args_0["tail"];
    return $SPEC$058band$(($arg_authorized$(_c_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0)), ($all_args_authorized$(_rest_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0)));
  }
}

function $check_priv_args$(_args_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0) {
  if (_args_0.$ === "Nil") {
    return false;
  } else {
    const _c_0 = _args_0["head"];
    const _rest_0 = _args_0["tail"];
    return $SPEC$058band$(($arg_authorized$(_c_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0)), ($all_args_authorized$(_rest_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0)));
  }
}

function $check_gate_priv$(_priv_0, _lg_0, _act_0, _args_0, _toks_0, _has_pk_0, _now_0) {
  if (!_priv_0) {
    return true;
  } else {
    return $check_priv_args$(_args_0, _lg_0, _act_0, _toks_0, _has_pk_0, _now_0);
  }
}

function $check_gate_signed_pk$(_lg_0, _act_0, _args_0, _toks_0, _has_pk_0, _now_0) {
  return $check_gate_priv$(($is_privileged$(_act_0)), _lg_0, _act_0, _args_0, _toks_0, _has_pk_0, _now_0);
}

function $check_gate_signed$(_lg_0, _act_0, _args_0, _toks_0, _now_0) {
  return $check_gate_signed_pk$(_lg_0, _act_0, _args_0, _toks_0, true, _now_0);
}

function $is_valid_header_meta$(_low4_0, _res3_0, _epi_0, _flags_0) {
  return $SPEC$058band$(($SPEC$058nat_eq$(_flags_0, 0)), ($SPEC$058band$(($SPEC$058nat_eq$(_res3_0, 0)), ($SPEC$058band$(($SPEC$058band$(($SPEC$058nat_le$(1, _low4_0)), ($SPEC$058nat_le$(_low4_0, 15)))), ($SPEC$058band$(($SPEC$058nat_le$(1, _epi_0)), ($SPEC$058nat_le$(_epi_0, 3)))))))));
}

function $action_to_code$(_act_0) {
  if (_act_0.$ === "SPEC.ReadOnly") {
    return 0;
  } else if (_act_0.$ === "SPEC.ShellExec") {
    return 1;
  } else if (_act_0.$ === "SPEC.CredRead") {
    return 2;
  } else if (_act_0.$ === "SPEC.FsWrite") {
    return 3;
  } else {
    return 4;
  }
}

function $action_from_code$(_code_0) {
  if (_code_0 === 0) {
    return {$: "Some", "value": {$: "SPEC.ReadOnly"}};
  } else if (_code_0 === 1) {
    return {$: "Some", "value": {$: "SPEC.ShellExec"}};
  } else if (_code_0 === 2) {
    return {$: "Some", "value": {$: "SPEC.CredRead"}};
  } else if (_code_0 === 3) {
    return {$: "Some", "value": {$: "SPEC.FsWrite"}};
  } else if (_code_0 === 4) {
    return {$: "Some", "value": {$: "SPEC.NetExfil"}};
  } else {
    return {$: "None"};
  }
}

function $classify_ro_branch$(_is_ro_0) {
  if (_is_ro_0) {
    return {$: "SPEC.ReadOnly"};
  } else {
    return {$: "SPEC.ShellExec"};
  }
}

function $classify_mcp_tool$(_pol_override_0, _verb_priv_0, _allow_ro_0, _builtin_ro_0, _trust_ann_0, _server_ro_hint_0) {
  if (_pol_override_0.$ === "Some") {
    const _act_0 = _pol_override_0["value"];
    return _act_0;
  } else {
    if (_verb_priv_0.$ === "Some") {
      const _vact_0 = _verb_priv_0["value"];
      return _vact_0;
    } else {
      return $classify_ro_branch$(($SPEC$058bor$(_allow_ro_0, ($SPEC$058bor$(_builtin_ro_0, ($SPEC$058band$(_trust_ann_0, _server_ro_hint_0)))))));
    }
  }
}

function $sanitize_step$($0, $1, $2, $3) {
  for (;;) {
    {
      const _xs_0 = $0;
      const _r_lt_0 = $1;
      const _r_gt_0 = $2;
      const _prev_0 = $3;
      if (_xs_0.$ === "Nil") {
        return {$: "Nil"};
      } else {
        const _t_0 = _xs_0["head"];
        if (_t_0.$ === "SPEC.Hidden") {
          const _rest_0 = _xs_0["tail"];
          $0 = _rest_0;
          $1 = _r_lt_0;
          $2 = _r_gt_0;
          $3 = _prev_0;
          continue;
        } else if (_t_0.$ === "SPEC.Lt") {
          const _rest_1 = _xs_0["tail"];
          if (_r_lt_0.$ === "SPEC.R0") {
            return {$: "Con", "head": {$: "SPEC.Lt"}, "tail": ($sanitize_step$(_rest_1, {$: "SPEC.R1"}, {$: "SPEC.R0"}, {$: "SPEC.PLt"}))};
          } else if (_r_lt_0.$ === "SPEC.R1") {
            return {$: "Con", "head": {$: "SPEC.Lt"}, "tail": ($sanitize_step$(_rest_1, {$: "SPEC.R2"}, {$: "SPEC.R0"}, {$: "SPEC.PLt"}))};
          } else {
            return {$: "Con", "head": {$: "SPEC.Esc"}, "tail": {$: "Con", "head": {$: "SPEC.Lt"}, "tail": ($sanitize_step$(_rest_1, {$: "SPEC.R1"}, {$: "SPEC.R0"}, {$: "SPEC.PLt"}))}};
          }
        } else if (_t_0.$ === "SPEC.Gt") {
          const _rest_2 = _xs_0["tail"];
          if (_r_gt_0.$ === "SPEC.R0") {
            if (_prev_0.$ === "SPEC.PPipe") {
              return {$: "Con", "head": {$: "SPEC.Esc"}, "tail": {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($sanitize_step$(_rest_2, {$: "SPEC.R0"}, {$: "SPEC.R1"}, {$: "SPEC.POther"}))}};
            } else if (_prev_0.$ === "SPEC.PLt") {
              return {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($sanitize_step$(_rest_2, {$: "SPEC.R0"}, {$: "SPEC.R1"}, {$: "SPEC.POther"}))};
            } else {
              return {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($sanitize_step$(_rest_2, {$: "SPEC.R0"}, {$: "SPEC.R1"}, {$: "SPEC.POther"}))};
            }
          } else if (_r_gt_0.$ === "SPEC.R1") {
            if (_prev_0.$ === "SPEC.PPipe") {
              return {$: "Con", "head": {$: "SPEC.Esc"}, "tail": {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($sanitize_step$(_rest_2, {$: "SPEC.R0"}, {$: "SPEC.R1"}, {$: "SPEC.POther"}))}};
            } else if (_prev_0.$ === "SPEC.PLt") {
              return {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($sanitize_step$(_rest_2, {$: "SPEC.R0"}, {$: "SPEC.R2"}, {$: "SPEC.POther"}))};
            } else {
              return {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($sanitize_step$(_rest_2, {$: "SPEC.R0"}, {$: "SPEC.R2"}, {$: "SPEC.POther"}))};
            }
          } else {
            if (_prev_0.$ === "SPEC.PPipe") {
              return {$: "Con", "head": {$: "SPEC.Esc"}, "tail": {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($sanitize_step$(_rest_2, {$: "SPEC.R0"}, {$: "SPEC.R1"}, {$: "SPEC.POther"}))}};
            } else if (_prev_0.$ === "SPEC.PLt") {
              return {$: "Con", "head": {$: "SPEC.Esc"}, "tail": {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($sanitize_step$(_rest_2, {$: "SPEC.R0"}, {$: "SPEC.R1"}, {$: "SPEC.POther"}))}};
            } else {
              return {$: "Con", "head": {$: "SPEC.Esc"}, "tail": {$: "Con", "head": {$: "SPEC.Gt"}, "tail": ($sanitize_step$(_rest_2, {$: "SPEC.R0"}, {$: "SPEC.R1"}, {$: "SPEC.POther"}))}};
            }
          }
        } else if (_t_0.$ === "SPEC.Pipe") {
          const _rest_3 = _xs_0["tail"];
          if (_prev_0.$ === "SPEC.PLt") {
            return {$: "Con", "head": {$: "SPEC.Esc"}, "tail": {$: "Con", "head": {$: "SPEC.Pipe"}, "tail": ($sanitize_step$(_rest_3, {$: "SPEC.R0"}, {$: "SPEC.R0"}, {$: "SPEC.PPipe"}))}};
          } else if (_prev_0.$ === "SPEC.PPipe") {
            return {$: "Con", "head": {$: "SPEC.Pipe"}, "tail": ($sanitize_step$(_rest_3, {$: "SPEC.R0"}, {$: "SPEC.R0"}, {$: "SPEC.PPipe"}))};
          } else {
            return {$: "Con", "head": {$: "SPEC.Pipe"}, "tail": ($sanitize_step$(_rest_3, {$: "SPEC.R0"}, {$: "SPEC.R0"}, {$: "SPEC.PPipe"}))};
          }
        } else if (_t_0.$ === "SPEC.Esc") {
          const _rest_4 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Esc"}, "tail": ($sanitize_step$(_rest_4, {$: "SPEC.R0"}, {$: "SPEC.R0"}, {$: "SPEC.POther"}))};
        } else {
          const _rest_5 = _xs_0["tail"];
          return {$: "Con", "head": {$: "SPEC.Other"}, "tail": ($sanitize_step$(_rest_5, {$: "SPEC.R0"}, {$: "SPEC.R0"}, {$: "SPEC.POther"}))};
        }
      }
    }
  }
}

function $sanitize_fences$(_xs_0) {
  return $sanitize_step$(_xs_0, {$: "SPEC.R0"}, {$: "SPEC.R0"}, {$: "SPEC.POther"});
}

function $render_r2_field$(_f_0) {
  if (_f_0.$ === "SPEC.R2Scalar") {
    const _k_0 = _f_0["key"];
    const _v_0 = _f_0["val"];
    return $SPEC$058append_sym$(($sanitize_fences$(_k_0)), {$: "Con", "head": {$: "SPEC.Other"}, "tail": ($sanitize_fences$(_v_0))});
  } else if (_f_0.$ === "SPEC.R2Table") {
    const _k_1 = _f_0["key"];
    const _col_0 = _f_0["col_hdr"];
    const _c1_0 = _f_0["cell1"];
    const _c2_0 = _f_0["cell2"];
    const _row_0 = ($sanitize_fences$(($SPEC$058append_sym$(($sanitize_fences$(_c1_0)), {$: "Con", "head": {$: "SPEC.Pipe"}, "tail": ($sanitize_fences$(_c2_0))}))));
    return $SPEC$058append_sym$(($sanitize_fences$(_k_1)), {$: "Con", "head": {$: "SPEC.Other"}, "tail": ($SPEC$058append_sym$(($sanitize_fences$(_col_0)), {$: "Con", "head": {$: "SPEC.Other"}, "tail": _row_0}))});
  } else {
    const _k_2 = _f_0["key"];
    const _sp_0 = _f_0["space"];
    return $SPEC$058append_sym$(($sanitize_fences$(_k_2)), {$: "Con", "head": {$: "SPEC.Other"}, "tail": ($sanitize_fences$({$: "Con", "head": {$: "SPEC.Lt"}, "tail": {$: "Con", "head": {$: "SPEC.Other"}, "tail": ($SPEC$058append_sym$(($sanitize_fences$(_sp_0)), {$: "Con", "head": {$: "SPEC.Gt"}, "tail": {$: "Nil"}}))}}))});
  }
}

function $r2_compact_mode$(_a_0) {
  const _t_0 = _a_0["clean_bits"];
  if (_t_0 === 0) {
    return {$: "SPEC.FullMealyFence"};
  } else if (_t_0 === 1) {
    const _t_1 = _a_0["ext"];
    if (!_t_1) {
      const _t_2 = _a_0["tainted"];
      if (!_t_2) {
        return {$: "SPEC.CompactHeader"};
      } else {
        return {$: "SPEC.FullMealyFence"};
      }
    } else {
      return {$: "SPEC.FullMealyFence"};
    }
  } else if (_t_0 === 2) {
    const _t_3 = _a_0["ext"];
    if (!_t_3) {
      const _t_4 = _a_0["tainted"];
      if (!_t_4) {
        return {$: "SPEC.CompactHeader"};
      } else {
        return {$: "SPEC.FullMealyFence"};
      }
    } else {
      return {$: "SPEC.FullMealyFence"};
    }
  } else {
    return {$: "SPEC.FullMealyFence"};
  }
}

function $virtual_atlas_mode$(_a_0) {
  return $r2_compact_mode$(_a_0);
}

function $is_null_or_missing_str$(_xs_0) {
  if (_xs_0.$ === "Con") {
    const _t_0 = _xs_0["head"];
    if (_t_0.$ === "SPEC.Lt") {
      const _t_1 = _xs_0["tail"];
      if (_t_1.$ === "Con") {
        const _t_2 = _t_1["head"];
        if (_t_2.$ === "SPEC.Other") {
          const _t_3 = _t_1["tail"];
          if (_t_3.$ === "Con") {
            const _t_4 = _t_3["head"];
            if (_t_4.$ === "SPEC.Gt") {
              const _t_5 = _t_3["tail"];
              if (_t_5.$ === "Nil") {
                return true;
              } else {
                return false;
              }
            } else {
              return false;
            }
          } else {
            return false;
          }
        } else {
          return false;
        }
      } else {
        return false;
      }
    } else if (_t_0.$ === "SPEC.Other") {
      const _t_6 = _xs_0["tail"];
      if (_t_6.$ === "Nil") {
        return true;
      } else {
        return false;
      }
    } else {
      return false;
    }
  } else {
    return false;
  }
}

function $encode_nonempty_cell$(_is_nm_0, _eff_0) {
  if (_is_nm_0) {
    return {$: "SPEC.OutQuotedStr", "s": ($sanitize_fences$(_eff_0))};
  } else {
    return {$: "SPEC.OutPlainStr", "s": ($sanitize_fences$(_eff_0))};
  }
}

function $encode_cleaned_str$(_eff_0) {
  if (_eff_0.$ === "Nil") {
    return {$: "SPEC.OutEmptyQuoted"};
  } else {
    const _h_0 = _eff_0["head"];
    const _t_0 = _eff_0["tail"];
    return $encode_nonempty_cell$(($is_null_or_missing_str$({$: "Con", "head": _h_0, "tail": _t_0})), {$: "Con", "head": _h_0, "tail": _t_0});
  }
}

function $encode_table_cell$(_c_0) {
  if (_c_0.$ === "SPEC.CellNull") {
    return {$: "SPEC.OutNull"};
  } else if (_c_0.$ === "SPEC.CellMissing") {
    return {$: "SPEC.OutMissing"};
  } else {
    const _raw_0 = _c_0["raw"];
    return $encode_cleaned_str$(($SPEC$058strip_hidden$(_raw_0)));
  }
}

function $is_valid_lens_tier$(_tier_0) {
  return $SPEC$058nat_le$(_tier_0, 3);
}

function $select_val$(_eq_0, _v_0, _fb_0) {
  if (_eq_0) {
    return {$: "Some", "value": _v_0};
  } else {
    return _fb_0;
  }
}

function $map_find_val$(_entries_0, _key_0) {
  if (_entries_0.$ === "Nil") {
    return {$: "None"};
  } else {
    const _t_0 = _entries_0["head"];
    const _ek_0 = _t_0["k"];
    const _v_0 = _t_0["v"];
    const _rest_0 = _entries_0["tail"];
    return $select_val$(($SPEC$058nat_eq$(_ek_0, _key_0)), _v_0, ($map_find_val$(_rest_0, _key_0)));
  }
}

function $list_nth_val$($0, $1) {
  for (;;) {
    {
      const _items_0 = $0;
      const _idx_0 = $1;
      if (_items_0.$ === "Nil") {
        return {$: "None"};
      } else {
        const _h_0 = _items_0["head"];
        const __0 = _items_0["tail"];
        if (_idx_0 === 0) {
          return {$: "Some", "value": _h_0};
        } else {
          const _pi_0 = (_idx_0 - 1);
          $0 = __0;
          $1 = _pi_0;
          continue;
        }
      }
    }
  }
}

function $extract_step$(_cur_0, _seg_0) {
  if (_cur_0.$ === "SPEC.VMap") {
    const _es_0 = _cur_0["entries"];
    if (_seg_0.$ === "SPEC.PKey") {
      const _k_0 = _seg_0["k"];
      return $map_find_val$(_es_0, _k_0);
    } else {
      return {$: "None"};
    }
  } else if (_cur_0.$ === "SPEC.VArr") {
    const _xs_0 = _cur_0["items"];
    if (_seg_0.$ === "SPEC.PIdx") {
      const _i_0 = _seg_0["i"];
      return $list_nth_val$(_xs_0, _i_0);
    } else {
      return {$: "None"};
    }
  } else {
    return {$: "None"};
  }
}

function $extract_opt_step$(_cur_0, _seg_0) {
  if (_cur_0.$ === "None") {
    return {$: "None"};
  } else {
    const _v_0 = _cur_0["value"];
    return $extract_step$(_v_0, _seg_0);
  }
}

function $extract_field_opt$($0, $1) {
  for (;;) {
    {
      const _path_0 = $0;
      const _cur_0 = $1;
      if (_path_0.$ === "Nil") {
        return _cur_0;
      } else {
        const _seg_0 = _path_0["head"];
        const _rest_0 = _path_0["tail"];
        $0 = _rest_0;
        $1 = ($extract_opt_step$(_cur_0, _seg_0));
        continue;
      }
    }
  }
}

function $extract_field$(_cur_0, _path_0) {
  return $extract_field_opt$(_path_0, {$: "Some", "value": _cur_0});
}

function $encode_pos_branch$(_is_small_0, _n_0) {
  if (_is_small_0) {
    return {$: "SPEC.WFix", "n": _n_0};
  } else {
    return {$: "SPEC.WTagIntPos", "n": _n_0};
  }
}

function $encode_canon_int$(_lim_0, _ulim_0, _v_0) {
  if (_v_0.$ === "SPEC.LPos") {
    const _n_0 = _v_0["n"];
    return $encode_pos_branch$(($SPEC$058nat_lt$(_n_0, _lim_0)), _n_0);
  } else if (_v_0.$ === "SPEC.LNeg") {
    const _m_0 = _v_0["m"];
    return {$: "SPEC.WTagIntNeg", "m": _m_0};
  } else {
    const _d_0 = _v_0["delta"];
    return {$: "SPEC.WTagUint", "u": ($SPEC$058nat_add$(_ulim_0, _d_0))};
  }
}

function $decode_fix_branch$(_ok_0, _n_0) {
  if (_ok_0) {
    return {$: "Some", "value": {$: "SPEC.LPos", "n": _n_0}};
  } else {
    return {$: "None"};
  }
}

function $decode_pos_branch$(_too_small_0, _n_0) {
  if (_too_small_0) {
    return {$: "None"};
  } else {
    return {$: "Some", "value": {$: "SPEC.LPos", "n": _n_0}};
  }
}

function $decode_uint_branch$(_too_small_0, _ulim_0, _u_0) {
  if (_too_small_0) {
    return {$: "None"};
  } else {
    return {$: "Some", "value": {$: "SPEC.LBigUint", "delta": ($SPEC$058nat_sub$(_u_0, _ulim_0))}};
  }
}

function $decode_canon_int$(_lim_0, _ulim_0, _w_0) {
  if (_w_0.$ === "SPEC.WFix") {
    const _n_0 = _w_0["n"];
    return $decode_fix_branch$(($SPEC$058nat_lt$(_n_0, _lim_0)), _n_0);
  } else if (_w_0.$ === "SPEC.WTagIntPos") {
    const _n_1 = _w_0["n"];
    return $decode_pos_branch$(($SPEC$058nat_lt$(_n_1, _lim_0)), _n_1);
  } else if (_w_0.$ === "SPEC.WTagIntNeg") {
    const _m_0 = _w_0["m"];
    return {$: "Some", "value": {$: "SPEC.LNeg", "m": _m_0}};
  } else {
    const _u_0 = _w_0["u"];
    return $decode_uint_branch$(($SPEC$058nat_lt$(_u_0, _ulim_0)), _ulim_0, _u_0);
  }
}

function $verify_canon_int_zero_alloc$(_lim_0, _ulim_0, _w_0) {
  if (_w_0.$ === "SPEC.WFix") {
    const _n_0 = _w_0["n"];
    return $SPEC$058nat_lt$(_n_0, _lim_0);
  } else if (_w_0.$ === "SPEC.WTagIntPos") {
    const _n_1 = _w_0["n"];
    return $SPEC$058bnot$(($SPEC$058nat_lt$(_n_1, _lim_0)));
  } else if (_w_0.$ === "SPEC.WTagIntNeg") {
    return true;
  } else {
    const _u_0 = _w_0["u"];
    return $SPEC$058bnot$(($SPEC$058nat_lt$(_u_0, _ulim_0)));
  }
}

function $is_some_int$(_m_0) {
  if (_m_0.$ === "None") {
    return false;
  } else {
    return true;
  }
}

function $canonicalize_f64$(_f_0) {
  if (_f_0.$ === "SPEC.FPosZero") {
    return {$: "SPEC.FPosZero"};
  } else if (_f_0.$ === "SPEC.FNegZero") {
    return {$: "SPEC.FPosZero"};
  } else if (_f_0.$ === "SPEC.FFinite") {
    const _b_0 = _f_0["bits"];
    return {$: "SPEC.FFinite", "bits": _b_0};
  } else if (_f_0.$ === "SPEC.FInf") {
    const _p_0 = _f_0["pos"];
    return {$: "SPEC.FInf", "pos": _p_0};
  } else if (_f_0.$ === "SPEC.FCanonQNaN") {
    return {$: "SPEC.FCanonQNaN"};
  } else {
    return {$: "SPEC.FCanonQNaN"};
  }
}

function $verify_canon_f64$(_f_0) {
  if (_f_0.$ === "SPEC.FPosZero") {
    return true;
  } else if (_f_0.$ === "SPEC.FNegZero") {
    return false;
  } else if (_f_0.$ === "SPEC.FFinite") {
    return true;
  } else if (_f_0.$ === "SPEC.FInf") {
    return true;
  } else if (_f_0.$ === "SPEC.FCanonQNaN") {
    return true;
  } else {
    return false;
  }
}

function $verify_map_keys_from$(_ks_0, _min_allowed_0, _nkeys_0) {
  if (_ks_0.$ === "Nil") {
    return true;
  } else {
    const _k_0 = _ks_0["head"];
    const _rest_0 = _ks_0["tail"];
    return $SPEC$058band$(($SPEC$058nat_le$(_min_allowed_0, _k_0)), ($SPEC$058band$(($SPEC$058nat_lt$(_k_0, _nkeys_0)), ($verify_map_keys_from$(_rest_0, nat_chk(_k_0 + 1), _nkeys_0)))));
  }
}

function $verify_map_keys$(_nkeys_0, _ks_0) {
  return $verify_map_keys_from$(_ks_0, 0, _nkeys_0);
}

function $list_contains_nat$(_xs_0, _target_0) {
  if (_xs_0.$ === "Nil") {
    return false;
  } else {
    const _x_0 = _xs_0["head"];
    const _rest_0 = _xs_0["tail"];
    return $SPEC$058bor$(($SPEC$058nat_eq$(_x_0, _target_0)), ($list_contains_nat$(_rest_0, _target_0)));
  }
}

function $all_dict_keys_used$(_nkeys_0, _refs_0) {
  if (_nkeys_0 === 0) {
    return true;
  } else {
    const _pk_0 = (_nkeys_0 - 1);
    return $SPEC$058band$(($list_contains_nat$(_refs_0, _pk_0)), ($all_dict_keys_used$(_pk_0, _refs_0)));
  }
}

function $emit_sentinel_json$(_v_0) {
  if (_v_0.$ === "SPEC.SVPlain") {
    const _t_0 = _v_0["tag"];
    return {$: "SPEC.JPlain", "tag": _t_0};
  } else if (_v_0.$ === "SPEC.SVBytes") {
    const _r_0 = _v_0["raw"];
    return {$: "SPEC.JBytesObj", "ok": true, "raw": _r_0};
  } else if (_v_0.$ === "SPEC.SVFloatSpecial") {
    const _c_0 = _v_0["code"];
    return {$: "SPEC.JFloatObj", "ok": true, "code": _c_0};
  } else if (_v_0.$ === "SPEC.SVTensor") {
    const _a_0 = _v_0["arena"];
    const _dt_0 = _v_0["dtype"];
    return {$: "SPEC.JTensorObj", "ok": true, "arena": _a_0, "dtype": _dt_0};
  } else if (_v_0.$ === "SPEC.SVMapPlain") {
    const _p_0 = _v_0["payload"];
    return {$: "SPEC.JMapPlain", "payload": _p_0};
  } else {
    const _kk_0 = _v_0["key_kind"];
    const _p_1 = _v_0["payload"];
    return {$: "SPEC.JMapWrap", "ok": true, "key_kind": _kk_0, "payload": _p_1};
  }
}

function $parse_sentinel_json$(_j_0) {
  if (_j_0.$ === "SPEC.JPlain") {
    const _t_0 = _j_0["tag"];
    return {$: "Some", "value": {$: "SPEC.SVPlain", "tag": _t_0}};
  } else if (_j_0.$ === "SPEC.JBytesObj") {
    const _t_1 = _j_0["ok"];
    if (_t_1) {
      const _r_0 = _j_0["raw"];
      return {$: "Some", "value": {$: "SPEC.SVBytes", "raw": _r_0}};
    } else {
      return {$: "None"};
    }
  } else if (_j_0.$ === "SPEC.JFloatObj") {
    const _t_2 = _j_0["ok"];
    if (_t_2) {
      const _c_0 = _j_0["code"];
      return {$: "Some", "value": {$: "SPEC.SVFloatSpecial", "code": _c_0}};
    } else {
      return {$: "None"};
    }
  } else if (_j_0.$ === "SPEC.JTensorObj") {
    const _t_3 = _j_0["ok"];
    if (_t_3) {
      const _a_0 = _j_0["arena"];
      const _dt_0 = _j_0["dtype"];
      return {$: "Some", "value": {$: "SPEC.SVTensor", "arena": _a_0, "dtype": _dt_0}};
    } else {
      return {$: "None"};
    }
  } else if (_j_0.$ === "SPEC.JMapPlain") {
    const _p_0 = _j_0["payload"];
    return {$: "Some", "value": {$: "SPEC.SVMapPlain", "payload": _p_0}};
  } else {
    const _t_4 = _j_0["ok"];
    if (_t_4) {
      const _kk_0 = _j_0["key_kind"];
      const _p_1 = _j_0["payload"];
      return {$: "Some", "value": {$: "SPEC.SVMapReserved", "key_kind": _kk_0, "payload": _p_1}};
    } else {
      return {$: "None"};
    }
  }
}

function $lookup_tensor$($0, $1) {
  for (;;) {
    {
      const _ts_0 = $0;
      const _idx_0 = $1;
      if (_ts_0.$ === "Nil") {
        return {$: "None"};
      } else {
        const _h_0 = _ts_0["head"];
        const __0 = _ts_0["tail"];
        if (_idx_0 === 0) {
          return {$: "Some", "value": _h_0};
        } else {
          const _pi_0 = (_idx_0 - 1);
          $0 = __0;
          $1 = _pi_0;
          continue;
        }
      }
    }
  }
}

function $cons_resolved$(_idx_0, _td_opt_0, _tail_opt_0) {
  if (_td_opt_0.$ === "Some") {
    const _td_0 = _td_opt_0["value"];
    if (_tail_opt_0.$ === "Some") {
      const _more_0 = _tail_opt_0["value"];
      return {$: "Some", "value": {$: "Con", "head": {$: "SPEC.BTensor", "idx": _idx_0, "td": _td_0}, "tail": _more_0}};
    } else {
      return {$: "None"};
    }
  } else {
    return {$: "None"};
  }
}

function $resolve_tensor_refs$(_refs_0, _ts_0) {
  if (_refs_0.$ === "Nil") {
    return {$: "Some", "value": {$: "Nil"}};
  } else {
    const _idx_0 = _refs_0["head"];
    const _rest_0 = _refs_0["tail"];
    return $cons_resolved$(_idx_0, ($lookup_tensor$(_ts_0, _idx_0)), ($resolve_tensor_refs$(_rest_0, _ts_0)));
  }
}

function $wrap_rcid$(_frame_cid_0, _bound_opt_0) {
  if (_bound_opt_0.$ === "None") {
    return {$: "None"};
  } else {
    const _bound_0 = _bound_opt_0["value"];
    return {$: "Some", "value": {$: "SPEC.RCid", "frame_cid": _frame_cid_0, "bound_tensors": _bound_0}};
  }
}

function $resolved_frame_cid$(_frame_cid_0, _refs_0, _ts_0) {
  return $wrap_rcid$(_frame_cid_0, ($resolve_tensor_refs$(_refs_0, _ts_0)));
}

function $zone_extend$(_z_0, _k_0) {
  const _mn_0 = _z_0["min_k"];
  const _mx_0 = _z_0["max_k"];
  return {$: "SPEC.Zone", "min_k": ($SPEC$058nat_min$(_mn_0, _k_0)), "max_k": ($SPEC$058nat_max$(_mx_0, _k_0))};
}

function $build_zone_loop$($0, $1) {
  for (;;) {
    {
      const _ks_0 = $0;
      const _z_0 = $1;
      if (_ks_0.$ === "Nil") {
        return _z_0;
      } else {
        const _k_0 = _ks_0["head"];
        const _rest_0 = _ks_0["tail"];
        $0 = _rest_0;
        $1 = ($zone_extend$(_z_0, _k_0));
        continue;
      }
    }
  }
}

function $build_zone$(_k0_0, _ks_0) {
  return $build_zone_loop$(_ks_0, {$: "SPEC.Zone", "min_k": _k0_0, "max_k": _k0_0});
}

function $zone_overlaps$(_z_0, _lo_0, _hi_0) {
  const _mn_0 = _z_0["min_k"];
  const _mx_0 = _z_0["max_k"];
  return $SPEC$058band$(($SPEC$058nat_le$(_lo_0, _mx_0)), ($SPEC$058nat_le$(_mn_0, _hi_0)));
}

function $take_gt_branch$(_le_hi_0, _idx_0, _tail_res_0) {
  if (!_le_hi_0) {
    return {$: "Nil"};
  } else {
    return {$: "Con", "head": _idx_0, "tail": _tail_res_0};
  }
}

function $take_until_gt_hi$(_zs_0, _idx_0, _hi_0) {
  if (_zs_0.$ === "Nil") {
    return {$: "Nil"};
  } else {
    const _t_0 = _zs_0["head"];
    const _mn_0 = _t_0["min_k"];
    const _rest_0 = _zs_0["tail"];
    return $take_gt_branch$(($SPEC$058nat_le$(_mn_0, _hi_0)), _idx_0, ($take_until_gt_hi$(_rest_0, nat_chk(_idx_0 + 1), _hi_0)));
  }
}

function $qkr_branch$(_lt_lo_0, _rest_res_0, _cur_res_0) {
  if (_lt_lo_0) {
    return _rest_res_0;
  } else {
    return _cur_res_0;
  }
}

function $query_key_range_at$(_zs_0, _idx_0, _lo_0, _hi_0) {
  if (_zs_0.$ === "Nil") {
    return {$: "Nil"};
  } else {
    const _t_0 = _zs_0["head"];
    const _mn_0 = _t_0["min_k"];
    const _mx_0 = _t_0["max_k"];
    const _rest_0 = _zs_0["tail"];
    return $qkr_branch$(($SPEC$058nat_lt$(_mx_0, _lo_0)), ($query_key_range_at$(_rest_0, nat_chk(_idx_0 + 1), _lo_0, _hi_0)), ($take_until_gt_hi$({$: "Con", "head": {$: "SPEC.Zone", "min_k": _mn_0, "max_k": _mx_0}, "tail": _rest_0}, _idx_0, _hi_0)));
  }
}

function $qkr_le_branch$(_ok_0, _res_0) {
  if (!_ok_0) {
    return {$: "Nil"};
  } else {
    return _res_0;
  }
}

function $query_key_range_pages$(_zs_0, _lo_0, _hi_0) {
  return $qkr_le_branch$(($SPEC$058nat_le$(_lo_0, _hi_0)), ($query_key_range_at$(_zs_0, 0, _lo_0, _hi_0)));
}

function $list_len_d$(_xs_0) {
  if (_xs_0.$ === "Nil") {
    return 0;
  } else {
    const _rest_0 = _xs_0["tail"];
    return nat_chk(($list_len_d$(_rest_0)) + 1);
  }
}

function $merkle_pair_level$(_xs_0) {
  if (_xs_0.$ === "Nil") {
    return {$: "Nil"};
  } else {
    const _a_0 = _xs_0["head"];
    const _t_0 = _xs_0["tail"];
    if (_t_0.$ === "Nil") {
      return {$: "Con", "head": _a_0, "tail": {$: "Nil"}};
    } else {
      const _b_0 = _t_0["head"];
      const _rest_0 = _t_0["tail"];
      return {$: "Con", "head": {$: "SPEC.HNode01", "left": _a_0, "right": _b_0}, "tail": ($merkle_pair_level$(_rest_0))};
    }
  }
}

function $merkle_reduce_fuel$($0, $1) {
  for (;;) {
    {
      const _fuel_0 = $0;
      const _xs_0 = $1;
      if (_fuel_0 === 0) {
        if (_xs_0.$ === "Nil") {
          return {$: "SPEC.HEmpty"};
        } else {
          const _only_0 = _xs_0["head"];
          const _t_0 = _xs_0["tail"];
          if (_t_0.$ === "Nil") {
            return _only_0;
          } else {
            return _only_0;
          }
        }
      } else {
        const _pf_0 = (_fuel_0 - 1);
        if (_xs_0.$ === "Nil") {
          return {$: "SPEC.HEmpty"};
        } else {
          const _only_1 = _xs_0["head"];
          const _t_1 = _xs_0["tail"];
          if (_t_1.$ === "Nil") {
            return _only_1;
          } else {
            const _b_0 = _t_1["head"];
            const _rest_0 = _t_1["tail"];
            $0 = _pf_0;
            $1 = {$: "Con", "head": {$: "SPEC.HNode01", "left": _only_1, "right": _b_0}, "tail": ($merkle_pair_level$(_rest_0))};
            continue;
          }
        }
      }
    }
  }
}

function $merkle_tree_digest$(_xs_0) {
  return $merkle_reduce_fuel$(($list_len_d$(_xs_0)), _xs_0);
}

function $shard_merkle_branch$(_tensors_0, _frames_0) {
  if (_tensors_0.$ === "Nil") {
    return {$: "SPEC.HRoot02", "f_cnt": ($list_len_d$(_frames_0)), "f_tree": ($merkle_tree_digest$(_frames_0))};
  } else {
    const _t0_0 = _tensors_0["head"];
    const _trest_0 = _tensors_0["tail"];
    return {$: "SPEC.HRoot04", "f_cnt": ($list_len_d$(_frames_0)), "f_tree": ($merkle_tree_digest$(_frames_0)), "t_cnt": ($list_len_d$({$: "Con", "head": _t0_0, "tail": _trest_0})), "t_tree": ($merkle_tree_digest$({$: "Con", "head": _t0_0, "tail": _trest_0}))};
  }
}

function $shard_merkle_root$(_frames_0, _tensors_0) {
  return $shard_merkle_branch$(_tensors_0, _frames_0);
}

function $wal_prepend$(_p_0, _r_0) {
  if (_r_0.$ === "SPEC.WalOk") {
    const _ps_0 = _r_0["live"];
    return {$: "SPEC.WalOk", "live": {$: "Con", "head": _p_0, "tail": _ps_0}};
  } else {
    return {$: "SPEC.WalErr"};
  }
}

function $wal_seq_branch$(_ok_0, _p_0, _rest_res_0) {
  if (!_ok_0) {
    return {$: "SPEC.WalErr"};
  } else {
    return $wal_prepend$(_p_0, _rest_res_0);
  }
}

function $wal_torn_branch$(_recover_torn_0) {
  if (_recover_torn_0) {
    return {$: "SPEC.WalOk", "live": {$: "Nil"}};
  } else {
    return {$: "SPEC.WalErr"};
  }
}

function $wal_recover_mode$(_recs_0, _exp_seq_0, _recover_torn_0) {
  if (_recs_0.$ === "Nil") {
    return {$: "SPEC.WalOk", "live": {$: "Nil"}};
  } else {
    const _t_0 = _recs_0["head"];
    const _t_1 = _t_0["valid"];
    if (_t_1) {
      const _seq_0 = _t_0["seq"];
      const _p_0 = _t_0["payload"];
      const _rest_0 = _recs_0["tail"];
      return $wal_seq_branch$(($SPEC$058nat_eq$(_seq_0, _exp_seq_0)), _p_0, ($wal_recover_mode$(_rest_0, nat_chk(_exp_seq_0 + 1), _recover_torn_0)));
    } else {
      const _t_2 = _recs_0["tail"];
      if (_t_2.$ === "Nil") {
        return $wal_torn_branch$(_recover_torn_0);
      } else {
        return {$: "SPEC.WalErr"};
      }
    }
  }
}

function $remove_cid_keep$(_eq_0, _x_0, _rest_0) {
  if (_eq_0) {
    return _rest_0;
  } else {
    return {$: "Con", "head": _x_0, "tail": _rest_0};
  }
}

function $remove_cid$(_xs_0, _target_0) {
  if (_xs_0.$ === "Nil") {
    return {$: "Nil"};
  } else {
    const _x_0 = _xs_0["head"];
    const _rest_0 = _xs_0["tail"];
    return $remove_cid_keep$(($SPEC$058nat_eq$(_x_0, _target_0)), _x_0, ($remove_cid$(_rest_0, _target_0)));
  }
}

function $wal_replay_live$($0, $1) {
  for (;;) {
    {
      const _ops_0 = $0;
      const _live_0 = $1;
      if (_ops_0.$ === "Nil") {
        return _live_0;
      } else {
        const _t_0 = _ops_0["head"];
        if (_t_0.$ === "SPEC.OpFrame") {
          const _c_0 = _t_0["cid"];
          const _rest_0 = _ops_0["tail"];
          $0 = _rest_0;
          $1 = ($SPEC$058append_nat$(($remove_cid$(_live_0, _c_0)), {$: "Con", "head": _c_0, "tail": {$: "Nil"}}));
          continue;
        } else {
          const _c_1 = _t_0["cid"];
          const _rest_1 = _ops_0["tail"];
          $0 = _rest_1;
          $1 = ($remove_cid$(_live_0, _c_1));
          continue;
        }
      }
    }
  }
}

function $ivf_push_if$(_ge_0, _v_0, _rest_0) {
  if (_ge_0) {
    return {$: "Con", "head": _v_0, "tail": _rest_0};
  } else {
    return _rest_0;
  }
}

function $ivf_wal_filter_from$(_recs_0, _applied_seq_0) {
  if (_recs_0.$ === "Nil") {
    return {$: "Nil"};
  } else {
    const _t_0 = _recs_0["head"];
    const _s_0 = _t_0["seq"];
    const _v_0 = _t_0["vec_id"];
    const _rest_0 = _recs_0["tail"];
    return $ivf_push_if$(($SPEC$058nat_le$(_applied_seq_0, _s_0)), _v_0, ($ivf_wal_filter_from$(_rest_0, _applied_seq_0)));
  }
}

function $live_ivf_recover$(_base_vecs_0, _applied_seq_0, _wal_recs_0) {
  return $SPEC$058append_nat$(_base_vecs_0, ($ivf_wal_filter_from$(_wal_recs_0, _applied_seq_0)));
}

function $check_statepage_runtime$(_expected_rt_0, _file_rt_0) {
  if (_expected_rt_0.$ === "None") {
    return true;
  } else {
    const __0 = _expected_rt_0["value"];
    if (_file_rt_0.$ === "None") {
      return false;
    } else {
      const _got_0 = _file_rt_0["value"];
      return $SPEC$058nat_eq$(__0, _got_0);
    }
  }
}

function $statepage_parse_precedence$(_has_key_0, _hmac_flag_0, _mac_valid_0, _hdr_valid_0) {
  if (_has_key_0) {
    if (_hmac_flag_0 === 0) {
      return {$: "SPEC.SpAuthMacMismatch"};
    } else if (_hmac_flag_0 === 1) {
      if (_mac_valid_0) {
        if (_hdr_valid_0) {
          return {$: "SPEC.SpOk"};
        } else {
          return {$: "SPEC.SpInvalidContract"};
        }
      } else {
        return {$: "SPEC.SpAuthMacMismatch"};
      }
    } else {
      return {$: "SPEC.SpAuthMacMismatch"};
    }
  } else {
    if (_hmac_flag_0 === 0) {
      if (_hdr_valid_0) {
        return {$: "SPEC.SpOk"};
      } else {
        return {$: "SPEC.SpInvalidContract"};
      }
    } else if (_hmac_flag_0 === 1) {
      return {$: "SPEC.SpAuthMacMismatch"};
    } else {
      return {$: "SPEC.SpNonCanonicalFlags"};
    }
  }
}

function $0m0(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": nat_host(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m1(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": BigInt(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m4(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.Auth": at = at[key] = {...v, "clean_bits": nat_host(v["clean_bits"])}; return top[0];
      default: throw "bend: SPEC.Auth has no tag " + v?.$ + " (its tags: SPEC.Auth); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m3(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.LNode": at = at[key] = {...v, "cid": nat_host(v["cid"]), "auth": $0m4(v["auth"])}; return top[0];
      default: throw "bend: SPEC.LedgerNode has no tag " + v?.$ + " (its tags: SPEC.LNode); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m2(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m3(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m7(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.Auth": at = at[key] = {...v, "clean_bits": BigInt(v["clean_bits"])}; return top[0];
      default: throw "bend: SPEC.Auth has no tag " + v?.$ + " (its tags: SPEC.Auth); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m6(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.LNode": at = at[key] = {...v, "cid": BigInt(v["cid"]), "auth": $0m7(v["auth"])}; return top[0];
      default: throw "bend: SPEC.LedgerNode has no tag " + v?.$ + " (its tags: SPEC.LNode); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m5(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m6(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m9(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.Tok": at = at[key] = {...v, "cid": nat_host(v["cid"]), "expiry": nat_host(v["expiry"])}; return top[0];
      default: throw "bend: SPEC.DeclassToken has no tag " + v?.$ + " (its tags: SPEC.Tok); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m8(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m9(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m11(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.Tok": at = at[key] = {...v, "cid": BigInt(v["cid"]), "expiry": BigInt(v["expiry"])}; return top[0];
      default: throw "bend: SPEC.DeclassToken has no tag " + v?.$ + " (its tags: SPEC.Tok); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m10(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m11(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m13(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.OpFrame": at = at[key] = {...v, "cid": nat_host(v["cid"])}; return top[0];
      case "SPEC.OpTomb": at = at[key] = {...v, "cid": nat_host(v["cid"])}; return top[0];
      default: throw "bend: SPEC.WalOp has no tag " + v?.$ + " (its tags: SPEC.OpFrame, SPEC.OpTomb); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m12(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m13(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m15(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.OpFrame": at = at[key] = {...v, "cid": BigInt(v["cid"])}; return top[0];
      case "SPEC.OpTomb": at = at[key] = {...v, "cid": BigInt(v["cid"])}; return top[0];
      default: throw "bend: SPEC.WalOp has no tag " + v?.$ + " (its tags: SPEC.OpFrame, SPEC.OpTomb); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m14(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m15(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m17(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.IvfRec": at = at[key] = {...v, "seq": nat_host(v["seq"]), "vec_id": nat_host(v["vec_id"])}; return top[0];
      default: throw "bend: SPEC.IvfWalRec has no tag " + v?.$ + " (its tags: SPEC.IvfRec); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m16(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m17(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m19(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.IvfRec": at = at[key] = {...v, "seq": BigInt(v["seq"]), "vec_id": BigInt(v["vec_id"])}; return top[0];
      default: throw "bend: SPEC.IvfWalRec has no tag " + v?.$ + " (its tags: SPEC.IvfRec); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m18(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m19(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m20(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m4(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m21(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m7(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m22(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m4(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m23(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m7(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m25(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.PKey": at = at[key] = {...v, "k": nat_host(v["k"])}; return top[0];
      case "SPEC.PIdx": at = at[key] = {...v, "i": nat_host(v["i"])}; return top[0];
      default: throw "bend: SPEC.PathSeg has no tag " + v?.$ + " (its tags: SPEC.PKey, SPEC.PIdx); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m24(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m25(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m27(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.PKey": at = at[key] = {...v, "k": BigInt(v["k"])}; return top[0];
      case "SPEC.PIdx": at = at[key] = {...v, "i": BigInt(v["i"])}; return top[0];
      default: throw "bend: SPEC.PathSeg has no tag " + v?.$ + " (its tags: SPEC.PKey, SPEC.PIdx); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m26(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m27(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m31(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m30(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m30(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.VAtom": at = at[key] = {...v, "n": nat_host(v["n"])}; return top[0];
      case "SPEC.VArr": at = at[key] = {...v, "items": $0m31(v["items"])}; return top[0];
      case "SPEC.VMap": at = at[key] = {...v, "entries": $0m28(v["entries"])}; return top[0];
      default: throw "bend: SPEC.ValTree has no tag " + v?.$ + " (its tags: SPEC.VAtom, SPEC.VArr, SPEC.VMap); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m29(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.MEntry": at = at[key] = {...v, "k": nat_host(v["k"]), "v": $0m30(v["v"])}; return top[0];
      default: throw "bend: SPEC.MapEntry has no tag " + v?.$ + " (its tags: SPEC.MEntry); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m28(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m29(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m35(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m34(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m34(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.VAtom": at = at[key] = {...v, "n": BigInt(v["n"])}; return top[0];
      case "SPEC.VArr": at = at[key] = {...v, "items": $0m35(v["items"])}; return top[0];
      case "SPEC.VMap": at = at[key] = {...v, "entries": $0m32(v["entries"])}; return top[0];
      default: throw "bend: SPEC.ValTree has no tag " + v?.$ + " (its tags: SPEC.VAtom, SPEC.VArr, SPEC.VMap); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m33(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.MEntry": at = at[key] = {...v, "k": BigInt(v["k"]), "v": $0m34(v["v"])}; return top[0];
      default: throw "bend: SPEC.MapEntry has no tag " + v?.$ + " (its tags: SPEC.MEntry); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m32(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m33(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m36(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m30(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m37(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m34(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m38(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.WFix": at = at[key] = {...v, "n": nat_host(v["n"])}; return top[0];
      case "SPEC.WTagIntPos": at = at[key] = {...v, "n": nat_host(v["n"])}; return top[0];
      case "SPEC.WTagIntNeg": at = at[key] = {...v, "m": nat_host(v["m"])}; return top[0];
      case "SPEC.WTagUint": at = at[key] = {...v, "u": nat_host(v["u"])}; return top[0];
      default: throw "bend: SPEC.WireInt has no tag " + v?.$ + " (its tags: SPEC.WFix, SPEC.WTagIntPos, SPEC.WTagIntNeg, SPEC.WTagUint); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m39(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.WFix": at = at[key] = {...v, "n": BigInt(v["n"])}; return top[0];
      case "SPEC.WTagIntPos": at = at[key] = {...v, "n": BigInt(v["n"])}; return top[0];
      case "SPEC.WTagIntNeg": at = at[key] = {...v, "m": BigInt(v["m"])}; return top[0];
      case "SPEC.WTagUint": at = at[key] = {...v, "u": BigInt(v["u"])}; return top[0];
      default: throw "bend: SPEC.WireInt has no tag " + v?.$ + " (its tags: SPEC.WFix, SPEC.WTagIntPos, SPEC.WTagIntNeg, SPEC.WTagUint); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m41(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.LPos": at = at[key] = {...v, "n": nat_host(v["n"])}; return top[0];
      case "SPEC.LNeg": at = at[key] = {...v, "m": nat_host(v["m"])}; return top[0];
      case "SPEC.LBigUint": at = at[key] = {...v, "delta": nat_host(v["delta"])}; return top[0];
      default: throw "bend: SPEC.LogicalInt has no tag " + v?.$ + " (its tags: SPEC.LPos, SPEC.LNeg, SPEC.LBigUint); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m40(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m41(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m43(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.LPos": at = at[key] = {...v, "n": BigInt(v["n"])}; return top[0];
      case "SPEC.LNeg": at = at[key] = {...v, "m": BigInt(v["m"])}; return top[0];
      case "SPEC.LBigUint": at = at[key] = {...v, "delta": BigInt(v["delta"])}; return top[0];
      default: throw "bend: SPEC.LogicalInt has no tag " + v?.$ + " (its tags: SPEC.LPos, SPEC.LNeg, SPEC.LBigUint); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m42(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m43(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m44(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.FPosZero": at[key] = v; return top[0];
      case "SPEC.FNegZero": at[key] = v; return top[0];
      case "SPEC.FFinite": at = at[key] = {...v, "bits": nat_host(v["bits"])}; return top[0];
      case "SPEC.FInf": at[key] = v; return top[0];
      case "SPEC.FCanonQNaN": at[key] = v; return top[0];
      case "SPEC.FNonCanonNaN": at = at[key] = {...v, "payload": nat_host(v["payload"])}; return top[0];
      default: throw "bend: SPEC.FloatKind has no tag " + v?.$ + " (its tags: SPEC.FPosZero, SPEC.FNegZero, SPEC.FFinite, SPEC.FInf, SPEC.FCanonQNaN, SPEC.FNonCanonNaN); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m45(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.FPosZero": at[key] = v; return top[0];
      case "SPEC.FNegZero": at[key] = v; return top[0];
      case "SPEC.FFinite": at = at[key] = {...v, "bits": BigInt(v["bits"])}; return top[0];
      case "SPEC.FInf": at[key] = v; return top[0];
      case "SPEC.FCanonQNaN": at[key] = v; return top[0];
      case "SPEC.FNonCanonNaN": at = at[key] = {...v, "payload": BigInt(v["payload"])}; return top[0];
      default: throw "bend: SPEC.FloatKind has no tag " + v?.$ + " (its tags: SPEC.FPosZero, SPEC.FNegZero, SPEC.FFinite, SPEC.FInf, SPEC.FCanonQNaN, SPEC.FNonCanonNaN); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m47(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.TDesc": at = at[key] = {...v, "byte_len": nat_host(v["byte_len"]), "merkle4m": nat_host(v["merkle4m"])}; return top[0];
      default: throw "bend: SPEC.TensorDesc has no tag " + v?.$ + " (its tags: SPEC.TDesc); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m46(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m47(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m49(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.TDesc": at = at[key] = {...v, "byte_len": BigInt(v["byte_len"]), "merkle4m": BigInt(v["merkle4m"])}; return top[0];
      default: throw "bend: SPEC.TensorDesc has no tag " + v?.$ + " (its tags: SPEC.TDesc); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m48(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m49(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m50(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m49(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m51(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m47(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m54(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.BTensor": at = at[key] = {...v, "idx": nat_host(v["idx"]), "td": $0m47(v["td"])}; return top[0];
      default: throw "bend: SPEC.BoundTensor has no tag " + v?.$ + " (its tags: SPEC.BTensor); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m53(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m54(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m52(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m53(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m57(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.BTensor": at = at[key] = {...v, "idx": BigInt(v["idx"]), "td": $0m49(v["td"])}; return top[0];
      default: throw "bend: SPEC.BoundTensor has no tag " + v?.$ + " (its tags: SPEC.BTensor); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m56(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m57(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m55(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m56(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m59(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.RCid": at = at[key] = {...v, "frame_cid": BigInt(v["frame_cid"]), "bound_tensors": $0m56(v["bound_tensors"])}; return top[0];
      default: throw "bend: SPEC.ResolvedCid has no tag " + v?.$ + " (its tags: SPEC.RCid); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m58(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m59(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m61(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.RCid": at = at[key] = {...v, "frame_cid": nat_host(v["frame_cid"]), "bound_tensors": $0m53(v["bound_tensors"])}; return top[0];
      default: throw "bend: SPEC.ResolvedCid has no tag " + v?.$ + " (its tags: SPEC.RCid); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m60(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m61(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m63(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.Zone": at = at[key] = {...v, "min_k": nat_host(v["min_k"]), "max_k": nat_host(v["max_k"])}; return top[0];
      default: throw "bend: SPEC.Zone has no tag " + v?.$ + " (its tags: SPEC.Zone); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m62(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m63(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m65(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.Zone": at = at[key] = {...v, "min_k": BigInt(v["min_k"]), "max_k": BigInt(v["max_k"])}; return top[0];
      default: throw "bend: SPEC.Zone has no tag " + v?.$ + " (its tags: SPEC.Zone); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m64(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m65(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m66(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.HEmpty": at[key] = v; return top[0];
      case "SPEC.HLeaf00": at = at[key] = {...v, "payload": nat_host(v["payload"])}; return top[0];
      case "SPEC.HNode01": at = at[key] = {...v, "left": $0m66(v["left"])}; key = "right"; v = v[key]; continue;
      case "SPEC.HRoot02": at = at[key] = {...v, "f_cnt": nat_host(v["f_cnt"])}; key = "f_tree"; v = v[key]; continue;
      case "SPEC.HTensor03": at = at[key] = {...v, "byte_len": nat_host(v["byte_len"]), "m4m": nat_host(v["m4m"])}; return top[0];
      case "SPEC.HRoot04": at = at[key] = {...v, "f_cnt": nat_host(v["f_cnt"]), "f_tree": $0m66(v["f_tree"]), "t_cnt": nat_host(v["t_cnt"])}; key = "t_tree"; v = v[key]; continue;
      default: throw "bend: SPEC.Digest has no tag " + v?.$ + " (its tags: SPEC.HEmpty, SPEC.HLeaf00, SPEC.HNode01, SPEC.HRoot02, SPEC.HTensor03, SPEC.HRoot04); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m67(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.HEmpty": at[key] = v; return top[0];
      case "SPEC.HLeaf00": at = at[key] = {...v, "payload": BigInt(v["payload"])}; return top[0];
      case "SPEC.HNode01": at = at[key] = {...v, "left": $0m67(v["left"])}; key = "right"; v = v[key]; continue;
      case "SPEC.HRoot02": at = at[key] = {...v, "f_cnt": BigInt(v["f_cnt"])}; key = "f_tree"; v = v[key]; continue;
      case "SPEC.HTensor03": at = at[key] = {...v, "byte_len": BigInt(v["byte_len"]), "m4m": BigInt(v["m4m"])}; return top[0];
      case "SPEC.HRoot04": at = at[key] = {...v, "f_cnt": BigInt(v["f_cnt"]), "f_tree": $0m67(v["f_tree"]), "t_cnt": BigInt(v["t_cnt"])}; key = "t_tree"; v = v[key]; continue;
      default: throw "bend: SPEC.Digest has no tag " + v?.$ + " (its tags: SPEC.HEmpty, SPEC.HLeaf00, SPEC.HNode01, SPEC.HRoot02, SPEC.HTensor03, SPEC.HRoot04); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m68(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m66(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m69(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m67(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m71(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.WalRec": at = at[key] = {...v, "seq": nat_host(v["seq"]), "payload": nat_host(v["payload"])}; return top[0];
      default: throw "bend: SPEC.WalRec has no tag " + v?.$ + " (its tags: SPEC.WalRec); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m70(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m71(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m73(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.WalRec": at = at[key] = {...v, "seq": BigInt(v["seq"]), "payload": BigInt(v["payload"])}; return top[0];
      default: throw "bend: SPEC.WalRec has no tag " + v?.$ + " (its tags: SPEC.WalRec); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m72(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "Nil": at[key] = v; return top[0];
      case "Con": at = at[key] = {...v, "head": $0m73(v["head"])}; key = "tail"; v = v[key]; continue;
      default: throw "bend: List has no tag " + v?.$ + " (its tags: Nil, Con); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m74(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.WalOk": at = at[key] = {...v, "live": $0m0(v["live"])}; return top[0];
      case "SPEC.WalErr": at[key] = v; return top[0];
      default: throw "bend: SPEC.WalResult has no tag " + v?.$ + " (its tags: SPEC.WalOk, SPEC.WalErr); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m75(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.WalOk": at = at[key] = {...v, "live": $0m1(v["live"])}; return top[0];
      case "SPEC.WalErr": at[key] = v; return top[0];
      default: throw "bend: SPEC.WalResult has no tag " + v?.$ + " (its tags: SPEC.WalOk, SPEC.WalErr); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m76(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": nat_host(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m77(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": BigInt(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m78(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.SVPlain": at = at[key] = {...v, "tag": nat_host(v["tag"])}; return top[0];
      case "SPEC.SVBytes": at = at[key] = {...v, "raw": nat_host(v["raw"])}; return top[0];
      case "SPEC.SVFloatSpecial": at = at[key] = {...v, "code": nat_host(v["code"])}; return top[0];
      case "SPEC.SVTensor": at = at[key] = {...v, "arena": nat_host(v["arena"]), "dtype": nat_host(v["dtype"])}; return top[0];
      case "SPEC.SVMapPlain": at = at[key] = {...v, "payload": nat_host(v["payload"])}; return top[0];
      case "SPEC.SVMapReserved": at = at[key] = {...v, "key_kind": nat_host(v["key_kind"]), "payload": nat_host(v["payload"])}; return top[0];
      default: throw "bend: SPEC.SentinelVal has no tag " + v?.$ + " (its tags: SPEC.SVPlain, SPEC.SVBytes, SPEC.SVFloatSpecial, SPEC.SVTensor, SPEC.SVMapPlain, SPEC.SVMapReserved); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m79(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.SVPlain": at = at[key] = {...v, "tag": BigInt(v["tag"])}; return top[0];
      case "SPEC.SVBytes": at = at[key] = {...v, "raw": BigInt(v["raw"])}; return top[0];
      case "SPEC.SVFloatSpecial": at = at[key] = {...v, "code": BigInt(v["code"])}; return top[0];
      case "SPEC.SVTensor": at = at[key] = {...v, "arena": BigInt(v["arena"]), "dtype": BigInt(v["dtype"])}; return top[0];
      case "SPEC.SVMapPlain": at = at[key] = {...v, "payload": BigInt(v["payload"])}; return top[0];
      case "SPEC.SVMapReserved": at = at[key] = {...v, "key_kind": BigInt(v["key_kind"]), "payload": BigInt(v["payload"])}; return top[0];
      default: throw "bend: SPEC.SentinelVal has no tag " + v?.$ + " (its tags: SPEC.SVPlain, SPEC.SVBytes, SPEC.SVFloatSpecial, SPEC.SVTensor, SPEC.SVMapPlain, SPEC.SVMapReserved); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m80(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.JPlain": at = at[key] = {...v, "tag": BigInt(v["tag"])}; return top[0];
      case "SPEC.JBytesObj": at = at[key] = {...v, "raw": BigInt(v["raw"])}; return top[0];
      case "SPEC.JFloatObj": at = at[key] = {...v, "code": BigInt(v["code"])}; return top[0];
      case "SPEC.JTensorObj": at = at[key] = {...v, "arena": BigInt(v["arena"]), "dtype": BigInt(v["dtype"])}; return top[0];
      case "SPEC.JMapPlain": at = at[key] = {...v, "payload": BigInt(v["payload"])}; return top[0];
      case "SPEC.JMapWrap": at = at[key] = {...v, "key_kind": BigInt(v["key_kind"]), "payload": BigInt(v["payload"])}; return top[0];
      default: throw "bend: SPEC.JsonSentinel has no tag " + v?.$ + " (its tags: SPEC.JPlain, SPEC.JBytesObj, SPEC.JFloatObj, SPEC.JTensorObj, SPEC.JMapPlain, SPEC.JMapWrap); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m81(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "SPEC.JPlain": at = at[key] = {...v, "tag": nat_host(v["tag"])}; return top[0];
      case "SPEC.JBytesObj": at = at[key] = {...v, "raw": nat_host(v["raw"])}; return top[0];
      case "SPEC.JFloatObj": at = at[key] = {...v, "code": nat_host(v["code"])}; return top[0];
      case "SPEC.JTensorObj": at = at[key] = {...v, "arena": nat_host(v["arena"]), "dtype": nat_host(v["dtype"])}; return top[0];
      case "SPEC.JMapPlain": at = at[key] = {...v, "payload": nat_host(v["payload"])}; return top[0];
      case "SPEC.JMapWrap": at = at[key] = {...v, "key_kind": nat_host(v["key_kind"]), "payload": nat_host(v["payload"])}; return top[0];
      default: throw "bend: SPEC.JsonSentinel has no tag " + v?.$ + " (its tags: SPEC.JPlain, SPEC.JBytesObj, SPEC.JFloatObj, SPEC.JTensorObj, SPEC.JMapPlain, SPEC.JMapWrap); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

function $0m82(v) {
  const top = [v];
  for (let at = top, key = 0;;) {
    switch (v.$) {
      case "None": at[key] = v; return top[0];
      case "Some": at = at[key] = {...v, "value": $0m79(v["value"])}; return top[0];
      default: throw "bend: Maybe has no tag " + v?.$ + " (its tags: None, Some); a tag names its constructor as the"
      + " loading file sees it, which a later version will make the same"
      + " everywhere (#1105)";
    }
  }
}

const TAB_0 = [0, 0];export default {
  "SPEC.bor": run_lib((a0, a1) => { const r = (run_loop($SPEC$058bor$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "SPEC.band": run_lib((a0, a1) => { const r = (run_loop($SPEC$058band$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "SPEC.bnot": run_lib((a0) => { const r = (run_loop($SPEC$058bnot$((a0)))); (a0); return r; }, 1),
  "SPEC.implies": run_lib((a0, a1) => { const r = (run_loop($SPEC$058implies$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "SPEC.bool_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058bool_eq$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "SPEC.nat_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058nat_eq$(nat_host(a0), nat_host(a1)))); BigInt(a0); BigInt(a1); return r; }, 2),
  "SPEC.nat_le": run_lib((a0, a1) => { const r = (run_loop($SPEC$058nat_le$(nat_host(a0), nat_host(a1)))); BigInt(a0); BigInt(a1); return r; }, 2),
  "SPEC.nat_lt": run_lib((a0, a1) => { const r = (run_loop($SPEC$058nat_lt$(nat_host(a0), nat_host(a1)))); BigInt(a0); BigInt(a1); return r; }, 2),
  "SPEC.nat_add": run_lib((a0, a1) => { const r = BigInt(run_loop($SPEC$058nat_add$(nat_host(a0), nat_host(a1)))); BigInt(a0); BigInt(a1); return r; }, 2),
  "SPEC.nat_sub": run_lib((a0, a1) => { const r = BigInt(run_loop($SPEC$058nat_sub$(nat_host(a0), nat_host(a1)))); BigInt(a0); BigInt(a1); return r; }, 2),
  "SPEC.nat_min": run_lib((a0, a1) => { const r = BigInt(run_loop($SPEC$058nat_min$(nat_host(a0), nat_host(a1)))); BigInt(a0); BigInt(a1); return r; }, 2),
  "SPEC.nat_max": run_lib((a0, a1) => { const r = BigInt(run_loop($SPEC$058nat_max$(nat_host(a0), nat_host(a1)))); BigInt(a0); BigInt(a1); return r; }, 2),
  "SPEC.is_nonempty_nat": run_lib((a0) => { const r = (run_loop($SPEC$058is_nonempty_nat$($0m0(a0)))); $0m1(a0); return r; }, 1),
  "SPEC.append_nat": run_lib((a0, a1) => { const r = $0m1(run_loop($SPEC$058append_nat$($0m0(a0), $0m0(a1)))); $0m1(a0); $0m1(a1); return r; }, 2),
  "SPEC.nat_list_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058nat_list_eq$($0m0(a0), $0m0(a1)))); $0m1(a0); $0m1(a1); return r; }, 2),
  "SPEC.nat_mem": run_lib((a0, a1) => { const r = (run_loop($SPEC$058nat_mem$($0m0(a0), nat_host(a1)))); $0m1(a0); BigInt(a1); return r; }, 2),
  "SPEC.nat_count_step": run_lib((a0, a1) => { const r = BigInt(run_loop($SPEC$058nat_count_step$((a0), nat_host(a1)))); (a0); BigInt(a1); return r; }, 2),
  "SPEC.nat_count": run_lib((a0, a1) => { const r = BigInt(run_loop($SPEC$058nat_count$($0m0(a0), nat_host(a1)))); $0m1(a0); BigInt(a1); return r; }, 2),
  "SPEC.append_lg": run_lib((a0, a1) => { const r = $0m5(run_loop($SPEC$058append_lg$($0m2(a0), $0m2(a1)))); $0m5(a0); $0m5(a1); return r; }, 2),
  "SPEC.append_toks": run_lib((a0, a1) => { const r = $0m10(run_loop($SPEC$058append_toks$($0m8(a0), $0m8(a1)))); $0m10(a0); $0m10(a1); return r; }, 2),
  "SPEC.append_ops": run_lib((a0, a1) => { const r = $0m14(run_loop($SPEC$058append_ops$($0m12(a0), $0m12(a1)))); $0m14(a0); $0m14(a1); return r; }, 2),
  "SPEC.append_sym": run_lib((a0, a1) => { const r = (run_loop($SPEC$058append_sym$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "SPEC.append_ivf": run_lib((a0, a1) => { const r = $0m18(run_loop($SPEC$058append_ivf$($0m16(a0), $0m16(a1)))); $0m18(a0); $0m18(a1); return r; }, 2),
  "SPEC.spec_tainted": run_lib((a0) => { const r = (run_loop($SPEC$058spec_tainted$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "SPEC.spec_auth_clean_bits": run_lib((a0) => { const r = BigInt(run_loop($SPEC$058spec_auth_clean_bits$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "SPEC.spec_auth_ext_bit": run_lib((a0) => { const r = (run_loop($SPEC$058spec_auth_ext_bit$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "SPEC.spec_auth_tainted_bit": run_lib((a0) => { const r = (run_loop($SPEC$058spec_auth_tainted_bit$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "SPEC.spec_set_tainted": run_lib((a0) => { const r = $0m7(run_loop($SPEC$058spec_set_tainted$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "SPEC.spec_any_tainted": run_lib((a0) => { const r = (run_loop($SPEC$058spec_any_tainted$($0m20(a0)))); $0m21(a0); return r; }, 1),
  "SPEC.spec_ledger_has_cid": run_lib((a0, a1) => { const r = (run_loop($SPEC$058spec_ledger_has_cid$($0m2(a0), nat_host(a1)))); $0m5(a0); BigInt(a1); return r; }, 2),
  "SPEC.spec_select_lookup": run_lib((a0, a1, a2) => { const r = $0m23(run_loop($SPEC$058spec_select_lookup$((a0), $0m4(a1), $0m22(a2)))); (a0); $0m7(a1); $0m23(a2); return r; }, 3),
  "SPEC.spec_ledger_lookup": run_lib((a0, a1) => { const r = $0m23(run_loop($SPEC$058spec_ledger_lookup$($0m2(a0), nat_host(a1)))); $0m5(a0); BigInt(a1); return r; }, 2),
  "SPEC.spec_opt_tainted": run_lib((a0) => { const r = (run_loop($SPEC$058spec_opt_tainted$($0m22(a0)))); $0m23(a0); return r; }, 1),
  "SPEC.spec_existing_tainted": run_lib((a0) => { const r = (run_loop($SPEC$058spec_existing_tainted$($0m22(a0)))); $0m23(a0); return r; }, 1),
  "SPEC.spec_parents_tainted": run_lib((a0, a1) => { const r = (run_loop($SPEC$058spec_parents_tainted$($0m0(a0), $0m2(a1)))); $0m1(a0); $0m5(a1); return r; }, 2),
  "SPEC.spec_is_privileged": run_lib((a0) => { const r = (run_loop($SPEC$058spec_is_privileged$((a0)))); (a0); return r; }, 1),
  "SPEC.spec_action_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058spec_action_eq$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "SPEC.spec_tok_valid": run_lib((a0, a1, a2, a3) => { const r = (run_loop($SPEC$058spec_tok_valid$($0m9(a0), nat_host(a1), (a2), nat_host(a3)))); $0m11(a0); BigInt(a1); (a2); BigInt(a3); return r; }, 4),
  "SPEC.spec_has_valid_tok": run_lib((a0, a1, a2, a3) => { const r = (run_loop($SPEC$058spec_has_valid_tok$($0m8(a0), nat_host(a1), (a2), nat_host(a3)))); $0m10(a0); BigInt(a1); (a2); BigInt(a3); return r; }, 4),
  "SPEC.spec_arg_ok_branch": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($SPEC$058spec_arg_ok_branch$((a0), nat_host(a1), (a2), $0m8(a3), (a4), nat_host(a5)))); (a0); BigInt(a1); (a2); $0m10(a3); (a4); BigInt(a5); return r; }, 6),
  "SPEC.spec_arg_ok": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($SPEC$058spec_arg_ok$(nat_host(a0), $0m2(a1), (a2), $0m8(a3), (a4), nat_host(a5)))); BigInt(a0); $0m5(a1); (a2); $0m10(a3); (a4); BigInt(a5); return r; }, 6),
  "SPEC.spec_all_args_ok": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($SPEC$058spec_all_args_ok$($0m0(a0), $0m2(a1), (a2), $0m8(a3), (a4), nat_host(a5)))); $0m1(a0); $0m5(a1); (a2); $0m10(a3); (a4); BigInt(a5); return r; }, 6),
  "SPEC.spec_valid_header_meta": run_lib((a0, a1, a2, a3) => { const r = (run_loop($SPEC$058spec_valid_header_meta$(nat_host(a0), nat_host(a1), nat_host(a2), nat_host(a3)))); BigInt(a0); BigInt(a1); BigInt(a2); BigInt(a3); return r; }, 4),
  "SPEC.spec_gate": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($SPEC$058spec_gate$($0m2(a0), (a1), $0m0(a2), $0m8(a3), (a4), nat_host(a5)))); $0m5(a0); (a1); $0m1(a2); $0m10(a3); (a4); BigInt(a5); return r; }, 6),
  "SPEC.spec_action_to_code": run_lib((a0) => { const r = BigInt(run_loop($SPEC$058spec_action_to_code$((a0)))); (a0); return r; }, 1),
  "SPEC.spec_classify_ro_branch": run_lib((a0) => { const r = (run_loop($SPEC$058spec_classify_ro_branch$((a0)))); (a0); return r; }, 1),
  "SPEC.spec_classify_mcp_tool": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($SPEC$058spec_classify_mcp_tool$((a0), (a1), (a2), (a3), (a4), (a5)))); (a0); (a1); (a2); (a3); (a4); (a5); return r; }, 6),
  "SPEC.sym_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058sym_eq$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "SPEC.sym_list_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058sym_list_eq$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "SPEC.strip_hidden": run_lib((a0) => { const r = (run_loop($SPEC$058strip_hidden$((a0)))); (a0); return r; }, 1),
  "SPEC.strip_esc": run_lib((a0) => { const r = (run_loop($SPEC$058strip_esc$((a0)))); (a0); return r; }, 1),
  "SPEC.sym_subseq_branch": run_lib((a0, a1, a2) => { const r = (run_loop($SPEC$058sym_subseq_branch$((a0), (a1), (a2)))); (a0); (a1); (a2); return r; }, 3),
  "SPEC.sym_subseq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058sym_subseq$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "SPEC.has_forbidden_step": run_lib((a0, a1, a2, a3) => { const r = (run_loop($SPEC$058has_forbidden_step$((a0), (a1), (a2), (a3)))); (a0); (a1); (a2); (a3); return r; }, 4),
  "SPEC.has_forbidden": run_lib((a0) => { const r = (run_loop($SPEC$058has_forbidden$((a0)))); (a0); return r; }, 1),
  "SPEC.take_sym": run_lib((a0, a1) => { const r = (run_loop($SPEC$058take_sym$(nat_host(a0), (a1)))); BigInt(a0); (a1); return r; }, 2),
  "SPEC.cell_tag_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058cell_tag_eq$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "SPEC.cell_tag_has_forbidden": run_lib((a0) => { const r = (run_loop($SPEC$058cell_tag_has_forbidden$((a0)))); (a0); return r; }, 1),
  "SPEC.cell_tag_content": run_lib((a0) => { const r = (run_loop($SPEC$058cell_tag_content$((a0)))); (a0); return r; }, 1),
  "SPEC.append_path": run_lib((a0, a1) => { const r = $0m26(run_loop($SPEC$058append_path$($0m24(a0), $0m24(a1)))); $0m26(a0); $0m26(a1); return r; }, 2),
  "SPEC.append_map": run_lib((a0, a1) => { const r = $0m32(run_loop($SPEC$058append_map$($0m28(a0), $0m28(a1)))); $0m32(a0); $0m32(a1); return r; }, 2),
  "SPEC.append_val": run_lib((a0, a1) => { const r = $0m35(run_loop($SPEC$058append_val$($0m31(a0), $0m31(a1)))); $0m35(a0); $0m35(a1); return r; }, 2),
  "SPEC.list_len_val": run_lib((a0) => { const r = BigInt(run_loop($SPEC$058list_len_val$($0m31(a0)))); $0m35(a0); return r; }, 1),
  "SPEC.spec_map_has_key": run_lib((a0, a1) => { const r = (run_loop($SPEC$058spec_map_has_key$($0m28(a0), nat_host(a1)))); $0m32(a0); BigInt(a1); return r; }, 2),
  "SPEC.spec_select_val": run_lib((a0, a1, a2) => { const r = $0m37(run_loop($SPEC$058spec_select_val$((a0), $0m30(a1), $0m36(a2)))); (a0); $0m34(a1); $0m37(a2); return r; }, 3),
  "SPEC.spec_map_find_val": run_lib((a0, a1) => { const r = $0m37(run_loop($SPEC$058spec_map_find_val$($0m28(a0), nat_host(a1)))); $0m32(a0); BigInt(a1); return r; }, 2),
  "SPEC.spec_list_nth_val": run_lib((a0, a1) => { const r = $0m37(run_loop($SPEC$058spec_list_nth_val$($0m31(a0), nat_host(a1)))); $0m35(a0); BigInt(a1); return r; }, 2),
  "SPEC.spec_extract_step": run_lib((a0, a1) => { const r = $0m37(run_loop($SPEC$058spec_extract_step$($0m30(a0), $0m25(a1)))); $0m34(a0); $0m27(a1); return r; }, 2),
  "SPEC.spec_extract_opt_step": run_lib((a0, a1) => { const r = $0m37(run_loop($SPEC$058spec_extract_opt_step$($0m36(a0), $0m25(a1)))); $0m37(a0); $0m27(a1); return r; }, 2),
  "SPEC.spec_extract_field_opt": run_lib((a0, a1) => { const r = $0m37(run_loop($SPEC$058spec_extract_field_opt$($0m24(a0), $0m36(a1)))); $0m26(a0); $0m37(a1); return r; }, 2),
  "SPEC.spec_extract_field": run_lib((a0, a1) => { const r = $0m37(run_loop($SPEC$058spec_extract_field$($0m30(a0), $0m24(a1)))); $0m34(a0); $0m26(a1); return r; }, 2),
  "SPEC.spec_maybe_val_is_atom": run_lib((a0, a1) => { const r = (run_loop($SPEC$058spec_maybe_val_is_atom$($0m36(a0), nat_host(a1)))); $0m37(a0); BigInt(a1); return r; }, 2),
  "SPEC.wire_int_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058wire_int_eq$($0m38(a0), $0m38(a1)))); $0m39(a0); $0m39(a1); return r; }, 2),
  "SPEC.spec_valid_wire": run_lib((a0, a1, a2) => { const r = (run_loop($SPEC$058spec_valid_wire$(nat_host(a0), nat_host(a1), $0m38(a2)))); BigInt(a0); BigInt(a1); $0m39(a2); return r; }, 3),
  "SPEC.spec_is_some_int": run_lib((a0) => { const r = (run_loop($SPEC$058spec_is_some_int$($0m40(a0)))); $0m42(a0); return r; }, 1),
  "SPEC.spec_canonicalize_f64": run_lib((a0) => { const r = $0m45(run_loop($SPEC$058spec_canonicalize_f64$($0m44(a0)))); $0m45(a0); return r; }, 1),
  "SPEC.spec_verify_canon_f64": run_lib((a0) => { const r = (run_loop($SPEC$058spec_verify_canon_f64$($0m44(a0)))); $0m45(a0); return r; }, 1),
  "SPEC.append_tdesc": run_lib((a0, a1) => { const r = $0m48(run_loop($SPEC$058append_tdesc$($0m46(a0), $0m46(a1)))); $0m48(a0); $0m48(a1); return r; }, 2),
  "SPEC.list_len_tdesc": run_lib((a0) => { const r = BigInt(run_loop($SPEC$058list_len_tdesc$($0m46(a0)))); $0m48(a0); return r; }, 1),
  "SPEC.spec_lookup_tensor": run_lib((a0, a1) => { const r = $0m50(run_loop($SPEC$058spec_lookup_tensor$($0m46(a0), nat_host(a1)))); $0m48(a0); BigInt(a1); return r; }, 2),
  "SPEC.spec_cons_resolved": run_lib((a0, a1, a2) => { const r = $0m55(run_loop($SPEC$058spec_cons_resolved$(nat_host(a0), $0m51(a1), $0m52(a2)))); BigInt(a0); $0m50(a1); $0m55(a2); return r; }, 3),
  "SPEC.spec_resolve_tensor_refs": run_lib((a0, a1) => { const r = $0m55(run_loop($SPEC$058spec_resolve_tensor_refs$($0m0(a0), $0m46(a1)))); $0m1(a0); $0m48(a1); return r; }, 2),
  "SPEC.spec_wrap_rcid": run_lib((a0, a1) => { const r = $0m58(run_loop($SPEC$058spec_wrap_rcid$(nat_host(a0), $0m52(a1)))); BigInt(a0); $0m55(a1); return r; }, 2),
  "SPEC.spec_resolved_frame_cid": run_lib((a0, a1, a2) => { const r = $0m58(run_loop($SPEC$058spec_resolved_frame_cid$(nat_host(a0), $0m0(a1), $0m46(a2)))); BigInt(a0); $0m1(a1); $0m48(a2); return r; }, 3),
  "SPEC.rcid_is_some": run_lib((a0) => { const r = (run_loop($SPEC$058rcid_is_some$($0m60(a0)))); $0m58(a0); return r; }, 1),
  "SPEC.spec_strictly_asc_from": run_lib((a0, a1, a2) => { const r = (run_loop($SPEC$058spec_strictly_asc_from$($0m0(a0), nat_host(a1), nat_host(a2)))); $0m1(a0); BigInt(a1); BigInt(a2); return r; }, 3),
  "SPEC.spec_all_lt_in": run_lib((a0, a1) => { const r = (run_loop($SPEC$058spec_all_lt_in$(nat_host(a0), $0m0(a1)))); BigInt(a0); $0m1(a1); return r; }, 2),
  "SPEC.fkind_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058fkind_eq$($0m44(a0), $0m44(a1)))); $0m45(a0); $0m45(a1); return r; }, 2),
  "SPEC.rcid_list_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058rcid_list_eq$($0m53(a0), $0m53(a1)))); $0m56(a0); $0m56(a1); return r; }, 2),
  "SPEC.rcid_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058rcid_eq$($0m60(a0), $0m60(a1)))); $0m58(a0); $0m58(a1); return r; }, 2),
  "SPEC.spec_in_range": run_lib((a0, a1, a2) => { const r = (run_loop($SPEC$058spec_in_range$(nat_host(a0), nat_host(a1), nat_host(a2)))); BigInt(a0); BigInt(a1); BigInt(a2); return r; }, 3),
  "SPEC.spec_list_has_in_range": run_lib((a0, a1, a2) => { const r = (run_loop($SPEC$058spec_list_has_in_range$($0m0(a0), nat_host(a1), nat_host(a2)))); $0m1(a0); BigInt(a1); BigInt(a2); return r; }, 3),
  "SPEC.spec_page_has_in_range": run_lib((a0, a1, a2, a3) => { const r = (run_loop($SPEC$058spec_page_has_in_range$(nat_host(a0), $0m0(a1), nat_host(a2), nat_host(a3)))); BigInt(a0); $0m1(a1); BigInt(a2); BigInt(a3); return r; }, 4),
  "SPEC.spec_zones_disjoint_from": run_lib((a0, a1) => { const r = (run_loop($SPEC$058spec_zones_disjoint_from$($0m62(a0), nat_host(a1)))); $0m64(a0); BigInt(a1); return r; }, 2),
  "SPEC.spec_push_if": run_lib((a0, a1, a2) => { const r = $0m1(run_loop($SPEC$058spec_push_if$((a0), nat_host(a1), $0m0(a2)))); (a0); BigInt(a1); $0m1(a2); return r; }, 3),
  "SPEC.spec_filter_zones_at": run_lib((a0, a1, a2, a3) => { const r = $0m1(run_loop($SPEC$058spec_filter_zones_at$($0m62(a0), nat_host(a1), nat_host(a2), nat_host(a3)))); $0m64(a0); BigInt(a1); BigInt(a2); BigInt(a3); return r; }, 4),
  "SPEC.spec_digest_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058spec_digest_eq$($0m66(a0), $0m66(a1)))); $0m67(a0); $0m67(a1); return r; }, 2),
  "SPEC.append_dig": run_lib((a0, a1) => { const r = $0m69(run_loop($SPEC$058append_dig$($0m68(a0), $0m68(a1)))); $0m69(a0); $0m69(a1); return r; }, 2),
  "SPEC.list_len_dig": run_lib((a0) => { const r = BigInt(run_loop($SPEC$058list_len_dig$($0m68(a0)))); $0m69(a0); return r; }, 1),
  "SPEC.flatten_leaves": run_lib((a0) => { const r = $0m69(run_loop($SPEC$058flatten_leaves$($0m66(a0)))); $0m67(a0); return r; }, 1),
  "SPEC.flat_map_leaves": run_lib((a0) => { const r = $0m69(run_loop($SPEC$058flat_map_leaves$($0m68(a0)))); $0m69(a0); return r; }, 1),
  "SPEC.spec_wal_valid_prefix": run_lib((a0, a1, a2) => { const r = $0m72(run_loop($SPEC$058spec_wal_valid_prefix$($0m0(a0), nat_host(a1), $0m70(a2)))); $0m1(a0); BigInt(a1); $0m72(a2); return r; }, 3),
  "SPEC.spec_wal_prepend": run_lib((a0, a1) => { const r = $0m75(run_loop($SPEC$058spec_wal_prepend$(nat_host(a0), $0m74(a1)))); BigInt(a0); $0m75(a1); return r; }, 2),
  "SPEC.spec_wal_seq_branch": run_lib((a0, a1, a2) => { const r = $0m75(run_loop($SPEC$058spec_wal_seq_branch$((a0), nat_host(a1), $0m74(a2)))); (a0); BigInt(a1); $0m75(a2); return r; }, 3),
  "SPEC.spec_wal_torn_branch": run_lib((a0) => { const r = $0m75(run_loop($SPEC$058spec_wal_torn_branch$((a0)))); (a0); return r; }, 1),
  "SPEC.spec_wal_is_err": run_lib((a0) => { const r = (run_loop($SPEC$058spec_wal_is_err$($0m74(a0)))); $0m75(a0); return r; }, 1),
  "SPEC.spec_wal_recover_mode": run_lib((a0, a1, a2) => { const r = $0m75(run_loop($SPEC$058spec_wal_recover_mode$($0m70(a0), nat_host(a1), (a2)))); $0m72(a0); BigInt(a1); (a2); return r; }, 3),
  "SPEC.spec_sp_runtime": run_lib((a0, a1) => { const r = (run_loop($SPEC$058spec_sp_runtime$($0m76(a0), $0m76(a1)))); $0m77(a0); $0m77(a1); return r; }, 2),
  "SPEC.ivf_make_seq_recs": run_lib((a0, a1) => { const r = $0m18(run_loop($SPEC$058ivf_make_seq_recs$($0m0(a0), nat_host(a1)))); $0m1(a0); BigInt(a1); return r; }, 2),
  "SPEC.list_len_nat": run_lib((a0) => { const r = BigInt(run_loop($SPEC$058list_len_nat$($0m0(a0)))); $0m1(a0); return r; }, 1),
  "SPEC.sp_err_eq": run_lib((a0, a1) => { const r = (run_loop($SPEC$058sp_err_eq$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "is_tainted": run_lib((a0) => { const r = (run_loop($is_tainted$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "auth_clean_bits": run_lib((a0) => { const r = BigInt(run_loop($auth_clean_bits$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "auth_ext_bit": run_lib((a0) => { const r = (run_loop($auth_ext_bit$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "set_tainted": run_lib((a0) => { const r = $0m7(run_loop($set_tainted$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "prop_apply": run_lib((a0, a1) => { const r = $0m7(run_loop($prop_apply$((a0), $0m4(a1)))); (a0); $0m7(a1); return r; }, 2),
  "any_tainted": run_lib((a0) => { const r = (run_loop($any_tainted$($0m20(a0)))); $0m21(a0); return r; }, 1),
  "propagate": run_lib((a0, a1) => { const r = $0m7(run_loop($propagate$($0m4(a0), $0m20(a1)))); $0m7(a0); $0m21(a1); return r; }, 2),
  "derive_chain": run_lib((a0, a1) => { const r = $0m7(run_loop($derive_chain$($0m20(a0), $0m4(a1)))); $0m21(a0); $0m7(a1); return r; }, 2),
  "select_lookup": run_lib((a0, a1, a2) => { const r = $0m23(run_loop($select_lookup$((a0), $0m4(a1), $0m22(a2)))); (a0); $0m7(a1); $0m23(a2); return r; }, 3),
  "ledger_lookup": run_lib((a0, a1) => { const r = $0m23(run_loop($ledger_lookup$($0m2(a0), nat_host(a1)))); $0m5(a0); BigInt(a1); return r; }, 2),
  "opt_auth_tainted": run_lib((a0) => { const r = (run_loop($opt_auth_tainted$($0m22(a0)))); $0m23(a0); return r; }, 1),
  "existing_tainted": run_lib((a0) => { const r = (run_loop($existing_tainted$($0m22(a0)))); $0m23(a0); return r; }, 1),
  "parents_tainted": run_lib((a0, a1) => { const r = (run_loop($parents_tainted$($0m0(a0), $0m2(a1)))); $0m1(a0); $0m5(a1); return r; }, 2),
  "ledger_record": run_lib((a0, a1, a2, a3) => { const r = $0m7(run_loop($ledger_record$($0m2(a0), nat_host(a1), $0m4(a2), $0m0(a3)))); $0m5(a0); BigInt(a1); $0m7(a2); $0m1(a3); return r; }, 4),
  "is_privileged": run_lib((a0) => { const r = (run_loop($is_privileged$((a0)))); (a0); return r; }, 1),
  "action_eq": run_lib((a0, a1) => { const r = (run_loop($action_eq$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "token_matches": run_lib((a0, a1, a2, a3) => { const r = (run_loop($token_matches$($0m9(a0), nat_host(a1), (a2), nat_host(a3)))); $0m11(a0); BigInt(a1); (a2); BigInt(a3); return r; }, 4),
  "has_valid_token": run_lib((a0, a1, a2, a3) => { const r = (run_loop($has_valid_token$($0m8(a0), nat_host(a1), (a2), nat_host(a3)))); $0m10(a0); BigInt(a1); (a2); BigInt(a3); return r; }, 4),
  "arg_auth_branch": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($arg_auth_branch$((a0), nat_host(a1), (a2), $0m8(a3), (a4), nat_host(a5)))); (a0); BigInt(a1); (a2); $0m10(a3); (a4); BigInt(a5); return r; }, 6),
  "arg_authorized": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($arg_authorized$(nat_host(a0), $0m2(a1), (a2), $0m8(a3), (a4), nat_host(a5)))); BigInt(a0); $0m5(a1); (a2); $0m10(a3); (a4); BigInt(a5); return r; }, 6),
  "all_args_authorized": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($all_args_authorized$($0m0(a0), $0m2(a1), (a2), $0m8(a3), (a4), nat_host(a5)))); $0m1(a0); $0m5(a1); (a2); $0m10(a3); (a4); BigInt(a5); return r; }, 6),
  "check_priv_args": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($check_priv_args$($0m0(a0), $0m2(a1), (a2), $0m8(a3), (a4), nat_host(a5)))); $0m1(a0); $0m5(a1); (a2); $0m10(a3); (a4); BigInt(a5); return r; }, 6),
  "check_gate_priv": run_lib((a0, a1, a2, a3, a4, a5, a6) => { const r = (run_loop($check_gate_priv$((a0), $0m2(a1), (a2), $0m0(a3), $0m8(a4), (a5), nat_host(a6)))); (a0); $0m5(a1); (a2); $0m1(a3); $0m10(a4); (a5); BigInt(a6); return r; }, 7),
  "check_gate_signed_pk": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($check_gate_signed_pk$($0m2(a0), (a1), $0m0(a2), $0m8(a3), (a4), nat_host(a5)))); $0m5(a0); (a1); $0m1(a2); $0m10(a3); (a4); BigInt(a5); return r; }, 6),
  "check_gate_signed": run_lib((a0, a1, a2, a3, a4) => { const r = (run_loop($check_gate_signed$($0m2(a0), (a1), $0m0(a2), $0m8(a3), nat_host(a4)))); $0m5(a0); (a1); $0m1(a2); $0m10(a3); BigInt(a4); return r; }, 5),
  "is_valid_header_meta": run_lib((a0, a1, a2, a3) => { const r = (run_loop($is_valid_header_meta$(nat_host(a0), nat_host(a1), nat_host(a2), nat_host(a3)))); BigInt(a0); BigInt(a1); BigInt(a2); BigInt(a3); return r; }, 4),
  "action_to_code": run_lib((a0) => { const r = BigInt(run_loop($action_to_code$((a0)))); (a0); return r; }, 1),
  "action_from_code": run_lib((a0) => { const r = (run_loop($action_from_code$(nat_host(a0)))); BigInt(a0); return r; }, 1),
  "classify_ro_branch": run_lib((a0) => { const r = (run_loop($classify_ro_branch$((a0)))); (a0); return r; }, 1),
  "classify_mcp_tool": run_lib((a0, a1, a2, a3, a4, a5) => { const r = (run_loop($classify_mcp_tool$((a0), (a1), (a2), (a3), (a4), (a5)))); (a0); (a1); (a2); (a3); (a4); (a5); return r; }, 6),
  "sanitize_step": run_lib((a0, a1, a2, a3) => { const r = (run_loop($sanitize_step$((a0), (a1), (a2), (a3)))); (a0); (a1); (a2); (a3); return r; }, 4),
  "sanitize_fences": run_lib((a0) => { const r = (run_loop($sanitize_fences$((a0)))); (a0); return r; }, 1),
  "render_r2_field": run_lib((a0) => { const r = (run_loop($render_r2_field$((a0)))); (a0); return r; }, 1),
  "r2_compact_mode": run_lib((a0) => { const r = (run_loop($r2_compact_mode$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "virtual_atlas_mode": run_lib((a0) => { const r = (run_loop($virtual_atlas_mode$($0m4(a0)))); $0m7(a0); return r; }, 1),
  "is_null_or_missing_str": run_lib((a0) => { const r = (run_loop($is_null_or_missing_str$((a0)))); (a0); return r; }, 1),
  "encode_nonempty_cell": run_lib((a0, a1) => { const r = (run_loop($encode_nonempty_cell$((a0), (a1)))); (a0); (a1); return r; }, 2),
  "encode_cleaned_str": run_lib((a0) => { const r = (run_loop($encode_cleaned_str$((a0)))); (a0); return r; }, 1),
  "encode_table_cell": run_lib((a0) => { const r = (run_loop($encode_table_cell$((a0)))); (a0); return r; }, 1),
  "is_valid_lens_tier": run_lib((a0) => { const r = (run_loop($is_valid_lens_tier$(nat_host(a0)))); BigInt(a0); return r; }, 1),
  "select_val": run_lib((a0, a1, a2) => { const r = $0m37(run_loop($select_val$((a0), $0m30(a1), $0m36(a2)))); (a0); $0m34(a1); $0m37(a2); return r; }, 3),
  "map_find_val": run_lib((a0, a1) => { const r = $0m37(run_loop($map_find_val$($0m28(a0), nat_host(a1)))); $0m32(a0); BigInt(a1); return r; }, 2),
  "list_nth_val": run_lib((a0, a1) => { const r = $0m37(run_loop($list_nth_val$($0m31(a0), nat_host(a1)))); $0m35(a0); BigInt(a1); return r; }, 2),
  "extract_step": run_lib((a0, a1) => { const r = $0m37(run_loop($extract_step$($0m30(a0), $0m25(a1)))); $0m34(a0); $0m27(a1); return r; }, 2),
  "extract_opt_step": run_lib((a0, a1) => { const r = $0m37(run_loop($extract_opt_step$($0m36(a0), $0m25(a1)))); $0m37(a0); $0m27(a1); return r; }, 2),
  "extract_field_opt": run_lib((a0, a1) => { const r = $0m37(run_loop($extract_field_opt$($0m24(a0), $0m36(a1)))); $0m26(a0); $0m37(a1); return r; }, 2),
  "extract_field": run_lib((a0, a1) => { const r = $0m37(run_loop($extract_field$($0m30(a0), $0m24(a1)))); $0m34(a0); $0m26(a1); return r; }, 2),
  "encode_pos_branch": run_lib((a0, a1) => { const r = $0m39(run_loop($encode_pos_branch$((a0), nat_host(a1)))); (a0); BigInt(a1); return r; }, 2),
  "encode_canon_int": run_lib((a0, a1, a2) => { const r = $0m39(run_loop($encode_canon_int$(nat_host(a0), nat_host(a1), $0m41(a2)))); BigInt(a0); BigInt(a1); $0m43(a2); return r; }, 3),
  "decode_fix_branch": run_lib((a0, a1) => { const r = $0m42(run_loop($decode_fix_branch$((a0), nat_host(a1)))); (a0); BigInt(a1); return r; }, 2),
  "decode_pos_branch": run_lib((a0, a1) => { const r = $0m42(run_loop($decode_pos_branch$((a0), nat_host(a1)))); (a0); BigInt(a1); return r; }, 2),
  "decode_uint_branch": run_lib((a0, a1, a2) => { const r = $0m42(run_loop($decode_uint_branch$((a0), nat_host(a1), nat_host(a2)))); (a0); BigInt(a1); BigInt(a2); return r; }, 3),
  "decode_canon_int": run_lib((a0, a1, a2) => { const r = $0m42(run_loop($decode_canon_int$(nat_host(a0), nat_host(a1), $0m38(a2)))); BigInt(a0); BigInt(a1); $0m39(a2); return r; }, 3),
  "verify_canon_int_zero_alloc": run_lib((a0, a1, a2) => { const r = (run_loop($verify_canon_int_zero_alloc$(nat_host(a0), nat_host(a1), $0m38(a2)))); BigInt(a0); BigInt(a1); $0m39(a2); return r; }, 3),
  "is_some_int": run_lib((a0) => { const r = (run_loop($is_some_int$($0m40(a0)))); $0m42(a0); return r; }, 1),
  "canonicalize_f64": run_lib((a0) => { const r = $0m45(run_loop($canonicalize_f64$($0m44(a0)))); $0m45(a0); return r; }, 1),
  "verify_canon_f64": run_lib((a0) => { const r = (run_loop($verify_canon_f64$($0m44(a0)))); $0m45(a0); return r; }, 1),
  "verify_map_keys_from": run_lib((a0, a1, a2) => { const r = (run_loop($verify_map_keys_from$($0m0(a0), nat_host(a1), nat_host(a2)))); $0m1(a0); BigInt(a1); BigInt(a2); return r; }, 3),
  "verify_map_keys": run_lib((a0, a1) => { const r = (run_loop($verify_map_keys$(nat_host(a0), $0m0(a1)))); BigInt(a0); $0m1(a1); return r; }, 2),
  "list_contains_nat": run_lib((a0, a1) => { const r = (run_loop($list_contains_nat$($0m0(a0), nat_host(a1)))); $0m1(a0); BigInt(a1); return r; }, 2),
  "all_dict_keys_used": run_lib((a0, a1) => { const r = (run_loop($all_dict_keys_used$(nat_host(a0), $0m0(a1)))); BigInt(a0); $0m1(a1); return r; }, 2),
  "emit_sentinel_json": run_lib((a0) => { const r = $0m80(run_loop($emit_sentinel_json$($0m78(a0)))); $0m79(a0); return r; }, 1),
  "parse_sentinel_json": run_lib((a0) => { const r = $0m82(run_loop($parse_sentinel_json$($0m81(a0)))); $0m80(a0); return r; }, 1),
  "lookup_tensor": run_lib((a0, a1) => { const r = $0m50(run_loop($lookup_tensor$($0m46(a0), nat_host(a1)))); $0m48(a0); BigInt(a1); return r; }, 2),
  "cons_resolved": run_lib((a0, a1, a2) => { const r = $0m55(run_loop($cons_resolved$(nat_host(a0), $0m51(a1), $0m52(a2)))); BigInt(a0); $0m50(a1); $0m55(a2); return r; }, 3),
  "resolve_tensor_refs": run_lib((a0, a1) => { const r = $0m55(run_loop($resolve_tensor_refs$($0m0(a0), $0m46(a1)))); $0m1(a0); $0m48(a1); return r; }, 2),
  "wrap_rcid": run_lib((a0, a1) => { const r = $0m58(run_loop($wrap_rcid$(nat_host(a0), $0m52(a1)))); BigInt(a0); $0m55(a1); return r; }, 2),
  "resolved_frame_cid": run_lib((a0, a1, a2) => { const r = $0m58(run_loop($resolved_frame_cid$(nat_host(a0), $0m0(a1), $0m46(a2)))); BigInt(a0); $0m1(a1); $0m48(a2); return r; }, 3),
  "zone_extend": run_lib((a0, a1) => { const r = $0m65(run_loop($zone_extend$($0m63(a0), nat_host(a1)))); $0m65(a0); BigInt(a1); return r; }, 2),
  "build_zone_loop": run_lib((a0, a1) => { const r = $0m65(run_loop($build_zone_loop$($0m0(a0), $0m63(a1)))); $0m1(a0); $0m65(a1); return r; }, 2),
  "build_zone": run_lib((a0, a1) => { const r = $0m65(run_loop($build_zone$(nat_host(a0), $0m0(a1)))); BigInt(a0); $0m1(a1); return r; }, 2),
  "zone_overlaps": run_lib((a0, a1, a2) => { const r = (run_loop($zone_overlaps$($0m63(a0), nat_host(a1), nat_host(a2)))); $0m65(a0); BigInt(a1); BigInt(a2); return r; }, 3),
  "take_gt_branch": run_lib((a0, a1, a2) => { const r = $0m1(run_loop($take_gt_branch$((a0), nat_host(a1), $0m0(a2)))); (a0); BigInt(a1); $0m1(a2); return r; }, 3),
  "take_until_gt_hi": run_lib((a0, a1, a2) => { const r = $0m1(run_loop($take_until_gt_hi$($0m62(a0), nat_host(a1), nat_host(a2)))); $0m64(a0); BigInt(a1); BigInt(a2); return r; }, 3),
  "qkr_branch": run_lib((a0, a1, a2) => { const r = $0m1(run_loop($qkr_branch$((a0), $0m0(a1), $0m0(a2)))); (a0); $0m1(a1); $0m1(a2); return r; }, 3),
  "query_key_range_at": run_lib((a0, a1, a2, a3) => { const r = $0m1(run_loop($query_key_range_at$($0m62(a0), nat_host(a1), nat_host(a2), nat_host(a3)))); $0m64(a0); BigInt(a1); BigInt(a2); BigInt(a3); return r; }, 4),
  "qkr_le_branch": run_lib((a0, a1) => { const r = $0m1(run_loop($qkr_le_branch$((a0), $0m0(a1)))); (a0); $0m1(a1); return r; }, 2),
  "query_key_range_pages": run_lib((a0, a1, a2) => { const r = $0m1(run_loop($query_key_range_pages$($0m62(a0), nat_host(a1), nat_host(a2)))); $0m64(a0); BigInt(a1); BigInt(a2); return r; }, 3),
  "list_len_d": run_lib((a0) => { const r = BigInt(run_loop($list_len_d$($0m68(a0)))); $0m69(a0); return r; }, 1),
  "merkle_pair_level": run_lib((a0) => { const r = $0m69(run_loop($merkle_pair_level$($0m68(a0)))); $0m69(a0); return r; }, 1),
  "merkle_reduce_fuel": run_lib((a0, a1) => { const r = $0m67(run_loop($merkle_reduce_fuel$(nat_host(a0), $0m68(a1)))); BigInt(a0); $0m69(a1); return r; }, 2),
  "merkle_tree_digest": run_lib((a0) => { const r = $0m67(run_loop($merkle_tree_digest$($0m68(a0)))); $0m69(a0); return r; }, 1),
  "shard_merkle_branch": run_lib((a0, a1) => { const r = $0m67(run_loop($shard_merkle_branch$($0m68(a0), $0m68(a1)))); $0m69(a0); $0m69(a1); return r; }, 2),
  "shard_merkle_root": run_lib((a0, a1) => { const r = $0m67(run_loop($shard_merkle_root$($0m68(a0), $0m68(a1)))); $0m69(a0); $0m69(a1); return r; }, 2),
  "wal_prepend": run_lib((a0, a1) => { const r = $0m75(run_loop($wal_prepend$(nat_host(a0), $0m74(a1)))); BigInt(a0); $0m75(a1); return r; }, 2),
  "wal_seq_branch": run_lib((a0, a1, a2) => { const r = $0m75(run_loop($wal_seq_branch$((a0), nat_host(a1), $0m74(a2)))); (a0); BigInt(a1); $0m75(a2); return r; }, 3),
  "wal_torn_branch": run_lib((a0) => { const r = $0m75(run_loop($wal_torn_branch$((a0)))); (a0); return r; }, 1),
  "wal_recover_mode": run_lib((a0, a1, a2) => { const r = $0m75(run_loop($wal_recover_mode$($0m70(a0), nat_host(a1), (a2)))); $0m72(a0); BigInt(a1); (a2); return r; }, 3),
  "remove_cid_keep": run_lib((a0, a1, a2) => { const r = $0m1(run_loop($remove_cid_keep$((a0), nat_host(a1), $0m0(a2)))); (a0); BigInt(a1); $0m1(a2); return r; }, 3),
  "remove_cid": run_lib((a0, a1) => { const r = $0m1(run_loop($remove_cid$($0m0(a0), nat_host(a1)))); $0m1(a0); BigInt(a1); return r; }, 2),
  "wal_replay_live": run_lib((a0, a1) => { const r = $0m1(run_loop($wal_replay_live$($0m12(a0), $0m0(a1)))); $0m14(a0); $0m1(a1); return r; }, 2),
  "ivf_push_if": run_lib((a0, a1, a2) => { const r = $0m1(run_loop($ivf_push_if$((a0), nat_host(a1), $0m0(a2)))); (a0); BigInt(a1); $0m1(a2); return r; }, 3),
  "ivf_wal_filter_from": run_lib((a0, a1) => { const r = $0m1(run_loop($ivf_wal_filter_from$($0m16(a0), nat_host(a1)))); $0m18(a0); BigInt(a1); return r; }, 2),
  "live_ivf_recover": run_lib((a0, a1, a2) => { const r = $0m1(run_loop($live_ivf_recover$($0m0(a0), nat_host(a1), $0m16(a2)))); $0m1(a0); BigInt(a1); $0m18(a2); return r; }, 3),
  "check_statepage_runtime": run_lib((a0, a1) => { const r = (run_loop($check_statepage_runtime$($0m76(a0), $0m76(a1)))); $0m77(a0); $0m77(a1); return r; }, 2),
  "statepage_parse_precedence": run_lib((a0, a1, a2, a3) => { const r = (run_loop($statepage_parse_precedence$((a0), nat_host(a1), (a2), (a3)))); (a0); BigInt(a1); (a2); (a3); return r; }, 4),
};
