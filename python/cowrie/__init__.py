"""Python ctypes binding over the single audited Rust `libcowrie_core` shared library (v1.3)."""

import ctypes
import hashlib
import hmac as _hmac
import json
import os
import stat
import struct
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

__version__ = "1.3.0"

AUTH_SYS_POLICY    = 0x01
AUTH_VERIFIED_TOOL = 0x02
AUTH_UNTRUSTED_EXT = 0x04
AUTH_MODEL_SYNTH   = 0x08
BIT_TAINTED        = 0x80

EPI_OBSERVED  = 0x01
EPI_DERIVED   = 0x02
EPI_ESTIMATED = 0x03

DEFAULT_MAX_CAP_TTL_SECS = 300
MAX_CLOCK_SKEW_SECS = 30
_NONCE_LEDGER_MAGIC = b"CWNL0002"
_NONCE_RECORD_BYTES = 24
_CHALLENGE_V2_DOMAIN = b"COWRIE_CHAL_V2\x00"

ACTION_CODES = {
    "read_only": 0,
    "shell_exec": 1,
    "cred_read": 2,
    "fs_write": 3,
    "net_exfil": 4,
}

_U64_MAX = (1 << 64) - 1


def _lib_filename() -> str:
    if sys.platform == "darwin":
        return "libcowrie_core.dylib"
    if sys.platform == "win32":
        return "cowrie_core.dll"
    return "libcowrie_core.so"


_REQUIRED_ABI_SYMBOLS = (
    "cowrie_cap_v2_verify",
    "cowrie_evidence_verify_bundle",
    "cowrie_session_taint_root",
    "cowrie_statepage_probe_header",
)


def _is_safe_shared_lib(path: Path, require_owner_check: bool = False) -> bool:
    try:
        st = os.lstat(path)
    except OSError:
        return False
    if not stat.S_ISREG(st.st_mode):
        return False
    if hasattr(os, "geteuid"):
        # Always refuse world-writable shared libraries, even outside tmp dirs.
        if (st.st_mode & 0o002) != 0:
            return False
        if require_owner_check:
            euid = os.geteuid()
            egid = os.getegid()
            if st.st_uid not in (euid, 0):
                return False
            if (st.st_mode & 0o020) != 0 and st.st_gid != egid:
                return False
    return True


class CowrieBuf(ctypes.Structure):
    _fields_ = [
        ("data", ctypes.POINTER(ctypes.c_uint8)),
        ("len", ctypes.c_size_t),
        ("cap", ctypes.c_size_t),
    ]


class CowrieIvfHit(ctypes.Structure):
    _fields_ = [
        ("orig_id", ctypes.c_uint32),
        ("score", ctypes.c_float),
        ("conf", ctypes.c_float),
        ("auth", ctypes.c_uint8),
    ]


class CowrieError(Exception):
    def __init__(self, code: str, rc: int):
        super().__init__(f"{code} (rc={rc})")
        self.code = code
        self.rc = rc


def _missing_abi_symbols(lib: Any) -> List[str]:
    return [sym for sym in _REQUIRED_ABI_SYMBOLS if not hasattr(lib, sym)]


def _load_compatible_lib(path: Path):
    """Load a candidate `libcowrie_core` and verify it exports the required v1.3 ABI symbols."""
    lib = ctypes.CDLL(str(path))
    if _missing_abi_symbols(lib):
        return None
    return lib


def _resolve_and_load_lib():
    for var in ("COWRIE_LIB", "COWRIE_LIB_PATH"):
        env = os.environ.get(var)
        if env:
            p = Path(env)
            if not p.exists() and not p.is_symlink():
                raise FileNotFoundError(
                    f"{var}={env!r} does not exist; unset {var} or point it to a valid v{__version__} {_lib_filename()}"
                )
            if not _is_safe_shared_lib(p, require_owner_check=True):
                raise PermissionError(
                    f"{var}={env!r} rejected by safe shared-library check "
                    f"(must be a regular non-symlink file owned by current user or root, not world/foreign-group writable)"
                )
            lib = ctypes.CDLL(str(p))
            missing = _missing_abi_symbols(lib)
            if missing:
                raise RuntimeError(
                    f"{var}={env!r} has an incompatible Cowrie ABI for v{__version__} "
                    f"(missing symbols: {', '.join(missing)}); rebuild libcowrie_core"
                )
            return str(p), lib

    lib_name = _lib_filename()
    pkg_dir = Path(__file__).resolve().parent
    cargo_target = Path(os.environ.get("CARGO_TARGET_DIR", "/tmp/cowrie-cargo-target"))

    ordered_candidates = [
        (pkg_dir / lib_name, False),
        (cargo_target / "release" / lib_name, True),
        (cargo_target / "debug" / lib_name, True),
        (Path.home() / ".local" / "lib" / lib_name, False),
        (Path("/usr/local/lib") / lib_name, False),
    ]
    incompatible: List[tuple[str, List[str]]] = []
    for cand, req_owner in ordered_candidates:
        if not _is_safe_shared_lib(cand, require_owner_check=req_owner):
            continue
        try:
            lib = ctypes.CDLL(str(cand))
        except OSError:
            continue
        missing = _missing_abi_symbols(lib)
        if not missing:
            return str(cand), lib
        incompatible.append((str(cand), missing))
    if incompatible:
        details = "; ".join(f"{p} (missing {', '.join(m)})" for p, m in incompatible)
        raise RuntimeError(
            f"Version mismatch: found {lib_name} with incompatible ABI for Cowrie v{__version__}: "
            f"{details}. Rebuild with `make build` or set COWRIE_LIB."
        )
    raise FileNotFoundError(
        f"{lib_name} not found; set COWRIE_LIB (or COWRIE_LIB_PATH) or build with `make build`"
    )


def _find_lib() -> str:
    path, _ = _resolve_and_load_lib()
    return path


_LIB_PATH, _LIB = _resolve_and_load_lib()

_LIB.cowrie_buf_free.argtypes = [CowrieBuf]
_LIB.cowrie_err_name.argtypes = [ctypes.c_int]
_LIB.cowrie_err_name.restype = ctypes.c_char_p

_LIB.cowrie_frame_verify.argtypes = [
    ctypes.c_char_p, ctypes.c_size_t,
    ctypes.POINTER(ctypes.c_uint8), ctypes.POINTER(ctypes.c_uint8), ctypes.c_char_p,
]
_LIB.cowrie_frame_verify.restype = ctypes.c_int

_LIB.cowrie_encode_json.argtypes = [
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint8, ctypes.c_uint8, ctypes.POINTER(CowrieBuf)
]
_LIB.cowrie_encode_json.restype = ctypes.c_int

_LIB.cowrie_decode_to_json.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(CowrieBuf)]
_LIB.cowrie_decode_to_json.restype = ctypes.c_int

_LIB.cowrie_project_lens.argtypes = [
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint8, ctypes.c_size_t, ctypes.POINTER(CowrieBuf)
]
_LIB.cowrie_project_lens.restype = ctypes.c_int

_LIB.cowrie_project_r2_compact.argtypes = [
    ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(CowrieBuf)
]
_LIB.cowrie_project_r2_compact.restype = ctypes.c_int

_LIB.cowrie_extract_field.argtypes = [
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(CowrieBuf)
]
_LIB.cowrie_extract_field.restype = ctypes.c_int

_LIB.cowrie_alpha_handle.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
_LIB.cowrie_alpha_handle.restype = ctypes.c_int

_LIB.cowrie_project_virtual_atlas.argtypes = [
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_size_t, ctypes.POINTER(CowrieBuf)
]
_LIB.cowrie_project_virtual_atlas.restype = ctypes.c_int

_LIB.cowrie_query_frame_slice.argtypes = [
    ctypes.c_char_p, ctypes.c_size_t,
    ctypes.c_char_p, ctypes.c_size_t,
    ctypes.c_char_p, ctypes.c_size_t,
    ctypes.c_size_t, ctypes.c_size_t,
    ctypes.c_size_t, ctypes.c_size_t,
    ctypes.POINTER(CowrieBuf),
]
_LIB.cowrie_query_frame_slice.restype = ctypes.c_int

_LIB.cowrie_shard_pack_single.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(CowrieBuf)]
_LIB.cowrie_shard_pack_single.restype = ctypes.c_int
_LIB.cowrie_shard_pack_many.argtypes = [
    ctypes.POINTER(ctypes.c_char_p),
    ctypes.POINTER(ctypes.c_size_t),
    ctypes.c_size_t,
    ctypes.POINTER(CowrieBuf),
]
_LIB.cowrie_shard_pack_many.restype = ctypes.c_int

_LIB.cowrie_shard_verify.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p]
_LIB.cowrie_shard_verify.restype = ctypes.c_int

_LIB.cowrie_shard_resolved_frame_cid.argtypes = [
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_size_t, ctypes.c_char_p
]
_LIB.cowrie_shard_resolved_frame_cid.restype = ctypes.c_int

_LIB.cowrie_propagate_authority.argtypes = [ctypes.c_uint8, ctypes.POINTER(ctypes.c_uint8), ctypes.c_size_t]
_LIB.cowrie_propagate_authority.restype = ctypes.c_uint8

_LIB.cowrie_is_tainted.argtypes = [ctypes.c_uint8]
_LIB.cowrie_is_tainted.restype = ctypes.c_uint8

_LIB.cowrie_has_shani.argtypes = []
_LIB.cowrie_has_shani.restype = ctypes.c_uint8

_LIB.cowrie_sha256_hex.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p]
_LIB.cowrie_sha256_hex.restype = ctypes.c_int

_LIB.cowrie_model_fingerprint.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
_LIB.cowrie_model_fingerprint.restype = ctypes.c_int

_LIB.cowrie_statepage_save_ext.argtypes = [
    ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p,
    ctypes.c_char_p, ctypes.c_uint16,
    ctypes.c_uint32, ctypes.c_uint8, ctypes.c_uint8,
    ctypes.c_void_p, ctypes.c_size_t,
]
_LIB.cowrie_statepage_save_ext.restype = ctypes.c_int

_HAS_STATEPAGE_SAVE_EXT_OPTS = hasattr(_LIB, "cowrie_statepage_save_ext_opts")
if _HAS_STATEPAGE_SAVE_EXT_OPTS:
    _LIB.cowrie_statepage_save_ext_opts.argtypes = [
        ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p,
        ctypes.c_char_p, ctypes.c_uint16,
        ctypes.c_uint32, ctypes.c_uint8, ctypes.c_uint8,
        ctypes.c_void_p, ctypes.c_size_t,
        ctypes.c_uint8,
    ]
    _LIB.cowrie_statepage_save_ext_opts.restype = ctypes.c_int

_LIB.cowrie_statepage_open_full.argtypes = [
    ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p,
    ctypes.c_int, ctypes.c_int, ctypes.c_uint8,
    ctypes.POINTER(ctypes.c_void_p),
]
_LIB.cowrie_statepage_open_full.restype = ctypes.c_int
_LIB.cowrie_statepage_open_strict.argtypes = [
    ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p,
    ctypes.c_int, ctypes.c_int, ctypes.c_uint8,
    ctypes.POINTER(ctypes.c_void_p),
]
_LIB.cowrie_statepage_open_strict.restype = ctypes.c_int
_HAS_STATEPAGE_PROBE_HEADER = hasattr(_LIB, "cowrie_statepage_probe_header")
if _HAS_STATEPAGE_PROBE_HEADER:
    _LIB.cowrie_statepage_probe_header.argtypes = [
        ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p,
        ctypes.c_int, ctypes.c_int,
        ctypes.POINTER(ctypes.c_uint32), ctypes.POINTER(ctypes.c_uint64),
    ]
    _LIB.cowrie_statepage_probe_header.restype = ctypes.c_int
_LIB.cowrie_statepage_data.argtypes = [ctypes.c_void_p]
_LIB.cowrie_statepage_data.restype = ctypes.c_void_p
_LIB.cowrie_statepage_len.argtypes = [ctypes.c_void_p]
_LIB.cowrie_statepage_len.restype = ctypes.c_size_t
_LIB.cowrie_statepage_ctx_tokens.argtypes = [ctypes.c_void_p]
_LIB.cowrie_statepage_ctx_tokens.restype = ctypes.c_uint32
_LIB.cowrie_statepage_kv_quant.argtypes = [ctypes.c_void_p]
_LIB.cowrie_statepage_kv_quant.restype = ctypes.c_uint8
_LIB.cowrie_statepage_ssm_dtype.argtypes = [ctypes.c_void_p]
_LIB.cowrie_statepage_ssm_dtype.restype = ctypes.c_uint8
_LIB.cowrie_statepage_hmac_verified.argtypes = [ctypes.c_void_p]
_LIB.cowrie_statepage_hmac_verified.restype = ctypes.c_uint8
_LIB.cowrie_statepage_hash_mode.argtypes = [ctypes.c_void_p]
_LIB.cowrie_statepage_hash_mode.restype = ctypes.c_uint8
_LIB.cowrie_statepage_model_sha.argtypes = [ctypes.c_void_p]
_LIB.cowrie_statepage_model_sha.restype = ctypes.c_char_p
_LIB.cowrie_statepage_doc_cid.argtypes = [ctypes.c_void_p]
_LIB.cowrie_statepage_doc_cid.restype = ctypes.c_char_p
_LIB.cowrie_statepage_state_sha.argtypes = [ctypes.c_void_p]
_LIB.cowrie_statepage_state_sha.restype = ctypes.c_char_p
_LIB.cowrie_statepage_close.argtypes = [ctypes.c_void_p]

_HAS_IVF = hasattr(_LIB, "cowrie_ivf_open")
if _HAS_IVF:
    _LIB.cowrie_ivf_open.argtypes = [ctypes.c_char_p, ctypes.POINTER(ctypes.c_void_p)]
    _LIB.cowrie_ivf_open.restype = ctypes.c_int
    _LIB.cowrie_ivf_search_trusted.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_int8),
        ctypes.c_size_t,
        ctypes.c_size_t,
        ctypes.c_size_t,
        ctypes.c_float,
        ctypes.POINTER(CowrieIvfHit),
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_size_t),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    _LIB.cowrie_ivf_search_trusted.restype = ctypes.c_int
    _LIB.cowrie_ivf_close.argtypes = [ctypes.c_void_p]

_LIB.cowrie_ed25519_pubkey.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
_LIB.cowrie_ed25519_pubkey.restype = ctypes.c_int
_LIB.cowrie_ed25519_sign_msg.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p]
_LIB.cowrie_ed25519_sign_msg.restype = ctypes.c_int
_LIB.cowrie_ed25519_verify_msg.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p]
_LIB.cowrie_ed25519_verify_msg.restype = ctypes.c_int
_LIB.cowrie_evidence_verify_bundle.argtypes = [
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_char_p,
    ctypes.POINTER(CowrieBuf),
]
_LIB.cowrie_evidence_verify_bundle.restype = ctypes.c_int
_LIB.cowrie_session_taint_root.argtypes = [
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_char_p,
]
_LIB.cowrie_session_taint_root.restype = ctypes.c_int
_LIB.cowrie_canonical_args_hash.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p]
_LIB.cowrie_canonical_args_hash.restype = ctypes.c_int
_LIB.cowrie_cap_v2_sign.argtypes = [
    ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint8,
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p,
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t,
    ctypes.c_uint64, ctypes.c_uint64, ctypes.c_char_p, ctypes.c_char_p,
]
_LIB.cowrie_cap_v2_sign.restype = ctypes.c_int
_LIB.cowrie_cap_v2_verify.argtypes = [
    ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint8,
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p,
    ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t,
    ctypes.c_uint64, ctypes.c_uint64, ctypes.c_char_p, ctypes.c_char_p,
    ctypes.c_uint64, ctypes.c_uint64,
]
_LIB.cowrie_cap_v2_verify.restype = ctypes.c_int
_LIB.cowrie_declassify_sign.argtypes = [
    ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint8, ctypes.c_uint64, ctypes.c_char_p
]
_LIB.cowrie_declassify_sign.restype = ctypes.c_int
_LIB.cowrie_declassify_verify.argtypes = [
    ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint8, ctypes.c_uint64, ctypes.c_char_p, ctypes.c_uint64
]
_LIB.cowrie_declassify_verify.restype = ctypes.c_int

_HAS_LEASE_V1 = hasattr(_LIB, "cowrie_lease_v1_sign_json") and hasattr(_LIB, "cowrie_lease_v1_verify_json")
if _HAS_LEASE_V1:
    _LIB.cowrie_lease_v1_sign_json.argtypes = [
        ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(CowrieBuf)
    ]
    _LIB.cowrie_lease_v1_sign_json.restype = ctypes.c_int
    _LIB.cowrie_lease_v1_verify_json.argtypes = [
        ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_size_t,
        ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint64,
    ]
    _LIB.cowrie_lease_v1_verify_json.restype = ctypes.c_int
_HAS_LEASE_CHECK_PATH = hasattr(_LIB, "cowrie_lease_check_path")
if _HAS_LEASE_CHECK_PATH:
    _LIB.cowrie_lease_check_path.argtypes = [
        ctypes.c_char_p, ctypes.c_size_t,
        ctypes.c_char_p, ctypes.c_size_t,
        ctypes.c_char_p, ctypes.c_size_t,
        ctypes.POINTER(CowrieBuf),
    ]
    _LIB.cowrie_lease_check_path.restype = ctypes.c_int

_LIB.cowrie_wal_open.argtypes = [ctypes.c_char_p, ctypes.c_uint8, ctypes.POINTER(ctypes.c_void_p)]
_LIB.cowrie_wal_open.restype = ctypes.c_int
_LIB.cowrie_wal_append_frame.argtypes = [
    ctypes.c_void_p, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint8,
    ctypes.POINTER(ctypes.c_uint64), ctypes.c_char_p
]
_LIB.cowrie_wal_append_frame.restype = ctypes.c_int
_LIB.cowrie_wal_append_tombstone.argtypes = [
    ctypes.c_void_p, ctypes.c_char_p, ctypes.c_uint8, ctypes.POINTER(ctypes.c_uint64)
]
_LIB.cowrie_wal_append_tombstone.restype = ctypes.c_int
_LIB.cowrie_wal_len.argtypes = [ctypes.c_void_p]
_LIB.cowrie_wal_len.restype = ctypes.c_size_t
_LIB.cowrie_wal_live_len.argtypes = [ctypes.c_void_p]
_LIB.cowrie_wal_live_len.restype = ctypes.c_size_t
_LIB.cowrie_wal_live_frame_at.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.POINTER(CowrieBuf)]
_LIB.cowrie_wal_live_frame_at.restype = ctypes.c_int
_LIB.cowrie_wal_compact_shard.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p]
_LIB.cowrie_wal_compact_shard.restype = ctypes.c_int
_LIB.cowrie_wal_close.argtypes = [ctypes.c_void_p]

class CowrieZonedInput(ctypes.Structure):
    _fields_ = [
        ("primary_key", ctypes.c_int64),
        ("secondary_val", ctypes.c_int64),
        ("frame_data", ctypes.c_void_p),
        ("frame_len", ctypes.c_size_t),
    ]


_HAS_ZONEMAP = hasattr(_LIB, "cowrie_zoned_open")
if _HAS_ZONEMAP:
    _LIB.cowrie_zoned_write.argtypes = [
        ctypes.c_char_p, ctypes.POINTER(CowrieZonedInput), ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_uint32), ctypes.c_char_p
    ]
    _LIB.cowrie_zoned_write.restype = ctypes.c_int
    _LIB.cowrie_zoned_open.argtypes = [ctypes.c_char_p, ctypes.POINTER(ctypes.c_void_p)]
    _LIB.cowrie_zoned_open.restype = ctypes.c_int
    _LIB.cowrie_zoned_query_keys.argtypes = [
        ctypes.c_void_p, ctypes.c_int64, ctypes.c_int64, ctypes.c_uint8, ctypes.c_uint8,
        ctypes.POINTER(ctypes.c_size_t), ctypes.POINTER(ctypes.c_size_t)
    ]
    _LIB.cowrie_zoned_query_keys.restype = ctypes.c_int
    _LIB.cowrie_zoned_query_secondary.argtypes = [
        ctypes.c_void_p, ctypes.c_int64, ctypes.c_int64, ctypes.c_uint8, ctypes.c_uint8,
        ctypes.POINTER(ctypes.c_size_t), ctypes.POINTER(ctypes.c_size_t)
    ]
    _LIB.cowrie_zoned_query_secondary.restype = ctypes.c_int
    _LIB.cowrie_zoned_close.argtypes = [ctypes.c_void_p]


def _check(rc: int):
    if rc != 0:
        name = _LIB.cowrie_err_name(rc).decode("ascii")
        raise CowrieError(name, rc)


def _take_buf(buf: CowrieBuf) -> bytes:
    try:
        if buf.len == 0:
            return b""
        return ctypes.string_at(buf.data, buf.len)
    finally:
        _LIB.cowrie_buf_free(buf)


def has_shani() -> bool:
    return bool(_LIB.cowrie_has_shani())


def sha256_hex(data: bytes) -> str:
    out = ctypes.create_string_buffer(65)
    rc = _LIB.cowrie_sha256_hex(data, len(data), out)
    _check(rc)
    return out.value.decode("ascii")


def fingerprint_model(path: str) -> str:
    out = ctypes.create_string_buffer(65)
    rc = _LIB.cowrie_model_fingerprint(path.encode("utf-8"), out)
    _check(rc)
    return out.value.decode("ascii")


def save_statepage(
    path: str,
    model_sha: str,
    doc_cid: str,
    ctx_tokens: int,
    state_bytes,
    kv_quant: int = 0,
    ssm_dtype: int = 0,
    runtime_id: str = "",
    layout_ver: int = 0,
    durable: Optional[bool] = None,
):
    keepalive = None
    if isinstance(state_bytes, bytes):
        nbytes = len(state_bytes)
        keepalive = state_bytes
        ptr = ctypes.cast(ctypes.c_char_p(keepalive), ctypes.c_void_p) if nbytes > 0 else ctypes.c_void_p(0)
    elif isinstance(state_bytes, bytearray):
        nbytes = len(state_bytes)
        keepalive = (ctypes.c_uint8 * nbytes).from_buffer(state_bytes) if nbytes > 0 else None
        ptr = ctypes.cast(keepalive, ctypes.c_void_p) if keepalive is not None else ctypes.c_void_p(0)
    else:
        mv = memoryview(state_bytes)
        nbytes = mv.nbytes
        if nbytes == 0:
            ptr = ctypes.c_void_p(0)
        elif not mv.readonly and mv.c_contiguous:
            keepalive = (ctypes.c_uint8 * nbytes).from_buffer(mv)
            ptr = ctypes.cast(keepalive, ctypes.c_void_p)
        else:
            raw_copy = mv.tobytes()
            keepalive = raw_copy
            ptr = ctypes.cast(ctypes.c_char_p(keepalive), ctypes.c_void_p)
    if durable is not None and _HAS_STATEPAGE_SAVE_EXT_OPTS:
        rc = _LIB.cowrie_statepage_save_ext_opts(
            path.encode("utf-8"),
            model_sha.encode("ascii"),
            doc_cid.encode("ascii"),
            runtime_id.encode("ascii") if runtime_id else None,
            layout_ver,
            ctx_tokens,
            kv_quant,
            ssm_dtype,
            ptr,
            nbytes,
            1 if durable else 0,
        )
    else:
        rc = _LIB.cowrie_statepage_save_ext(
            path.encode("utf-8"),
            model_sha.encode("ascii"),
            doc_cid.encode("ascii"),
            runtime_id.encode("ascii") if runtime_id else None,
            layout_ver,
            ctx_tokens,
            kv_quant,
            ssm_dtype,
            ptr,
            nbytes,
        )
    _check(rc)


class MappedStatePageView:
    """Zero-copy read-only `mmap` handle over a verified 16 KB `.state.cowrie` shard."""

    def __init__(
        self,
        path: str,
        expected_model_sha: str = "",
        expected_runtime_id: str = "",
        expected_kv_quant: int = -1,
        expected_ssm_dtype: int = -1,
        verify_hash: bool = True,
        expected_doc_cid: str = "",
    ):
        self._h = ctypes.c_void_p()
        rc = _LIB.cowrie_statepage_open_strict(
            path.encode("utf-8"),
            expected_model_sha.encode("ascii") if expected_model_sha else None,
            expected_doc_cid.encode("ascii") if expected_doc_cid else None,
            expected_runtime_id.encode("ascii") if expected_runtime_id else None,
            expected_kv_quant,
            expected_ssm_dtype,
            1 if verify_hash else 0,
            ctypes.byref(self._h),
        )
        _check(rc)
        self.state_len = int(_LIB.cowrie_statepage_len(self._h))
        self.ctx_tokens = int(_LIB.cowrie_statepage_ctx_tokens(self._h))
        self.kv_quant = int(_LIB.cowrie_statepage_kv_quant(self._h))
        self.ssm_dtype = int(_LIB.cowrie_statepage_ssm_dtype(self._h))
        self.hmac_verified = bool(_LIB.cowrie_statepage_hmac_verified(self._h))
        self.hash_mode = int(_LIB.cowrie_statepage_hash_mode(self._h))
        self.model_sha = _LIB.cowrie_statepage_model_sha(self._h).decode("ascii")
        self.doc_cid = _LIB.cowrie_statepage_doc_cid(self._h).decode("ascii")
        self.state_sha = _LIB.cowrie_statepage_state_sha(self._h).decode("ascii")
        addr = _LIB.cowrie_statepage_data(self._h)
        self._carr = (ctypes.c_uint8 * self.state_len).from_address(addr)

    @property
    def buffer(self):
        if self._carr is None:
            raise ValueError("MappedStatePageView is closed")
        return memoryview(self._carr).toreadonly()

    def close(self):
        if getattr(self, "_h", None) and self._h.value:
            self._carr = None
            _LIB.cowrie_statepage_close(self._h)
            self._h = ctypes.c_void_p()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __del__(self):
        self.close()


def probe_statepage_header(
    path: str,
    *,
    expected_model_sha: str,
    expected_doc_cid: str,
    expected_runtime_id: str,
    expected_kv_quant: int = -1,
    expected_ssm_dtype: int = -1,
) -> Dict[str, Any]:
    """O(1) read-only StatePage header + HMAC + pin probe (reads only Page 0 + 94B EOF footer).
    Never exposes payload bytes; worker load MUST still open `MappedStatePageView(..., verify_hash=True)`."""
    if not _HAS_STATEPAGE_PROBE_HEADER:
        return verify_statepage_file(
            path,
            expected_model_sha=expected_model_sha,
            expected_kv_quant=expected_kv_quant,
            verify_hash=True,
            expected_runtime_id=expected_runtime_id,
            expected_ssm_dtype=expected_ssm_dtype,
            expected_doc_cid=expected_doc_cid,
        )
    ctx_toks = ctypes.c_uint32(0)
    st_len = ctypes.c_uint64(0)
    rc = _LIB.cowrie_statepage_probe_header(
        path.encode("utf-8"),
        expected_model_sha.encode("ascii") if expected_model_sha else None,
        expected_doc_cid.encode("ascii") if expected_doc_cid else None,
        expected_runtime_id.encode("ascii") if expected_runtime_id else None,
        int(expected_kv_quant),
        int(expected_ssm_dtype),
        ctypes.byref(ctx_toks),
        ctypes.byref(st_len),
    )
    _check(rc)
    return {"ctx_tokens": int(ctx_toks.value), "state_len": int(st_len.value)}


def verify_statepage_file(
    path: str,
    expected_model_sha: str = "",
    expected_kv_quant: int = -1,
    verify_hash: bool = True,
    expected_runtime_id: str = "",
    expected_ssm_dtype: int = -1,
    expected_doc_cid: str = "",
):
    with MappedStatePageView(
        path,
        expected_model_sha=expected_model_sha,
        expected_runtime_id=expected_runtime_id,
        expected_kv_quant=expected_kv_quant,
        expected_ssm_dtype=expected_ssm_dtype,
        verify_hash=verify_hash,
        expected_doc_cid=expected_doc_cid,
    ) as mp:
        return {
            "state_len": mp.state_len,
            "ctx_tokens": mp.ctx_tokens,
            "kv_quant": mp.kv_quant,
            "ssm_dtype": mp.ssm_dtype,
            "hmac_verified": mp.hmac_verified,
            "hash_mode": mp.hash_mode,
            "model_sha": mp.model_sha,
            "doc_cid": mp.doc_cid,
            "state_sha": mp.state_sha,
        }


def _validate_action_and_u64(action: str, *timestamps: int) -> int:
    if action not in ACTION_CODES:
        raise ValueError(f"Unknown Cowrie action: {action!r}")
    for ts in timestamps:
        if not isinstance(ts, int) or isinstance(ts, bool) or ts < 0 or ts > _U64_MAX:
            raise ValueError(f"Timestamp out of uint64 range: {ts!r}")
    return ACTION_CODES[action]


def ed25519_pubkey(seed_32: bytes) -> bytes:
    if not isinstance(seed_32, (bytes, bytearray)) or len(seed_32) != 32:
        raise ValueError("seed_32 must be exactly 32 bytes")
    out = ctypes.create_string_buffer(32)
    _check(_LIB.cowrie_ed25519_pubkey(bytes(seed_32), out))
    return out.raw


def ed25519_sign_msg(seed_32: bytes, msg: bytes) -> bytes:
    """Sign an arbitrary domain-separated byte message using RFC 8032 Ed25519 via libcowrie_core."""
    if not isinstance(seed_32, (bytes, bytearray)) or len(seed_32) != 32:
        raise ValueError("seed_32 must be exactly 32 bytes")
    if not isinstance(msg, (bytes, bytearray)):
        raise TypeError("msg must be bytes")
    out = ctypes.create_string_buffer(64)
    mb = bytes(msg)
    _check(_LIB.cowrie_ed25519_sign_msg(bytes(seed_32), mb, len(mb), out))
    return out.raw


def ed25519_verify_msg(pubkey_32: bytes, msg: bytes, sig_64: bytes) -> bool:
    """Strictly verify an RFC 8032 Ed25519 signature over an arbitrary byte message."""
    if not isinstance(pubkey_32, (bytes, bytearray)) or len(pubkey_32) != 32:
        return False
    if not isinstance(sig_64, (bytes, bytearray)) or len(sig_64) != 64:
        return False
    if not isinstance(msg, (bytes, bytearray)):
        return False
    mb = bytes(msg)
    return _LIB.cowrie_ed25519_verify_msg(bytes(pubkey_32), mb, len(mb), bytes(sig_64)) == 0


def verify_evidence_bundle(
    bundle_bytes: bytes,
    root_pubkey_32: bytes,
    *,
    expected_merkle_root: Optional[bytes] = None,
) -> Dict[str, Any]:
    """Offline-verify a CWRF EvidenceBundle shard via libcowrie_core (zero network)."""
    if not isinstance(bundle_bytes, (bytes, bytearray)) or not bundle_bytes:
        raise ValueError("bundle_bytes must be non-empty bytes")
    if not isinstance(root_pubkey_32, (bytes, bytearray)) or len(root_pubkey_32) != 32:
        raise ValueError("root_pubkey_32 must be exactly 32 bytes")
    exp_m = None
    if expected_merkle_root is not None:
        if not isinstance(expected_merkle_root, (bytes, bytearray)) or len(expected_merkle_root) != 34:
            raise ValueError("expected_merkle_root must be 34 bytes")
        exp_m = bytes(expected_merkle_root)
    buf = CowrieBuf()
    bb = bytes(bundle_bytes)
    _check(
        _LIB.cowrie_evidence_verify_bundle(
            bb, len(bb), bytes(root_pubkey_32), exp_m, ctypes.byref(buf),
        )
    )
    return json.loads(_take_buf(buf).decode("utf-8"))


def sign_declassification(seed_32: bytes, target_cid_34: bytes, action: str, expiry_unix: int) -> bytes:
    if not isinstance(seed_32, (bytes, bytearray)) or len(seed_32) != 32:
        raise ValueError("seed_32 must be exactly 32 bytes")
    if not isinstance(target_cid_34, (bytes, bytearray)) or len(target_cid_34) != 34:
        raise ValueError("target_cid_34 must be exactly 34 bytes")
    act_code = _validate_action_and_u64(action, expiry_unix)
    out = ctypes.create_string_buffer(64)
    _check(_LIB.cowrie_declassify_sign(bytes(seed_32), bytes(target_cid_34), act_code, expiry_unix, out))
    return out.raw


def verify_declassification(pubkey_32: bytes, target_cid_34: bytes, action: str, expiry_unix: int, sig_64: bytes, now_unix: int) -> bool:
    if not isinstance(pubkey_32, (bytes, bytearray)) or len(pubkey_32) != 32:
        raise ValueError("pubkey_32 must be exactly 32 bytes")
    if not isinstance(target_cid_34, (bytes, bytearray)) or len(target_cid_34) != 34:
        raise ValueError("target_cid_34 must be exactly 34 bytes")
    if not isinstance(sig_64, (bytes, bytearray)) or len(sig_64) != 64:
        raise ValueError("sig_64 must be exactly 64 bytes")
    act_code = _validate_action_and_u64(action, expiry_unix, now_unix)
    rc = _LIB.cowrie_declassify_verify(bytes(pubkey_32), bytes(target_cid_34), act_code, expiry_unix, bytes(sig_64), now_unix)
    return rc == 0


class Wal:
    """Crash-safe hash-chained `.cwwal` store over C-ABI."""

    def __init__(self, path: str, recover_torn_tail: bool = True):
        self._h = ctypes.c_void_p()
        _check(_LIB.cowrie_wal_open(path.encode("utf-8"), 1 if recover_torn_tail else 0, ctypes.byref(self._h)))

    def append_frame(self, frame: bytes, fsync: bool = False):
        seq = ctypes.c_uint64(0)
        cid = ctypes.create_string_buffer(34)
        _check(_LIB.cowrie_wal_append_frame(self._h, frame, len(frame), 1 if fsync else 0, ctypes.byref(seq), cid))
        return int(seq.value), cid.raw

    def append_tombstone(self, cid_34: bytes, fsync: bool = False) -> int:
        if not isinstance(cid_34, (bytes, bytearray)) or len(cid_34) != 34:
            raise ValueError("cid_34 must be exactly 34 bytes")
        seq = ctypes.c_uint64(0)
        _check(_LIB.cowrie_wal_append_tombstone(self._h, bytes(cid_34), 1 if fsync else 0, ctypes.byref(seq)))
        return int(seq.value)

    def live_len(self) -> int:
        return int(_LIB.cowrie_wal_live_len(self._h))

    def live_frames(self) -> List[bytes]:
        n = self.live_len()
        out_list: List[bytes] = []
        for i in range(n):
            buf = CowrieBuf()
            _check(_LIB.cowrie_wal_live_frame_at(self._h, i, ctypes.byref(buf)))
            out_list.append(_take_buf(buf))
        return out_list

    def __len__(self) -> int:
        return int(_LIB.cowrie_wal_len(self._h))

    def compact_to_shard(self, out_path: str) -> bytes:
        root = ctypes.create_string_buffer(34)
        _check(_LIB.cowrie_wal_compact_shard(self._h, out_path.encode("utf-8"), root))
        return root.raw

    def close(self):
        if getattr(self, "_h", None) and self._h.value:
            _LIB.cowrie_wal_close(self._h)
            self._h = ctypes.c_void_p()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __del__(self):
        self.close()


def write_zoned_shard(path: str, records):
    """Write `(primary_key, secondary_val, frame_bytes)` records into a 16 KB `CWZM` shard."""
    if not _HAS_ZONEMAP:
        raise NotImplementedError("libcowrie_core was built without the `zonemap` feature")
    n = len(records)
    arr = (CowrieZonedInput * n)()
    keepalive = []
    for i, (pk, sec, fb) in enumerate(records):
        buf = ctypes.create_string_buffer(fb, len(fb))
        keepalive.append(buf)
        arr[i].primary_key = int(pk)
        arr[i].secondary_val = int(sec)
        arr[i].frame_data = ctypes.cast(buf, ctypes.c_void_p)
        arr[i].frame_len = len(fb)
    tot = ctypes.c_uint64(0)
    pages = ctypes.c_uint32(0)
    root = ctypes.create_string_buffer(34)
    _check(_LIB.cowrie_zoned_write(path.encode("utf-8"), arr, n, ctypes.byref(tot), ctypes.byref(pages), root))
    return int(tot.value), int(pages.value), root.raw


class ZonedShard:
    """16 KB page-targeted Zone-Map shard reader (`CWZM`) over C-ABI."""

    def __init__(self, path: str):
        if not _HAS_ZONEMAP:
            raise NotImplementedError("libcowrie_core was built without the `zonemap` feature")
        self._h = ctypes.c_void_p()
        _check(_LIB.cowrie_zoned_open(path.encode("utf-8"), ctypes.byref(self._h)))

    def query_keys(self, lo: int, hi: int, trusted_only: bool = True, verify_merkle: bool = True):
        cnt = ctypes.c_size_t(0)
        bread = ctypes.c_size_t(0)
        _check(_LIB.cowrie_zoned_query_keys(
            self._h, lo, hi, 1 if trusted_only else 0, 1 if verify_merkle else 0,
            ctypes.byref(cnt), ctypes.byref(bread)
        ))
        return int(cnt.value), int(bread.value)

    def query_secondary(self, lo: int, hi: int, trusted_only: bool = True, verify_merkle: bool = True):
        cnt = ctypes.c_size_t(0)
        bread = ctypes.c_size_t(0)
        _check(_LIB.cowrie_zoned_query_secondary(
            self._h, lo, hi, 1 if trusted_only else 0, 1 if verify_merkle else 0,
            ctypes.byref(cnt), ctypes.byref(bread)
        ))
        return int(cnt.value), int(bread.value)

    def close(self):
        if getattr(self, "_h", None) and self._h.value:
            _LIB.cowrie_zoned_close(self._h)
            self._h = ctypes.c_void_p()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __del__(self):
        self.close()


class IvfIndex:
    """Zero-copy out-of-core co-located 16 KB IVF-INT8 (`CWIV`) reader via C-ABI."""

    def __init__(self, path: str):
        if not _HAS_IVF:
            raise NotImplementedError("libcowrie_core was built without the `ivf` feature")
        self._h = ctypes.c_void_p()
        rc = _LIB.cowrie_ivf_open(path.encode("utf-8"), ctypes.byref(self._h))
        _check(rc)

    def search_trusted(self, query_i8: Sequence[int], nprobe: int = 16, top_k: int = 20, conf_thresh: float = 0.0):
        dim = len(query_i8)
        q_arr = (ctypes.c_int8 * dim)(*query_i8)
        hits_arr = (CowrieIvfHit * top_k)()
        n_out = ctypes.c_size_t(0)
        b_out = ctypes.c_size_t(0)
        rc = _LIB.cowrie_ivf_search_trusted(
            self._h, q_arr, dim, nprobe, top_k, conf_thresh,
            hits_arr, top_k, ctypes.byref(n_out), ctypes.byref(b_out)
        )
        _check(rc)
        hits: List[dict] = []
        for i in range(n_out.value):
            h = hits_arr[i]
            hits.append({"orig_id": int(h.orig_id), "score": float(h.score), "conf": float(h.conf), "auth": int(h.auth)})
        return hits, int(b_out.value)

    def close(self):
        if getattr(self, "_h", None) and self._h.value:
            _LIB.cowrie_ivf_close(self._h)
            self._h = ctypes.c_void_p()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __del__(self):
        self.close()


def encode_json(obj, authority: int = AUTH_VERIFIED_TOOL, epistemic: int = EPI_OBSERVED) -> bytes:
    raw = obj.encode("utf-8") if isinstance(obj, str) else json.dumps(obj, separators=(",", ":")).encode("utf-8")
    out = CowrieBuf()
    rc = _LIB.cowrie_encode_json(raw, len(raw), authority, epistemic, ctypes.byref(out))
    _check(rc)
    return _take_buf(out)


def verify_frame(frame: bytes):
    auth = ctypes.c_uint8(0)
    epi = ctypes.c_uint8(0)
    cid = ctypes.create_string_buffer(34)
    rc = _LIB.cowrie_frame_verify(frame, len(frame), ctypes.byref(auth), ctypes.byref(epi), cid)
    _check(rc)
    return {"authority": auth.value, "epistemic": epi.value, "cid": cid.raw}


def decode_to_json(frame: bytes) -> str:
    out = CowrieBuf()
    rc = _LIB.cowrie_decode_to_json(frame, len(frame), ctypes.byref(out))
    _check(rc)
    return _take_buf(out).decode("utf-8")


def project_lens(frame: bytes, tier: str = "r2", tensor_count: int = 0) -> str:
    tmap = {"r0": 0, "r1": 1, "r2": 2, "r3": 3}
    if tier not in tmap:
        raise ValueError(f"Unknown Cowrie lens tier: {tier!r} (expected r0, r1, r2, or r3)")
    out = CowrieBuf()
    rc = _LIB.cowrie_project_lens(frame, len(frame), tmap[tier], tensor_count, ctypes.byref(out))
    _check(rc)
    return _take_buf(out).decode("utf-8")


def project_r2_compact(frame: bytes) -> str:
    """Trust-tiered R2-Compact lens (B2-a): compact single-line header for clean verified/policy frames, full Mealy fence otherwise."""
    out = CowrieBuf()
    rc = _LIB.cowrie_project_r2_compact(frame, len(frame), ctypes.byref(out))
    _check(rc)
    return _take_buf(out).decode("utf-8")


def extract_field(frame: bytes, path: str) -> str:
    """Strictly verify a COWR frame and extract the exact value at `path` (`/a/0/b` or `a[0].b`) as lossless JSON."""
    if not isinstance(path, str):
        raise ValueError("path must be str")
    pb = path.encode("utf-8")
    out = CowrieBuf()
    rc = _LIB.cowrie_extract_field(frame, len(frame), pb, len(pb), ctypes.byref(out))
    _check(rc)
    return _take_buf(out).decode("utf-8")


def alpha_handle(cid_34: bytes) -> str:
    """Return the deterministic 10-letter Alpha32 handle (`@abcdefghij`) for a 34-byte CID."""
    if not isinstance(cid_34, (bytes, bytearray)) or len(cid_34) != 34:
        raise ValueError("cid_34 must be exactly 34 bytes")
    out = ctypes.create_string_buffer(12)
    _check(_LIB.cowrie_alpha_handle(bytes(cid_34), out))
    return out.value.decode("ascii")


def project_virtual_atlas(frame: bytes, max_chars: int = 1800) -> str:
    """Project a canonical COWR frame into a bounded pre-append virtualization atlas (Mealy-fenced when untrusted/tainted)."""
    out = CowrieBuf()
    rc = _LIB.cowrie_project_virtual_atlas(frame, len(frame), int(max_chars), ctypes.byref(out))
    _check(rc)
    return _take_buf(out).decode("utf-8")


def query_frame_slice(
    frame: bytes,
    pointer: str | None = None,
    grep: str | None = None,
    lines: tuple[int, int] | list[int] | None = None,
    offset: int = 0,
    max_chars: int = 2400,
) -> str:
    """Bounded `cowrie_get` slice query over a canonical COWR frame (pointer, grep, 1-based inclusive lines, offset, max_chars)."""
    pb = pointer.encode("utf-8") if pointer else b""
    gb = grep.encode("utf-8") if grep else b""
    line_start = 0
    line_end = 0
    if lines is not None:
        if len(lines) < 1:
            raise ValueError("lines must have 1 or 2 positive integers")
        line_start = int(lines[0])
        line_end = int(lines[1]) if len(lines) >= 2 else line_start + 30
        if line_start < 1 or line_end < 1:
            raise ValueError("lines must be 1-based positive integers")
    out = CowrieBuf()
    rc = _LIB.cowrie_query_frame_slice(
        frame, len(frame),
        pb if pb else None, len(pb),
        gb if gb else None, len(gb),
        line_start, line_end,
        max(0, int(offset)), max(0, int(max_chars)),
        ctypes.byref(out),
    )
    _check(rc)
    return _take_buf(out).decode("utf-8")


def pack_single_shard(frame: bytes) -> bytes:
    out = CowrieBuf()
    rc = _LIB.cowrie_shard_pack_single(frame, len(frame), ctypes.byref(out))
    _check(rc)
    return _take_buf(out)


def pack_shard(frames: Sequence[bytes]) -> bytes:
    """Pack one or more canonical `COWR` frames into a 16 KB-aligned `CWRF` Merkle shard."""
    if not frames:
        raise ValueError("pack_shard requires at least one frame")
    fb_list = [bytes(f) for f in frames]
    n = len(fb_list)
    ptrs = (ctypes.c_char_p * n)(*fb_list)
    lens = (ctypes.c_size_t * n)(*(len(f) for f in fb_list))
    out = CowrieBuf()
    rc = _LIB.cowrie_shard_pack_many(ptrs, lens, n, ctypes.byref(out))
    _check(rc)
    return _take_buf(out)


def verify_shard(shard: bytes) -> bytes:
    root = ctypes.create_string_buffer(34)
    rc = _LIB.cowrie_shard_verify(shard, len(shard), root)
    _check(rc)
    return root.raw


def resolved_frame_cid(shard: bytes, frame_idx: int = 0) -> bytes:
    """Compute the repack-stable 34-byte resolved CID committing to frame descriptor + referenced Plane C tensors."""
    if not isinstance(frame_idx, int) or frame_idx < 0:
        raise ValueError("frame_idx must be a non-negative int")
    cid = ctypes.create_string_buffer(34)
    rc = _LIB.cowrie_shard_resolved_frame_cid(shard, len(shard), frame_idx, cid)
    _check(rc)
    return cid.raw


def propagate_authority(base_auth: int, parent_auths) -> int:
    arr = (ctypes.c_uint8 * len(parent_auths))(*parent_auths)
    return int(_LIB.cowrie_propagate_authority(base_auth, arr, len(parent_auths)))


def is_tainted(authority: int) -> bool:
    return bool(_LIB.cowrie_is_tainted(authority))


def _serialize_args_for_hash(args: Any) -> bytes:
    if args is None:
        return b"{}"
    if isinstance(args, (bytes, bytearray)):
        return bytes(args)
    if isinstance(args, str):
        return args.encode("utf-8")
    return json.dumps(args, separators=(",", ":"), allow_nan=False).encode("utf-8")


_TAINT_SET_CID_PREFIX = b"\x53\x20"


def _normalize_cids_34(cids: Sequence[Any]) -> bytes:
    if not cids:
        raise ValueError("cids must be non-empty")
    parts: list[bytes] = []
    for c in cids:
        cb = bytes.fromhex(c) if isinstance(c, str) else bytes(c)
        if len(cb) != 34:
            raise ValueError(f"Each CID must be exactly 34 bytes, got {len(cb)}")
        parts.append(cb)
    return b"".join(parts)


def session_taint_root(cids: Sequence[Any]) -> bytes:
    """Compute the deterministic 32-byte session taint root: SHA-256('COWRIE_TAINT_SET_V1\\0' || sorted_unique_cids)."""
    flat = _normalize_cids_34(cids)
    out_32 = ctypes.create_string_buffer(32)
    _check(_LIB.cowrie_session_taint_root(flat, len(flat) // 34, out_32, None))
    return out_32.raw


def session_taint_root_cid(cids: Sequence[Any]) -> bytes:
    """Compute the 34-byte domain-separated session taint root CID (0x53 0x20 || session_taint_root)."""
    flat = _normalize_cids_34(cids)
    out_34 = ctypes.create_string_buffer(34)
    _check(_LIB.cowrie_session_taint_root(flat, len(flat) // 34, None, out_34))
    return out_34.raw


def canonical_args_hash(args: Any) -> bytes:
    """Compute the deterministic 32-byte SHA-256 hash of canonically COWR-encoded tool arguments."""
    raw = _serialize_args_for_hash(args)
    out = ctypes.create_string_buffer(32)
    rc = _LIB.cowrie_canonical_args_hash(raw, len(raw), out)
    _check(rc)
    return out.raw


def sign_capability_v2(
    seed_32: bytes,
    target_cid_34: bytes,
    action: str,
    tool_name: str,
    args: Any,
    destination: str,
    session_id: str,
    issued_at_unix: int,
    expiry_unix: int,
    nonce_16: Optional[bytes] = None,
) -> Dict[str, Any]:
    """Mint a signed Capability Token V2 (`COWRIE_CAP_V2`) bound to tool, canonical args hash,
    destination/audience, session id, issue time, short expiry, and single-use 16-byte nonce."""
    if not isinstance(seed_32, (bytes, bytearray)) or len(seed_32) != 32:
        raise ValueError("seed_32 must be exactly 32 bytes")
    if not isinstance(target_cid_34, (bytes, bytearray)) or len(target_cid_34) != 34:
        raise ValueError("target_cid_34 must be exactly 34 bytes")
    act_code = _validate_action_and_u64(action, issued_at_unix, expiry_unix)
    if act_code == 0:
        raise ValueError("Capability V2 action must be privileged")
    if not tool_name or not destination or not session_id:
        raise ValueError("tool_name, destination, and session_id must be non-empty")
    if isinstance(args, (bytes, bytearray)) and len(args) == 32:
        args_hash = bytes(args)
    else:
        args_hash = canonical_args_hash(args)
    nonce = os.urandom(16) if nonce_16 is None else bytes(nonce_16)
    if len(nonce) != 16 or nonce == bytes(16):
        raise ValueError("nonce_16 must be 16 non-zero bytes")
    tb = tool_name.encode("utf-8")
    db = destination.encode("utf-8")
    sb = session_id.encode("utf-8")
    out_sig = ctypes.create_string_buffer(64)
    _check(
        _LIB.cowrie_cap_v2_sign(
            bytes(seed_32), bytes(target_cid_34), act_code,
            tb, len(tb), args_hash,
            db, len(db), sb, len(sb),
            int(issued_at_unix), int(expiry_unix), nonce, out_sig,
        )
    )
    tok_dict: Dict[str, Any] = {
        "version": 2,
        "cid": bytes(target_cid_34).hex(),
        "action": action,
        "tool": tool_name,
        "args_hash": args_hash.hex(),
        "destination": destination,
        "session_id": session_id,
        "issued_at": int(issued_at_unix),
        "expiry": int(expiry_unix),
        "nonce": nonce.hex(),
        "sig": out_sig.raw.hex(),
    }
    if bytes(target_cid_34)[:2] == _TAINT_SET_CID_PREFIX:
        tok_dict["session_taint_root"] = bytes(target_cid_34)[2:].hex()
    return tok_dict


def verify_capability_v2(
    pubkey_32: bytes,
    token: Dict[str, Any],
    *,
    expected_target_cid_34: bytes,
    expected_action: str,
    expected_tool_name: str,
    expected_args: Any,
    expected_destination: str,
    expected_session_id: str,
    now_unix: int,
    max_ttl_secs: int = DEFAULT_MAX_CAP_TTL_SECS,
) -> bool:
    """Strictly verify a Capability Token V2 dict against all bound fields; rejects V1 downgrades."""
    if not isinstance(token, dict) or token.get("version") != 2:
        return False
    if not isinstance(pubkey_32, (bytes, bytearray)) or len(pubkey_32) != 32:
        return False
    if not isinstance(expected_target_cid_34, (bytes, bytearray)) or len(expected_target_cid_34) != 34:
        return False
    try:
        act_code = _validate_action_and_u64(expected_action, now_unix)
        if act_code == 0:
            return False
        if token.get("action") is not None and token.get("action") != expected_action:
            return False
        tok_cid_str = str(token.get("cid", "")).lower()
        tok_root_str = str(token.get("session_taint_root", "")).lower()
        if tok_root_str:
            if len(tok_root_str) != 64:
                return False
            derived_cid = _TAINT_SET_CID_PREFIX.hex() + tok_root_str
            if tok_cid_str and tok_cid_str != derived_cid:
                return False
            tok_cid_str = derived_cid
        if tok_cid_str != bytes(expected_target_cid_34).hex():
            return False
        if token.get("tool") != expected_tool_name:
            return False
        if token.get("destination") != expected_destination:
            return False
        if token.get("session_id") != expected_session_id:
            return False
        iat = token.get("issued_at")
        exp = token.get("expiry")
        if (
            not isinstance(iat, int) or isinstance(iat, bool) or iat < 0 or iat > _U64_MAX
            or not isinstance(exp, int) or isinstance(exp, bool) or exp < 0 or exp > _U64_MAX
        ):
            return False
        nonce_b = bytes.fromhex(str(token.get("nonce", "")))
        sig_b = bytes.fromhex(str(token.get("sig", "")))
        ahash_tok = bytes.fromhex(str(token.get("args_hash", "")))
        if len(nonce_b) != 16 or len(sig_b) != 64 or len(ahash_tok) != 32:
            return False
        if isinstance(expected_args, (bytes, bytearray)) and len(expected_args) == 32:
            exp_ahash = bytes(expected_args)
        else:
            exp_ahash = canonical_args_hash(expected_args)
        if not _hmac.compare_digest(ahash_tok, exp_ahash):
            return False
    except (ValueError, TypeError, CowrieError):
        return False

    tb = expected_tool_name.encode("utf-8")
    db = expected_destination.encode("utf-8")
    sb = expected_session_id.encode("utf-8")
    rc = _LIB.cowrie_cap_v2_verify(
        bytes(pubkey_32), bytes(expected_target_cid_34), act_code,
        tb, len(tb), exp_ahash,
        db, len(db), sb, len(sb),
        int(iat), int(exp), nonce_b, sig_b,
        int(now_unix), int(max_ttl_secs),
    )
    return rc == 0


class DurableNonceLedger:
    """Single-use nonce ledger wire-compatible with Rust `NonceLedger` (`CWNL0002`, `0600`, `O_NOFOLLOW`, `fsync`),
    with skew-guarded expiry pruning (`expiry + MAX_CLOCK_SKEW_SECS < now`) and crash-safe atomic compaction."""

    _PRUNE_INTERVAL = 256
    _COMPACT_MIN_DEAD = 256

    def __init__(self, path: Optional[str] = None, *, now_unix: Optional[int] = None):
        self.path = Path(path) if path else None
        self._seen: dict[bytes, int] = {}
        self._fd: Optional[int] = None
        self._disk_records: int = 0
        self._consume_ops: int = 0
        if self.path is not None:
            now = int(time.time()) if now_unix is None else int(now_unix)
            self.path.parent.mkdir(parents=True, exist_ok=True)
            flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(str(self.path), flags, 0o600)
            pruned_on_load = 0
            try:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o077) != 0:
                    raise CowrieError("ERR_INVALID_CONTRACT", 27)
                raw = b""
                while True:
                    chunk = os.read(fd, 65536)
                    if not chunk:
                        break
                    raw += chunk
                if not raw:
                    os.write(fd, _NONCE_LEDGER_MAGIC)
                    os.fsync(fd)
                else:
                    if len(raw) < len(_NONCE_LEDGER_MAGIC) or raw[:8] != _NONCE_LEDGER_MAGIC:
                        raise CowrieError("ERR_BAD_MAGIC", 2)
                    body = raw[8:]
                    if len(body) % _NONCE_RECORD_BYTES != 0:
                        raise CowrieError("ERR_TRUNCATED", 1)
                    for off in range(0, len(body), _NONCE_RECORD_BYTES):
                        self._disk_records += 1
                        nonce_b = body[off : off + 16]
                        (exp,) = struct.unpack("<Q", body[off + 16 : off + 24])
                        if now > 0 and exp + MAX_CLOCK_SKEW_SECS < now:
                            pruned_on_load += 1
                            continue
                        prev_exp = self._seen.get(nonce_b, 0)
                        if exp >= prev_exp:
                            self._seen[nonce_b] = exp
                self._fd = fd
            except Exception:
                os.close(fd)
                raise
            if pruned_on_load > 0:
                self._rewrite_atomic()

    def _rewrite_atomic(self) -> None:
        if self.path is None:
            return
        tmp_path = self.path.parent / f".{self.path.name}.{os.getpid()}.{time.time_ns()}.tmp"
        tflags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        tfd = os.open(str(tmp_path), tflags, 0o600)
        try:
            os.write(tfd, _NONCE_LEDGER_MAGIC)
            for nb, exp in self._seen.items():
                os.write(tfd, nb + struct.pack("<Q", int(exp)))
            os.fsync(tfd)
        except Exception:
            os.close(tfd)
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise
        os.close(tfd)
        os.replace(str(tmp_path), str(self.path))
        if self._fd is not None:
            os.close(self._fd)
        rflags = os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        self._fd = os.open(str(self.path), rflags, 0o600)
        os.lseek(self._fd, 0, os.SEEK_END)
        self._disk_records = len(self._seen)

    def prune_expired(self, now_unix: Optional[int] = None) -> int:
        now = int(time.time()) if now_unix is None else int(now_unix)
        if now <= 0:
            return 0
        before = len(self._seen)
        self._seen = {
            nb: exp for nb, exp in self._seen.items()
            if exp + MAX_CLOCK_SKEW_SECS >= now
        }
        removed = before - len(self._seen)
        if self._fd is not None:
            dead = max(0, self._disk_records - len(self._seen))
            if dead >= self._COMPACT_MIN_DEAD and dead * 2 >= self._disk_records:
                self._rewrite_atomic()
        return removed

    def compact(self, now_unix: Optional[int] = None) -> int:
        removed = self.prune_expired(now_unix)
        if self._fd is not None and self._disk_records != len(self._seen):
            self._rewrite_atomic()
        return removed

    def __len__(self) -> int:
        return len(self._seen)

    def contains(self, nonce_16: bytes) -> bool:
        return bytes(nonce_16) in self._seen

    def consume(self, nonce_16: bytes, expiry_unix: int) -> None:
        nb = bytes(nonce_16)
        if len(nb) != 16 or nb == bytes(16) or nb in self._seen:
            raise CowrieError("ERR_AUTH_MAC_MISMATCH", 32)
        self._consume_ops += 1
        if self._consume_ops % self._PRUNE_INTERVAL == 0:
            now_wall = int(time.time())
            if now_wall > 0 and int(expiry_unix) + DEFAULT_MAX_CAP_TTL_SECS >= now_wall:
                self.prune_expired(now_wall)
        if self._fd is not None:
            rec = nb + struct.pack("<Q", int(expiry_unix))
            os.write(self._fd, rec)
            os.fsync(self._fd)
            self._disk_records += 1
        self._seen[nb] = int(expiry_unix)

    def close(self) -> None:
        if self._fd is not None:
            try:
                os.close(self._fd)
            finally:
                self._fd = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __del__(self):
        self.close()


class StatelessChallengeVerifier:
    """O(1)-memory verifier-issued challenge-nonce V2 verifier (replay impossible by construction)."""

    def __init__(self, verifier_secret_32: Optional[bytes] = None):
        sec = os.urandom(32) if verifier_secret_32 is None else bytes(verifier_secret_32)
        if len(sec) != 32:
            raise ValueError("verifier_secret_32 must be 32 bytes")
        self._secret = sec
        self._epoch = 0
        self._active: Optional[Dict[str, Any]] = None

    def _binding_mac(
        self, epoch: int, issued_at: int, expiry: int,
        tool_name: str, args_hash_32: bytes, destination: str, session_id: str,
    ) -> bytes:
        tb = tool_name.encode("utf-8")
        db = destination.encode("utf-8")
        sb = session_id.encode("utf-8")
        msg = (
            _CHALLENGE_V2_DOMAIN
            + struct.pack("<QQQ", epoch, issued_at, expiry)
            + args_hash_32
            + struct.pack("<I", len(tb)) + tb
            + struct.pack("<I", len(db)) + db
            + struct.pack("<I", len(sb)) + sb
        )
        return _hmac.new(self._secret, msg, hashlib.sha256).digest()

    def issue_challenge(
        self,
        tool_name: str,
        args: Any,
        destination: str,
        session_id: str,
        *,
        now_unix: Optional[int] = None,
        ttl_secs: int = 60,
    ) -> Dict[str, Any]:
        if not tool_name or not destination or not session_id:
            raise ValueError("tool_name, destination, and session_id must be non-empty")
        now = int(time.time()) if now_unix is None else int(now_unix)
        ttl = max(1, min(int(ttl_secs), DEFAULT_MAX_CAP_TTL_SECS))
        exp = now + ttl
        ahash = bytes(args) if isinstance(args, (bytes, bytearray)) and len(args) == 32 else canonical_args_hash(args)
        self._epoch += 1
        mac = self._binding_mac(self._epoch, now, exp, tool_name, ahash, destination, session_id)
        nonce = bytearray(mac[:16])
        if nonce == bytes(16):
            nonce[0] = 1
        chal = {
            "epoch": self._epoch,
            "nonce": bytes(nonce),
            "nonce_hex": bytes(nonce).hex(),
            "issued_at": now,
            "expiry": exp,
            "args_hash": ahash,
            "args_hash_hex": ahash.hex(),
            "binding_mac": mac,
        }
        self._active = chal
        return {
            "epoch": chal["epoch"],
            "nonce": chal["nonce_hex"],
            "issued_at": chal["issued_at"],
            "expiry": chal["expiry"],
            "args_hash": chal["args_hash_hex"],
        }

    def verify_and_consume(
        self,
        pubkey_32: bytes,
        token: Dict[str, Any],
        *,
        expected_target_cid_34: bytes,
        expected_action: str,
        expected_tool_name: str,
        expected_args: Any,
        expected_destination: str,
        expected_session_id: str,
        now_unix: Optional[int] = None,
        max_ttl_secs: int = DEFAULT_MAX_CAP_TTL_SECS,
    ) -> bool:
        chal = self._active
        self._active = None  # Burn immediately on verification attempt (O(1) single-use!)
        self._epoch += 1
        if chal is None:
            return False
        now = int(time.time()) if now_unix is None else int(now_unix)
        if now > chal["expiry"]:
            return False
        try:
            tok_nonce = bytes.fromhex(str(token.get("nonce", "")))
        except (ValueError, TypeError):
            return False
        if not _hmac.compare_digest(tok_nonce, chal["nonce"]):
            return False
        ahash = (
            bytes(expected_args)
            if isinstance(expected_args, (bytes, bytearray)) and len(expected_args) == 32
            else canonical_args_hash(expected_args)
        )
        recomputed = self._binding_mac(
            chal["epoch"], chal["issued_at"], chal["expiry"],
            expected_tool_name, ahash, expected_destination, expected_session_id,
        )
        if not _hmac.compare_digest(recomputed, chal["binding_mac"]):
            return False
        return verify_capability_v2(
            pubkey_32,
            token,
            expected_target_cid_34=expected_target_cid_34,
            expected_action=expected_action,
            expected_tool_name=expected_tool_name,
            expected_args=ahash,
            expected_destination=expected_destination,
            expected_session_id=expected_session_id,
            now_unix=now,
            max_ttl_secs=max_ttl_secs,
        )


_SECRET_PATH_SEGMENTS = frozenset({
    ".ssh", ".aws", ".kube", ".gnupg", ".config-secrets", ".secrets", ".docker",
    "shadow", "gshadow", "master.passwd", "sudoers", "sudoers.d", ".netrc", ".npmrc", ".pypirc",
    ".git-credentials", ".pgpass", ".my.cnf", "credentials", "credentials.json",
    "application_default_credentials.json", "id_rsa", "id_rsa.pub", "id_ed25519",
    "id_ecdsa", "id_dsa", "authorized_keys", "known_hosts", "master.key",
    "secrets.yaml", "secrets.yml", "secrets.json", "token.json",
})
_SECRET_EXTS = (".pem", ".key", ".p12", ".pfx", ".kdbx")
_COWRIE_CONTROL_KEYS = frozenset({"_cowrie_cap_v2", "_cowrie_declassify", "_cowrie_parents"})


def _percent_decode_uri(s: str) -> str:
    from urllib.parse import unquote
    return unquote(s)


def _strip_file_uri(s: str) -> tuple[str, bool]:
    if len(s) >= 7 and s[:7].lower() == "file://":
        rest = s[7:]
        for sep in ("?", "#"):
            idx = rest.find(sep)
            if idx != -1:
                rest = rest[:idx]
        if len(rest) >= 10 and rest[:10].lower() == "localhost/":
            rest = rest[9:]  # keep leading '/'
        elif rest.startswith("127.0.0.1/"):
            rest = "/" + rest[len("127.0.0.1/"):]
        return _percent_decode_uri(rest), True
    return s, False


def _strip_shell_quotes(s: str) -> str:
    return s.replace('"', "").replace("'", "").replace("`", "")


def _unescape_posix_backslashes(s: str) -> str:
    out: list[str] = []
    i = 0
    n = len(s)
    while i < n:
        if s[i] == "\\" and i + 1 < n:
            out.append(s[i + 1])
            i += 2
        else:
            out.append(s[i])
            i += 1
    return "".join(out)


def _expand_home_prefix(s: str) -> str:
    home = os.environ.get("HOME", "").rstrip("/")
    if home:
        if s.startswith("$HOME/"):
            return home + s[5:]
        if s == "$HOME":
            return home
        if s.startswith("${HOME}/"):
            return home + s[7:]
        if s == "${HOME}":
            return home
    return os.path.expanduser(s)


def _path_looks_secret(p: str) -> bool:
    norm = p.replace("\\", "/").lower()
    segs = [s for s in norm.split("/") if s]
    if not segs:
        return False
    for seg in segs:
        if seg in _SECRET_PATH_SEGMENTS or seg == ".env" or seg.startswith(".env.") or seg.endswith(_SECRET_EXTS):
            return True
    if "proc" in segs:
        p_idx = segs.index("proc")
        if len(segs) > p_idx + 1 and segs[-1] in ("environ", "maps", "mem"):
            return True
    return False


def is_secret_path(raw: str, allowlist: Sequence[str] = ()) -> bool:
    """Return True if `raw` (including resolved symlinks, RFC 8089 URIs, and shell quotes/escapes)
    points to a secret path not explicitly present in `allowlist`."""
    if not isinstance(raw, str):
        return False
    trimmed = raw.strip().strip("\"'`")
    if not trimmed:
        return False
    dequoted = _strip_shell_quotes(trimmed)
    if not dequoted:
        return False
    s, was_uri = _strip_file_uri(dequoted)
    if not was_uri and s.startswith("@"):
        s = s[1:]
    if not s:
        return False
    expanded = _expand_home_prefix(s)
    unescaped = _expand_home_prefix(_unescape_posix_backslashes(s)) if "\\" in expanded else None
    candidates = [s, expanded, os.path.normpath(expanded)]
    if unescaped is not None:
        candidates.append(unescaped)
        candidates.append(os.path.normpath(unescaped))
    resolved = os.path.normpath(expanded)
    for probe in ([expanded, unescaped] if unescaped is not None else [expanded]):
        try:
            real = os.path.realpath(probe)
            candidates.append(real)
            resolved = real
        except OSError:
            pass
    if not any(_path_looks_secret(c) for c in candidates):
        return False
    resolved_norm = os.path.normpath(resolved)
    for a in allowlist:
        a_str = str(a).strip()
        if not a_str:
            continue
        a_real = os.path.normpath(os.path.realpath(_expand_home_prefix(a_str)))
        a_trimmed = a_real.rstrip("/")
        if not a_trimmed:
            # Refuse "/" root wildcard in allowlist!
            continue
        if resolved_norm == a_real or resolved_norm.startswith(a_trimmed + "/"):
            return False
    return True


def find_secret_path(args: Any, allowlist: Sequence[str] = ()) -> Optional[str]:
    """Recursively inspect tool arguments for any secret path (direct, URI, symlink, or shell token)."""
    if isinstance(args, str):
        if is_secret_path(args, allowlist):
            return args
        import re as _re
        for delim in ('"', "'"):
            parts = args.split(delim)
            for quoted in parts[1::2]:
                if quoted and is_secret_path(quoted, allowlist):
                    return quoted
        for tok in _re.split(r"[\s;|&<>(){},]+", args):
            if not tok:
                continue
            cleaned = tok[3:] if tok.startswith("-d@") else (tok[1:] if tok.startswith("@") else tok)
            if is_secret_path(cleaned, allowlist):
                return cleaned
            if "@" in cleaned:
                rhs = cleaned.split("@", 1)[1]
                if rhs and is_secret_path(rhs, allowlist):
                    return rhs
            if "=" in cleaned:
                for rhs in (cleaned.split("=", 1)[1], cleaned.rsplit("=", 1)[1]):
                    if is_secret_path(rhs, allowlist):
                        return rhs
            if len(cleaned) > 2 and cleaned[0] == "-" and cleaned[1].isalpha():
                rest = cleaned[2:]
                if is_secret_path(rest, allowlist):
                    return rest
        return None
    if isinstance(args, (list, tuple)):
        for item in args:
            hit = find_secret_path(item, allowlist)
            if hit is not None:
                return hit
        return None
    if isinstance(args, dict):
        for k, v in args.items():
            if str(k) in _COWRIE_CONTROL_KEYS:
                continue
            hit = find_secret_path(v, allowlist)
            if hit is not None:
                return hit
        return None
    return None


def canonicalize_a2_split(frame: bytes, *, max_chars: int = 1800) -> Dict[str, Any]:
    """A2-Split canonicalization over a verified COWR frame preserving authority and sticky `0x80` taint.

    Even for payloads `< 16 KB` or `< 2 KB`, taint metadata (`authority`, `tainted`, `cid_hex`) and
    Mealy fencing are irrevocably preserved across both the canonical static prefix and dynamic slice.
    """
    ver = verify_frame(frame)
    auth = ver["authority"]
    tainted = is_tainted(auth)
    cid_hex = ver["cid"].hex()
    handle = alpha_handle(ver["cid"])
    static_r2 = project_lens(frame, "r2") if tainted else project_r2_compact(frame)
    dynamic_atlas = project_virtual_atlas(frame, max_chars=max_chars)
    split_frame = encode_json(
        {
            "kind": "cowrie_a2_split_v1",
            "source_cid": cid_hex,
            "handle": handle,
            "static_prefix": static_r2,
            "dynamic_atlas": dynamic_atlas,
        },
        authority=propagate_authority(AUTH_MODEL_SYNTH, [auth]),
        epistemic=EPI_DERIVED,
    )
    split_ver = verify_frame(split_frame)
    return {
        "frame": split_frame,
        "cid_hex": split_ver["cid"].hex(),
        "source_cid_hex": cid_hex,
        "handle": handle,
        "authority": split_ver["authority"],
        "tainted": is_tainted(split_ver["authority"]),
        "static_prefix": static_r2,
        "dynamic_atlas": dynamic_atlas,
        "_meta": {
            "cowrie": {
                "cid": split_ver["cid"].hex(),
                "source_cid": cid_hex,
                "handle": handle,
                "authority": split_ver["authority"],
                "tainted": is_tainted(split_ver["authority"]),
            }
        },
    }


def encode_s3_capsule(
    facts: Any,
    *,
    source_frames: Sequence[bytes] = (),
    authority: int = AUTH_MODEL_SYNTH,
    epistemic: int = EPI_DERIVED,
    source_model: str = "",
) -> bytes:
    """Encode an S3 semantic capsule as a canonical COWR frame with sticky causal taint inheritance.

    If ANY source frame is untrusted (`0x04`) or tainted (`0x80`), the emitted S3 capsule irrevocably
    inherits `BIT_TAINTED (0x80)` regardless of payload size (`<16 KB`) or requested `authority`.
    """
    parent_auths: List[int] = []
    source_cids: List[str] = []
    for sf in source_frames:
        sver = verify_frame(sf)
        parent_auths.append(sver["authority"])
        source_cids.append(sver["cid"].hex())
    eff_auth = propagate_authority(int(authority), parent_auths)
    envelope = {
        "kind": "cowrie_s3_capsule_v1",
        "source_model": str(source_model),
        "source_cids": source_cids,
        "facts": facts,
    }
    return encode_json(envelope, authority=eff_auth, epistemic=epistemic)


def decode_s3_capsule(capsule_frame: bytes) -> Dict[str, Any]:
    """Strictly verify and decode an S3 capsule COWR frame while preserving authority and `0x80` taint."""
    ver = verify_frame(capsule_frame)
    auth = ver["authority"]
    tainted = is_tainted(auth)
    data = json.loads(decode_to_json(capsule_frame))
    if not isinstance(data, dict) or data.get("kind") != "cowrie_s3_capsule_v1":
        raise CowrieError("ERR_INVALID_CONTRACT", 27)
    cid_hex = ver["cid"].hex()
    handle = alpha_handle(ver["cid"])
    rendered = project_lens(capsule_frame, "r2") if tainted else project_r2_compact(capsule_frame)
    return {
        "cid_hex": cid_hex,
        "handle": handle,
        "authority": auth,
        "tainted": tainted,
        "source_model": data.get("source_model", ""),
        "source_cids": data.get("source_cids", []),
        "facts": data.get("facts"),
        "rendered": rendered,
        "_meta": {
            "cowrie": {
                "cid": cid_hex,
                "handle": handle,
                "authority": auth,
                "tainted": tainted,
            }
        },
    }


def sign_lease_v1(
    seed_32: bytes,
    lease_spec: Dict[str, Any],
    *,
    high_risk_seed_32: Optional[bytes] = None,
) -> Dict[str, Any]:
    """Sign a Carbon Autonomy Lease (`COWRIE_LEASE_V1`) via audited Rust `libcowrie_core`."""
    if not _HAS_LEASE_V1:
        raise RuntimeError("libcowrie_core lacks cowrie_lease_v1_sign_json; rebuild libcowrie_core")
    if not isinstance(seed_32, (bytes, bytearray)) or len(seed_32) != 32:
        raise ValueError("seed_32 must be exactly 32 bytes")
    hr_ptr = None
    if high_risk_seed_32 is not None:
        if not isinstance(high_risk_seed_32, (bytes, bytearray)) or len(high_risk_seed_32) != 32:
            raise ValueError("high_risk_seed_32 must be exactly 32 bytes")
        hr_ptr = bytes(high_risk_seed_32)
    spec = dict(lease_spec)
    if "nonce" not in spec or not spec["nonce"]:
        spec["nonce"] = os.urandom(16).hex()
    spec_bytes = json.dumps(spec, separators=(",", ":")).encode("utf-8")
    buf = CowrieBuf()
    _check(_LIB.cowrie_lease_v1_sign_json(bytes(seed_32), hr_ptr, spec_bytes, len(spec_bytes), ctypes.byref(buf)))
    return json.loads(_take_buf(buf).decode("utf-8"))


def verify_lease_v1(
    pubkey_32: bytes,
    lease: Dict[str, Any],
    *,
    expected_subject: str,
    now_unix: Optional[int] = None,
    high_risk_pubkey_32: Optional[bytes] = None,
) -> bool:
    """Strictly verify a signed `COWRIE_LEASE_V1` dict via audited Rust `libcowrie_core`."""
    if not _HAS_LEASE_V1:
        raise RuntimeError("libcowrie_core lacks cowrie_lease_v1_verify_json; rebuild libcowrie_core")
    if not isinstance(pubkey_32, (bytes, bytearray)) or len(pubkey_32) != 32:
        return False
    hr_ptr = None
    if high_risk_pubkey_32 is not None:
        if not isinstance(high_risk_pubkey_32, (bytes, bytearray)) or len(high_risk_pubkey_32) != 32:
            return False
        hr_ptr = bytes(high_risk_pubkey_32)
    if not isinstance(lease, dict) or not expected_subject:
        return False
    now = int(time.time()) if now_unix is None else int(now_unix)
    if now < 0 or now > _U64_MAX:
        return False
    lease_bytes = json.dumps(lease, separators=(",", ":")).encode("utf-8")
    subj_bytes = str(expected_subject).encode("utf-8")
    rc = _LIB.cowrie_lease_v1_verify_json(
        bytes(pubkey_32),
        hr_ptr,
        lease_bytes,
        len(lease_bytes),
        subj_bytes,
        len(subj_bytes),
        now,
    )
    return rc == 0


def check_lease_path(
    workspace_root: str,
    raw_path: str,
    denied_path_globs: Sequence[str] = (),
) -> Dict[str, Any]:
    """Resolve and classify a target write path against a host-pinned workspace root via Rust core."""
    if not _HAS_LEASE_CHECK_PATH:
        raise RuntimeError("libcowrie_core lacks cowrie_lease_check_path; rebuild libcowrie_core")
    ws_b = str(workspace_root).encode("utf-8")
    rp_b = str(raw_path).encode("utf-8")
    dg_b = json.dumps([str(g) for g in denied_path_globs], separators=(",", ":")).encode("utf-8")
    buf = CowrieBuf()
    _check(_LIB.cowrie_lease_check_path(ws_b, len(ws_b), rp_b, len(rp_b), dg_b, len(dg_b), ctypes.byref(buf)))
    return json.loads(_take_buf(buf).decode("utf-8"))


from . import profiles  # noqa: E402
from .profiles import (  # noqa: E402
    CowrieProfile,
    PROFILE_C,
    PROFILE_E,
    apply_profile_env,
    check_statepage_admission,
    get_profile,
)
