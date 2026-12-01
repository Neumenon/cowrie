#!/usr/bin/env python3
"""Offline EvidenceBundle + TrustBundle + `cowrie verify-bundle` CLI test suite (v1.3)."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "python"))

import cowrie
from cowrie import evidence

CARGO_TARGET = Path(os.environ.get("CARGO_TARGET_DIR", "/tmp/cowrie-cargo-target"))
COWRIE_BIN = CARGO_TARGET / "release" / "cowrie"


def _make_wal_bytes(tmp: Path, payloads: list[dict]) -> tuple[bytes, int, int, str]:
    wal_path = tmp / "audit.cwwal"
    if wal_path.exists():
        wal_path.unlink()
    wal = cowrie.Wal(str(wal_path), recover_torn_tail=False)
    try:
        for p in payloads:
            fr = cowrie.encode_json(p, authority=cowrie.AUTH_VERIFIED_TOOL, epistemic=cowrie.EPI_OBSERVED)
            wal.append_frame(fr, fsync=True)
    finally:
        wal.close()
    raw = wal_path.read_bytes()
    # Record hash of last record is final 32 bytes of raw WAL
    head_hash_hex = raw[-32:].hex()
    return raw, 0, len(payloads), head_hash_hex


def _build_valid_bundle(tmp: Path):
    root_seed = bytes([0x11] * 32)
    root_pk = cowrie.ed25519_pubkey(root_seed)

    kid1_seed = bytes([0x22] * 32)
    kid1_pk = cowrie.ed25519_pubkey(kid1_seed)

    kid2_seed = bytes([0x33] * 32)
    kid2_pk = cowrie.ed25519_pubkey(kid2_seed)

    trust_bundle = evidence.sign_trust_bundle(
        root_seed,
        {
            "tenant_id": "tenant-acme",
            "revocation_epoch": 7,
            "issued_at": 1796001000,
            "keys": [
                {
                    "kid": "kid-2026-q3",
                    "pubkey": kid1_pk.hex(),
                    "state": "historical_only",
                    "valid_from": 1790000000,
                    "valid_until": 1796000500,
                    "revoked_at": 0,
                },
                {
                    "kid": "kid-2026-q4",
                    "pubkey": kid2_pk.hex(),
                    "state": "active_sign",
                    "valid_from": 1796000000,
                    "valid_until": 0,
                    "revoked_at": 0,
                },
            ],
            "revoked_sessions": [],
            "revoked_nodes": [],
        },
    )
    assert evidence.verify_trust_bundle(trust_bundle, root_pk)

    wal_raw, base_seq, next_seq, head_hash = _make_wal_bytes(
        tmp,
        [
            {"event": "tool_request", "tool": "deploy_prod", "seq": 0},
            {"event": "approval_granted", "approval_id": "apr-001", "seq": 1},
            {"event": "tool_executed", "status": "ok", "seq": 2},
        ],
    )
    seg = evidence.encode_cwwal_segment_record(
        node_id="proxy-us-east-1",
        segment_index=0,
        base_seq=base_seq,
        next_seq=next_seq,
        head_hash_hex=head_hash,
        raw_wal_bytes=wal_raw,
    )

    tainted_frame = cowrie.encode_json(
        {"doc": "external webhook payload"},
        authority=cowrie.AUTH_UNTRUSTED_EXT,
        epistemic=cowrie.EPI_OBSERVED,
    )
    target_cid = cowrie.verify_frame(tainted_frame)["cid"]

    args1 = {"cmd": "systemctl reload worker", "dry_run": False}
    tok1 = cowrie.sign_capability_v2(
        kid1_seed,
        target_cid,
        "shell_exec",
        "run_shell",
        args1,
        "prod-cluster-a",
        "sess-001",
        issued_at_unix=1796000100,
        expiry_unix=1796000220,
        nonce_16=bytes([0xA1] * 16),
    )

    args2 = {"path": "/srv/app/config.yaml", "mode": "0640"}
    tok2 = cowrie.sign_capability_v2(
        kid2_seed,
        target_cid,
        "fs_write",
        "write_file",
        args2,
        "prod-cluster-a",
        "sess-002",
        issued_at_unix=1796000600,
        expiry_unix=1796000720,
        nonce_16=bytes([0xB2] * 16),
    )

    approvals = [
        {
            "approval_id": "apr-001",
            "request_id": "req-001",
            "decision": "allow",
            "mode": "hitl",
            "approver_sub": "alice@acme.example",
            "policy_version_sha": "c" * 64,
            "justification": "Verified change ticket CHG-1042",
            "decided_at": 1796000100,
            "kid": "kid-2026-q3",
            "token": tok1,
            "args": args1,
        },
        {
            "approval_id": "apr-002",
            "request_id": "req-002",
            "decision": "break_glass",
            "mode": "break_glass",
            "approver_sub": "oncall@acme.example",
            "policy_version_sha": "c" * 64,
            "justification": "Incident INC-991 mitigation",
            "decided_at": 1796000600,
            "kid": "kid-2026-q4",
            "token": tok2,
            "args": args2,
        },
        {
            "approval_id": "apr-003",
            "request_id": "req-003",
            "decision": "deny",
            "mode": "auto",
            "approver_sub": "policy-engine",
            "policy_version_sha": "c" * 64,
            "justification": "Blocked by policy rule deny-curl-exfil",
            "decided_at": 1796000650,
        },
    ]

    bundle = evidence.pack_evidence_bundle(
        bundle_id="bndl-20261130-001",
        tenant_id="tenant-acme",
        time_range={"start": 1796000000, "end": 1796001000},
        trust_bundle=trust_bundle,
        cwwal_segments=[seg],
        approvals=approvals,
        signer_seed_32=kid2_seed,
        signer_kid="kid-2026-q4",
        issued_at=1796001000,
        anchor_min_next_seq=3,
        anchor_head_hash_hex=head_hash,
    )
    return {
        "root_seed": root_seed,
        "root_pk": root_pk,
        "kid1_seed": kid1_seed,
        "kid2_seed": kid2_seed,
        "trust_bundle": trust_bundle,
        "seg": seg,
        "approvals": approvals,
        "bundle": bundle,
        "head_hash": head_hash,
    }


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="cowrie_evidence_test_") as td:
        tmp = Path(td)
        fx = _build_valid_bundle(tmp)
        bundle = fx["bundle"]
        root_pk = fx["root_pk"]

        # 1. Valid bundle verifies offline in Python C-ABI AND native CLI
        rep = evidence.verify_evidence_bundle(bundle, root_pk)
        assert rep["ok"] is True
        assert rep["bundle_id"] == "bndl-20261130-001"
        assert rep["tenant_id"] == "tenant-acme"
        assert rep["trust_bundle_epoch"] == 7
        assert rep["wal_segments_verified"] == 1
        assert rep["wal_records_verified"] == 3
        assert rep["approvals_verified"] == 3
        assert rep["cap_v2_signatures_verified"] == 2
        merkle = bytes.fromhex(rep["cwrf_merkle_root"])
        rep2 = evidence.verify_evidence_bundle(bundle, root_pk, expected_merkle_root=merkle)
        assert rep2 == rep

        bundle_file = tmp / "evidence.cwrf"
        bundle_file.write_bytes(bundle)
        pub_file = tmp / "tenant_root.pub"
        pub_file.write_text(root_pk.hex() + "\n", encoding="utf-8")

        cli = subprocess.run(
            [
                str(COWRIE_BIN),
                "verify-bundle",
                str(bundle_file),
                "--root-key",
                str(pub_file),
                "--expected-merkle",
                merkle.hex(),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        cli_rep = json.loads(cli.stdout)
        assert cli_rep == rep

        # 2. Wrong root key MUST fail closed
        wrong_pk = cowrie.ed25519_pubkey(bytes([0x99] * 32))
        try:
            evidence.verify_evidence_bundle(bundle, wrong_pk)
            raise AssertionError("wrong root key must fail")
        except cowrie.CowrieError as e:
            assert e.code == "ERR_AUTH_MAC_MISMATCH", e

        bad_cli = subprocess.run(
            [str(COWRIE_BIN), "verify-bundle", str(bundle_file), "--root-key", wrong_pk.hex()],
            capture_output=True,
            text=True,
        )
        assert bad_cli.returncode == 1

        # 3. Tampered args (args_hash mismatch) MUST fail closed
        bad_approvals = [dict(a) for a in fx["approvals"]]
        bad_approvals[0] = dict(bad_approvals[0], args={"cmd": "rm -rf /", "dry_run": False})
        tampered_args_bundle = evidence.pack_evidence_bundle(
            bundle_id="bndl-tampered-args",
            tenant_id="tenant-acme",
            time_range={"start": 1796000000, "end": 1796001000},
            trust_bundle=fx["trust_bundle"],
            cwwal_segments=[fx["seg"]],
            approvals=bad_approvals,
            signer_seed_32=fx["kid2_seed"],
            signer_kid="kid-2026-q4",
            issued_at=1796001000,
        )
        try:
            evidence.verify_evidence_bundle(tampered_args_bundle, root_pk)
            raise AssertionError("tampered args must fail")
        except cowrie.CowrieError as e:
            assert e.code == "ERR_AUTH_MAC_MISMATCH", e

        # 4. Token signed after key revoked_at MUST fail closed
        revoked_tb = evidence.sign_trust_bundle(
            fx["root_seed"],
            {
                "tenant_id": "tenant-acme",
                "revocation_epoch": 8,
                "issued_at": 1796001000,
                "keys": [
                    {
                        "kid": "kid-2026-q3",
                        "pubkey": cowrie.ed25519_pubkey(fx["kid1_seed"]).hex(),
                        "state": "revoked",
                        "valid_from": 1790000000,
                        "valid_until": 0,
                        "revoked_at": 1796000050,  # BEFORE tok1.issued_at (1796000100)!
                    },
                    {
                        "kid": "kid-2026-q4",
                        "pubkey": cowrie.ed25519_pubkey(fx["kid2_seed"]).hex(),
                        "state": "active_sign",
                        "valid_from": 1796000000,
                        "valid_until": 0,
                        "revoked_at": 0,
                    },
                ],
                "revoked_sessions": [],
                "revoked_nodes": [],
            },
        )
        revoked_bundle = evidence.pack_evidence_bundle(
            bundle_id="bndl-revoked-key",
            tenant_id="tenant-acme",
            time_range={"start": 1796000000, "end": 1796001000},
            trust_bundle=revoked_tb,
            cwwal_segments=[fx["seg"]],
            approvals=fx["approvals"],
            signer_seed_32=fx["kid2_seed"],
            signer_kid="kid-2026-q4",
            issued_at=1796001000,
        )
        try:
            evidence.verify_evidence_bundle(revoked_bundle, root_pk)
            raise AssertionError("token signed after revoked_at must fail")
        except cowrie.CowrieError as e:
            assert e.code == "ERR_AUTH_MAC_MISMATCH", e

        # 5. Replayed capability nonce within same bundle MUST fail closed
        dup_approvals = [fx["approvals"][0], fx["approvals"][0]]
        dup_bundle = evidence.pack_evidence_bundle(
            bundle_id="bndl-dup-nonce",
            tenant_id="tenant-acme",
            time_range={"start": 1796000000, "end": 1796001000},
            trust_bundle=fx["trust_bundle"],
            cwwal_segments=[fx["seg"]],
            approvals=dup_approvals,
            signer_seed_32=fx["kid2_seed"],
            signer_kid="kid-2026-q4",
            issued_at=1796001000,
        )
        try:
            evidence.verify_evidence_bundle(dup_bundle, root_pk)
            raise AssertionError("duplicate nonce in bundle must fail")
        except cowrie.CowrieError as e:
            assert e.code == "ERR_AUTH_MAC_MISMATCH", e

        # 6. Silent WAL rollback below anchor_min_next_seq MUST fail closed
        rollback_bundle = evidence.pack_evidence_bundle(
            bundle_id="bndl-rollback",
            tenant_id="tenant-acme",
            time_range={"start": 1796000000, "end": 1796001000},
            trust_bundle=fx["trust_bundle"],
            cwwal_segments=[fx["seg"]],
            approvals=fx["approvals"],
            signer_seed_32=fx["kid2_seed"],
            signer_kid="kid-2026-q4",
            issued_at=1796001000,
            anchor_min_next_seq=4,  # seg only has next_seq=3!
        )
        try:
            evidence.verify_evidence_bundle(rollback_bundle, root_pk)
            raise AssertionError("WAL rollback below anchor must fail")
        except cowrie.CowrieError as e:
            assert e.code == "ERR_ROOT_MISMATCH", e

        # 7. Bit-flipped shard MUST fail closed
        mut = bytearray(bundle)
        mut[len(mut) // 2] ^= 0x01
        try:
            evidence.verify_evidence_bundle(bytes(mut), root_pk)
            raise AssertionError("bit-flipped bundle must fail")
        except cowrie.CowrieError:
            pass

    print("ALL EVIDENCE BUNDLE TESTS PASSED (7/7 scenarios: offline CLI + Python C-ABI + tamper/revocation/replay/rollback)")


if __name__ == "__main__":
    main()
