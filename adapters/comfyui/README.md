# Cowrie Custom Nodes for ComfyUI (`v1.3.0`)

ComfyUI custom nodes bringing canonical `CWSP` conditioning caching, `R0–R2-Compact` prompt lenses, and `0x80` + `Ed25519` Capability V2 (`COWRIE_CAP_V2`) workflow gating into ComfyUI graphs.

## Install

```bash
pip install cowrie-ai==1.3.0
ln -s "$(pwd)/adapters/comfyui" /path/to/ComfyUI/custom_nodes/cowrie-comfyui
```

Published on PyPI (`cowrie-ai==1.3.0`) and [GitHub Releases (`v1.3.0`)](https://github.com/OmenWorks/cowrie/releases/tag/v1.3.0).

## Nodes Included

1. **`Cowrie Canonical Conditioning Cache (CWSP)`** — Replaces `CLIPTextEncode` with a canonical `COWR` CID + 16 KB `CWSP` NVMe shard cache so ComfyUI restarts and seed/sampler iterations reuse text-encoder outputs immediately (key-order invariant).
2. **`Cowrie Workflow Trust Gate (0x80 + Ed25519)`** — Blocks tainted `net_exfil` / `fs_write` / `shell_exec` actions from untrusted community workflows unless accompanied by a single-use RFC 8032 `Ed25519` Capability V2 token (`cowrie cap-sign`).
3. **`Cowrie Prompt Lens (R0–R2-Compact)`** — Projects large JSON metadata/annotations into compact, Mealy-fenced LLM/VLM prompt blocks.
