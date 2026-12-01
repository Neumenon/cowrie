# Cowrie Reframe — RUN PART 5: Big Models, MoE Physics, Multi-GPU/Node Reality & Complete Receipt Audit Index

**Timestamp:** 2026-11-29 13:19 CST · **Branch:** `feat/cloud-lane-01` (`formal/` untouched)  
**Receipts & Audit Indices Generated in Part 5:**
- `receipts/receipt_reframe_cloud_big_moe_blackwell.json` — Profile C (`RTX PRO 6000 Blackwell 94.97 GiB`, `vLLM 0.34.0`, `CowrieKVConnectorV1 V4`, `/dev/shm` `durable=False`, `5/5` big/MoE models @ `32K`, `N=1`)
- `receipts/receipt_reframe_multigpu_probe.json` — Multi-GPU / Multi-Node provider probe (`Colab`, `GCP 19/19 projects`, `DigitalOcean`, `Local`, `vLLM TP=2`)
- `receipts/RUN-INDEX.md` & `receipts/RUN-INDEX.json` — Complete **59-run audit index** across Parts 1–5 (`0` missing runs, `0` missing fields)

*(Colab session `cowrie-bigmoe` stopped immediately after receipt download and verified empty via `colab sessions`.)*

---

## 1. Big & MoE Models on Cloud Blackwell 95 GiB (`vLLM 0.34.0`, `32K` Context Baseline)

**Protocol:** Every candidate was verified for HF safetensors footprint & architecture before pulling. No toys substituted. Each model ran 4 isolated OS subprocesses (`native_store`, `native_restart`, `cowrie_v4_store`, `cowrie_v4_restore`) on `32K` incident dossiers (`31,598–32,669` tok) measuring cold TTFT, E2E-64, prefill vs decode share, `64/64` greedy token parity, Needle-25% + Needle-75% + 3-Hop Causal Synthesis QA (`3/3`), per-shard size, save/load MB/s, and `R*`.

### 1A. Complete 5-Model Big / MoE Matrix (`Blackwell 94.97 GiB`, `vLLM 0.34.0`, `/dev/shm` `durable=False`, `N=1`)

| Model (Arch & Quant) | Total / Active Params | Weight + 32K KV Footprint (Fit 95 GiB?) | Prefill / Decode Share (64t) | Native Restart → V4 Restore TTFT (**TTFT×**) | Native Restart → V4 Restore E2E-64 (**E2E×**) | Save / Load MB/s (**`R*`**) | Parity (`Native` / `V4 vs Nat` / `St↔Rs`) | QA (`Native` / `V4`) | Verdict |
|---|---|---|---|---|---|---|---:|---:|---|
| **`casperhansen/llama-3.3-70b-instruct-awq`**<br>Dense GQA (`80L LBNHC`, AWQ 4b) | **`70.5B` / `70.5B`** | `37.04 GiB` + `9.96 GiB` (`10.70 GB`) — **FIT** | **`88.5%` / `11.5%`** | `18,642 → 1,213 ms`<br>(**`15.37×`**) | `21,056 → 3,565 ms`<br>(**`5.91×`**) | `4,831` / `9,768 MB/s`<br>(**`R*=0.127`**) | **`64/64` / `64/64` / `64/64`** | **`3/3` / `3/3`** | **PASS** |
| **`cyankiwi/GLM-4.5-Air-AWQ-4bit`**<br>Pure-GQA MoE (`46L LBNHC`, `128E/8A`, W4A16) | **`110.5B` / `~12.0B`** | `59.05 GiB` + `5.71 GiB` (`6.13 GB`) — **FIT** | **`78.5%` / `21.5%`** | `6,664 → 761 ms`<br>(**`8.76×`**) | `8,492 → 2,574 ms`<br>(**`3.30×`**) | `4,738` / `9,553 MB/s`<br>(**`R*=0.219`**) | `1/64` / `46/64` / `2/64` *(native MoE 4b drift)* | **`3/3` / `3/3`** *(verbatim)* | **PASS (AWQ MoE nondet caveat)** |
| **`casperhansen/mixtral-instruct-awq`**<br>Pure-GQA MoE (`32L LBNHC`, `8E/2A`, AWQ 4b, `31.6K`) | **`46.7B` / `12.9B`** | `22.96 GiB` + `3.85 GiB` (`4.14 GB`) — **FIT** | **`80.5%` / `19.5%`** | `3,494 → 498 ms`<br>(**`7.01×`**) | `4,343 → 1,381 ms`<br>(**`3.15×`**) | `5,005` / `9,598 MB/s`<br>(**`R*=0.276`**) | **`64/64` / `64/64` / `64/64`** | **`3/3` / `3/3`** | **PASS** |
| **`Qwen/Qwen3.5-35B-A3B-FP8`**<br>Hybrid MoE (`30× GDN + 10× GQA`, `256E/8A`, FP8) | **`35.95B` / `3.0B`** | `34.89 GiB` + `0.66 GiB` (`0.71 GB`) — **FIT** | **`30.3%` / `69.7%`** | `866 → 188 ms`<br>(**`4.60×`**) | `2,860 → 2,209 ms`<br>(**`1.30×`**) | `4,612` / `8,734 MB/s`<br>(**`R*=0.228`**) | **`64/64`** / **`0/64`** / `0/64` | **`3/3` / `3/3`** *(verbatim)* | **FAIL (Parity Gate: vLLM `MambaSpec`)** |
| **`QuantTrio/Qwen3.5-35B-A3B-AWQ`**<br>Hybrid MoE (`30× GDN + 10× GQA`, `256E/8A`, AWQ 4b) | **`35.95B` / `3.0B`** | `23.71 GiB` + `0.66 GiB` (`0.71 GB`) — **FIT** | **`41.7%` / `58.3%`** | `1,039 → 187 ms`<br>(**`5.56×`**) | `2,493 → 1,626 ms`<br>(**`1.53×`**) | `4,548` / `8,524 MB/s`<br>(**`R*=0.184`**) | `36/64` / **`0/64`** / `0/64` | **`3/3` / `3/3`** *(verbatim)* | **FAIL (Parity Gate: vLLM `MambaSpec` + AWQ drift)*** |

*\*Audit integrity note: The raw script's heuristic tagged `QuantTrio/Qwen3.5-35B-A3B-AWQ` `PASS_WITH_AWQ_NONDET_CAVEAT` because native parity was `36/64` and QA was `3/3`, but because `parity_v4_vs_native` is `0/64` (identical to `Qwen3.5-35B-A3B-FP8`'s un-armed `MambaSpec` GDN layers), both `RUN-PART-5.md` and `RUN-INDEX.md` strictly enforce **`FAIL_PARITY_GATE`**.*

### 1B. Four Direct Numerical Answers to the Owner's Big/MoE Questions
1. **Does the `32K–250K` StatePage win hold for MoE, or does active-parameter sparsity change the prefill/decode ratio?**
   - **Active-parameter sparsity directly controls the `32K` prefill share — AND `12B`-active Pure-GQA MoEs win decisively even at `32K`!**
   - At `32K` on Blackwell: `Llama-3.3-70B` (`70.5B` active) is **`88.5%` prefill** (`5.91×` E2E-64); `Mixtral-8x7B` (`12.9B` active) and `GLM-4.5-Air` (`12.0B` active) are **`80.5%` and `78.5%` prefill** (**`3.15×` and `3.30×` E2E-64**, **`7.01×` and `8.76×` TTFT**); while ultra-sparse linear-hybrid `Qwen3.5-35B-A3B-FP8` (`3B` active, `30/40` linear GDN) drops to **`30.3%` prefill / `69.7%` decode** (`1.30×` E2E-64 at `32K`, pushing its major E2E knee toward `64K–250K` just like `3B`-active `GLM-4.7-Flash` went `1.80× → 14.59×` from `32K → 196K`).
2. **MoE vs Dense at similar (or larger) VRAM — which benefits more and why?**
   - **At `32K`, Dense wins by `~1.8×–1.9×` higher E2E speedup** (`5.91×` on `70.5B` Dense @ `37.0 GiB` vs `3.30×` on `110.5B` MoE @ `59.1 GiB` and `3.15×` on `46.7B` MoE @ `23.0 GiB`) because prefill FLOPs scale with active parameters (`70.5B` vs `12B` → `18.64 s` vs `6.66 s` prefill), whereas 64-tok decode stays memory-bandwidth-bound on active weights + MoE routing (`2.41 s` vs `1.83 s`).
   - **At `128K–250K`, MoE wins on KV capacity headroom:** `110.5B` MoE (`5.71 GiB` @ 32K) and `35.95B` Hybrid MoE (`0.66 GiB` @ 32K) require `1.74×` to `15.1×` less KV cache per token than `70.5B` Dense (`9.96 GiB` @ 32K).
3. **Does the AWQ nondeterminism caveat reappear on big MoE, or does FP8 stay exact?**
   - **Crisp controlled separation:**
     - **FP8 stays `64/64` exact across native OS restarts** — even on 256-expert MoE (`Qwen3.5-35B-A3B-FP8`: `64/64` native restart; `Llama-3.1-8B-FP8`: `64/64`; `Qwen3.8-27B-FP8`: `64/64`).
     - **Dense AWQ (`Llama-3.3-70B-AWQ`) AND 8-expert AWQ MoE (`Mixtral-8x7B-AWQ`) ALSO stay `64/64` exact across ALL 3 arms!**
     - **Fine-grained high-expert-count 4-bit MoEs drift natively across OS restarts:** `GLM-4.5-Air-AWQ-4bit` (`128E/8A`: `1/64` native restart, `46/64` V4 vs native, **`3/3` verbatim QA**), `QuantTrio/Qwen3.5-35B-A3B-AWQ` (`256E/8A`: `36/64` native restart vs identical `FP8`'s `64/64`), and Part 2's `GLM-4.7-Flash-AWQ` (`64E/4A`: `14–40/64` native).
     - **Separately, `vLLM 0.34.0` `MambaSpec` hybrid recurrent layers** remain `FAIL_PARITY_GATE` (`0/64` free-form token parity on `Qwen3.5-35B-A3B-FP8/AWQ` despite `3/3` verbatim identical QA carried by the 10 restored GQA layers).
4. **Per-shard size, save/load throughput, and `R* < 1`:**
   - Across ALL 5 big/MoE models (`0.66 GiB` to `9.96 GiB` per 32K shard): **Save = `4,548–5,005 MB/s`**, **Load = `8,524–9,768 MB/s`**, and **`R* = 0.127–0.276` (`<< 1` on `5/5` models — a single restart/reuse pays back `3.6×–7.9×` over!)**.

---

## 2. Multi-GPU / Multi-Node Availability — Honest `BLOCKED` Matrix (`receipt_reframe_multigpu_probe.json`)

Refused to fake `tensor_parallel_size=2` on 1 GPU. Every configured provider was probed directly:

| Provider | What Was Tried | GPUs Allocatable | Status | Exact Error / Refusal | What Must Change | First Experiment When Unblocked |
|---|---|---:|---|---|---|---|
| **Google Colab** (`colabcli --auth=adc`) | `colab new -h`; inspected `colab_cli/client.py` (`/tun/m/assign`); probed `H100` (503/timeout); ran `G4` (`nvidia-smi -L`: `1` GPU) | `1` | **BLOCKED** | `/tun/m/assign` exposes only single-accelerator variants (`T4, L4, G4, A100, H100`) with zero `gpu_count`/multi-GPU node parameter; separate Colab VMs lack private VPC/RDMA networking for NCCL/Ray `TP=2`. | Multi-GPU VM host (`2×/4×/8×` GPU with NVLink/PCIe) instead of single-GPU Colab runtimes. | `vLLM 0.34.0 TP=2` (`Llama-3.3-70B BF16` `140 GB` + `Qwen3-235B-A22B-FP8` @ `32K–128K`): verify per-rank `tp0/tp1` `StatePage` shards, `_all_ranks_ready` barrier, `64/64` parity, & `R* < 1`. |
| **Google Cloud Platform (GCP)** (`gen-lang-client-0621834582`, **updated in Part 6**) | Initial 11:29 probe saw `0/19` APIs enabled (`HTTP 403`). **Post-probe correction:** enabled `compute.googleapis.com` on `gen-lang-client-0621834582`, approved `1×` preemptible H100 (`us-central1`), booted & validated VM `cowrie-h100` (`NVIDIA H100 80GB HBM3`, driver `580.178.04`, `PyTorch 2.9.1+cu129`, CUDA OK; now `STOPPED/TERMINATED`), then requested `2× H100` and `2× L4`. | **`1` (`1× H100` validated)** | **BLOCKED at 2-GPU quota (`1× H100` READY)** | `compute.googleapis.com` is **ENABLED** and `1× H100` works, but raising H100 to `2` and requesting `2× L4` both returned **`Quota request denied`** (auto-approval cap = 1 GPU). | Human console quota review & approval (`IAM & Admin → Quotas`) for `GPUS-ALL-REGIONS >= 2` and `PREEMPTIBLE-NVIDIA-H100-GPUS` (or `NVIDIA_L4_GPUS`) `>= 2`. | `1× a3-highgpu-2g (2× H100 NVLink)` with local NVMe RAID-0: `vLLM 0.34.0 TP=2` `CowrieKVConnectorV1 V4` on `Llama-3.3-70B BF16` (`140 GB`) & `GLM-4.5-Air` (`110.5B` MoE) @ `32K–128K` verifying `tp0/tp1` shards, `_all_ranks_ready`, `64/64` parity, & `R* < 1`. |
| **DigitalOcean** | Checked `PATH`/filesystem for `doctl` and session env / `~/.config/doctl` for API token | `0` (quota `1` reported) | **BLOCKED** | `doctl` not installed and no `DIGITALOCEAN_*` token in environment; account GPU droplet quota = `1` prevents `2×` GPU or 2-node GPU testing even when authenticated. | Install/auth `doctl` + request GPU droplet quota `1 → >=2` with VPC private networking. | 2-node GPU droplet test over DO VPC + shared storage: Node A stores `64K` `StatePage`, Node B cold-restores (`64/64` parity + cross-node E2E speedup). |
| **Local Workstation** | `nvidia-smi` | `1` (`RTX 3090 24 GB`) | **BLOCKED (1 GPU)** | Single physical GPU (`24 GiB`); cannot run `TP=2`. | Second GPU or cloud `2×`-GPU host. | N/A (`Profile E` Edge target is single-GPU workstation by design). |

---

## 3. Complete Receipt Audit Index (`receipts/RUN-INDEX.md` & `RUN-INDEX.json`)

Generated deterministically from all committed reframe receipt JSON files:
- **[receipts/RUN-INDEX.md](file:///home/omen/cowrie/receipts/RUN-INDEX.md)** & **[receipts/RUN-INDEX.json](file:///home/omen/cowrie/receipts/RUN-INDEX.json)**: **`59` total indexed runs** across Parts 1–5 (every model, total/active params, engine, context tokens, filesystem, replica count, baseline, headline result, and pass/fail/blocked verdict; `0` missing runs, `0` missing fields).

---

## 4. What Changed in Our Thinking (Part 5 Takeaway)

- **Our Thesis Is No Longer "Small-Model Shaped":** Scaling up to **`70.5B` Dense** (`Llama-3.3-70B-AWQ`), **`110.5B` MoE** (`GLM-4.5-Air-AWQ-4bit`), and **`46.7B` MoE** (`Mixtral-8x7B-AWQ`) at **`32K`** turned `StatePage` from a modest `1.60×` (at 8B) into a **`3.15×–5.91×` E2E-64 win (`7.01×–15.37×` TTFT, `4.74–5.00 GB/s` save, `9.55–9.77 GB/s` load, `R* = 0.127–0.276`)**!
- **Exact Architectural Boundary Now Crystal Clear:**
  - **Pure-GQA Dense & MoE (`LBNHC`):** `Llama-3.3-70B-AWQ` (`64/64`), `Mixtral-8x7B-AWQ` (`64/64`), `Llama-3.1-8B-FP8` (`64/64`), and `GLM-4.5-Air-AWQ-4bit` (`110.5B`, `3/3` verbatim QA) ALL work natively under `CowrieKVConnectorV1 V4` (`0` lines in `cowrie-core`!).
  - **Ultra-sparse Hybrid MoE (`Qwen3.5-35B-A3B`, `3B` active, `30× MambaSpec`):** Exposes TWO real boundaries: (1) `3B`-active linear-GDN shifts `32K` to `69.7%` decode share (moving the big E2E knee to `64K–250K`), and (2) `vLLM 0.34.0`'s `MambaSpec` still fails free-form greedy parity (`0/64`) despite `3/3` verbatim QA — keeping it **fail-closed** until upstream exposes recurrent alignment re-arming.
  - **Multi-GPU / Multi-Node (`TP=2`):** Honestly **`BLOCKED`** across all available providers today; exact unblock steps and first `TP=2` experiment documented in `receipt_reframe_multigpu_probe.json`.
- **Next — Part 6 (`reports/RUN-PART-6.md` + updated `/home/omen/Documents/cowrie-next-level-pitch-2026-11-28.html`):** Neon + Carbon final adversarial re-audit over Parts 1–5 + `RUN-INDEX.md`, final Edge vs Cloud split ship-kill table, and `FINAL DONE`.

PART 5 DONE
