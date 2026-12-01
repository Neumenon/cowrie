# Cowrie Reframe — RUN PART 2: Live 32K–250K Scaling Curves & Write-Path Fix Proof (Edge Local vs Cloud Blackwell)

**Timestamp:** 2026-11-29 10:42 CST · **Branch:** `feat/cloud-lane-01` (`formal/` untouched)  
**Receipts Generated in Part 2:**
- `receipts/receipt_reframe_edge_32k_250k_3090.json` — Profile E (`RTX 3090 24 GB`, `llama.cpp`, `btrfs` NVMe, `13/13` cells across `32K / 64K / 128K / 250K`)
- `receipts/receipt_reframe_cloud_write_fork_epyc.json` — Profile C (`AMD EPYC 9B45 48 vCPU`, `overlayfs` vs `/dev/shm` native `durable=True/False` + post-`fork()` SHA-NI pool fix)
- `receipts/receipt_reframe_cloud_32k_250k_blackwell.json` — Profile C (`RTX PRO 6000 Blackwell 95 GiB`, `vLLM 0.34.0`, `GLM-4.7-Flash-AWQ`, paired 4K write-path fix + `32K / 64K / 128K / 196K` cross-restart + HBM eviction check)

---

## 1. Profile E (Edge / Local Workstation — RTX 3090 24 GB, `llama.cpp`, `btrfs` NVMe, `N=1`)

**Baseline:** Cold full prefill + greedy decode (`64` tok & `128–256` tok) vs Cowrie `StatePage` cold NVMe verified (`POSIX_FADV_DONTNEED` + SHA-NI Merkle) and warm verified restore. **Result: `13/13` PASS — `100%` exact greedy parity (`64/64` and `128/128–256/256`, `KL = 0.00e+00`) across all 4 models and all contexts up to `250,000` tokens!**

| Model & Arch (`RTX 3090 24 GB`, `btrfs`) | Context / KV | State Size | Cold Prefill | Save `durable=True` (`R*`) | Cold NVMe Verified Restore | **TTFT Speedup (Cold / Warm)** | **E2E-64 Speedup (Cold / Warm)** | **E2E-128/256 (Cold)** | Greedy Parity (`KL`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| **`Qwen3.5-9B` Hybrid** (GDN+GQA) | `32,768` / `q4` | `355.3 MB` | `8,867 ms` | `591 ms` (`601 MB/s`, **`R*=0.07`**) | `116 ms` (`49 ms` warm) | `76.7×` / `181.3×` | **`12.09×` / `13.20×`** | `4.16×` (256t) | `64/64`, `256/256` (`0.00`) |
| **`Qwen3.5-9B` Hybrid** | `65,536` / `q4` | `658.0 MB` | `20,154 ms` | `1,165 ms` (`565 MB/s`, **`R*=0.06`**) | `263 ms` (`92 ms` warm) | `76.6×` / `219.8×` | **`19.75×` / `23.74×`** | `6.85×` (256t) | `64/64`, `256/256` (`0.00`) |
| **`Qwen3.5-9B` Hybrid** | `131,072` / `q4` | `1,263.3 MB` | `50,619 ms` | `2,189 ms` (`577 MB/s`, **`R*=0.04`**) | `405 ms` (`165 ms` warm) | `124.9×` / `306.4×` | **`35.33×` / `42.41×`** | `11.97×` (256t) | `64/64`, `256/256` (`0.00`) |
| **`Qwen3.5-9B` Hybrid** | **`250,000` / `q4`** | **`2,361.7 MB`** | **`132,299 ms` (`132.3 s`)** | `3,047 ms` (`775 MB/s`, **`R*=0.02`**) | **`753 ms`** (`313 ms` warm) | **`175.6×` / `422.3×`** | **`58.98×` / `73.01×`** | **`35.97×`** (128t) | **`64/64`, `128/128` (`0.00`)** |
| **`Qwen3.5-4B` Hybrid** | `32,768` / `q4` | `355.3 MB` | `6,326 ms` | `1,997 ms` (`178 MB/s`* , `R*=0.33`) | `230 ms` (`49 ms` warm) | `27.5×` / `129.4×` | **`9.37×` / `12.56×`** | `3.80×` (256t) | `64/64`, `256/256` (`0.00`) |
| **`Qwen3.5-4B` Hybrid** | `131,072` / `q4` | `1,263.3 MB` | `40,222 ms` | `1,735 ms` (`728 MB/s`, **`R*=0.04`**) | `386 ms` (`163 ms` warm) | `104.2×` / `246.2×` | **`32.63×` / `39.67×`** | `11.35×` (256t) | `64/64`, `256/256` (`0.00`) |
| **`Qwen3.5-4B` Hybrid** | **`250,000` / `q4`** | **`2,361.7 MB`** | **`113,581 ms` (`113.6 s`)** | `8,347 ms` (`283 MB/s`* , **`R*=0.07`**) | **`720 ms`** (`307 ms` warm) | **`157.7×` / `370.1×`** | **`56.23×` / `70.57×`** | **`34.73×`** (128t) | **`64/64`, `128/128` (`0.00`)** |
| **`LFM2.5-8B-A1B` Hybrid** (non-Qwen) | `32,768` / `f16` | `403.3 MB` | `3,865 ms` | `578 ms` (`698 MB/s`, **`R*=0.15`**) | `132 ms` (`55 ms` warm) | `29.4×` / `70.5×` | **`12.34×` / `16.03×`** | `5.21×` (256t) | `64/64`, `256/256` (`0.00`) |
| **`LFM2.5-8B-A1B` Hybrid** (non-Qwen) | `65,536` / `f16` | `806.4 MB` | `7,606 ms` | `986 ms` (`818 MB/s`, **`R*=0.13`**) | `257 ms` (`113 ms` warm) | `29.6×` / `67.3×` | **`16.15×` / `22.87×`** | `7.49×` (256t) | `64/64`, `256/256` (`0.00`) |
| **`Qwen2.5-7B` Dense GQA** | `32,768` / `f16` | `1,879.4 MB` | `9,898 ms` | `3,624 ms` (`519 MB/s`, `R*=0.39`) | `540 ms` (`217 ms` warm) | `18.3×` / `45.7×` | **`9.63×` / `13.52×`** | `4.48×` (256t) | `64/64`, `256/256` (`0.00`) |
| **`Qwen2.5-7B` Dense GQA** | `32,768` / `q4` | `528.9 MB` | `9,537 ms` | `740 ms` (`715 MB/s`, **`R*=0.08`**) | `163 ms` (`71 ms` warm) | `58.6×` / `133.9×` | **`10.29×` / `11.34×`** | `3.65×` (256t) | `64/64`, `256/256` (`0.00`) |
| **`Qwen2.5-7B` Dense GQA** | `65,536` / `f16` | `3,758.9 MB` | `26,681 ms` | `6,831 ms` (`550 MB/s`, `R*=0.27`) | `1,146 ms` (`469 ms` warm) | `23.3×` / `56.8×` | **`14.72×` / `22.84×`** | `10.96×` (128t) | `64/64`, `128/128` (`0.00`) |
| **`Qwen2.5-7B` Dense GQA** | `131,072` / `q4` | `2,115.5 MB` | `87,164 ms` | `4,420 ms` (`479 MB/s`, **`R*=0.05`**) | `616 ms` (`253 ms` warm) | `141.6×` / `344.7×` | **`32.65×` / `37.54×`** | `18.88×` (128t) | `64/64`, `128/128` (`0.00`) |

*\*Empirical confirmation of Carbon Law 3 (`NF6` consumer NVMe post-SLC dip): right after multi-GB writes, `btrfs` dipped to `178–283 MB/s` on `Qwen3.5-4B` — yet at `32K–250K`, even at `283 MB/s`, `R*` stayed `0.07–0.33` (`< 1` reuse pays back!).*

---

## 2. Profile C (Cloud Blackwell G4 95 GiB — `vLLM 0.34.0`, `GLM-4.7-Flash-AWQ` MLA, `N=1`)

### 2A. Cloud Write-Path & Post-`fork()` Proof (`AMD EPYC 9B45 48 vCPU`, `679.18 MB` 3-shard MLA)
- **`overlayfs` (`durable=True` vs `durable=False`):** `3T` wall jumps from `2,094.15 ms` (`324.3 MB/s`) to **`97.85 ms` (`6,941.3 MB/s` = `21.4×` faster)**; raw `O_DIRECT` ceiling remains **`338.8 MB/s`** (confirming `D1` for persistent container `overlayfs`).
- **`tmpfs /dev/shm` (`87 GiB` available on `176.9 GiB` RAM VM):** `3T` `durable=False` hits **`77.98 ms` (`8,709.2 MB/s` = `26.9×` faster than `overlayfs` `durable=True`)**!
- **48-vCPU Post-`fork()` SHA-NI Pool Fix (`COWRIE_FORK_POOL_REINIT=1`):** Legacy `9.84×–11.80×` cliff (`87.5–124.6 ms`) drops to **`12.8–15.7 ms` (`6.81×–7.97×` speedup, `100%` Merkle parity)** across all 3 geometries.

### 2B. Live `4K → 32K → 64K → 128K → 196K` Paired Cross-Restart Curve (`GLM-4.7-Flash-AWQ`, `max_pos=202,752`)
**Baseline:** ARM A plain `vLLM 0.34.0` + native prefix cache ON across OS restart (`0.0%` hit) vs ARM B `CowrieKVConnectorV1` (`COWRIE_FAST_WRITE_PATH=1`, `/dev/shm` `durable=False` + pinned/reusable slab).

| Context `L` (`GLM-4.7-AWQ`, Blackwell `95 GiB`) | Per-Shard Size | Native Restart TTFT | Cowrie Restore TTFT (`KV Hit`) | **TTFT Speedup** | Native Restart E2E-64 | Cowrie Restore E2E-64 | **E2E-64 Speedup** | **E2E-256 Speedup*** | Save MB/s (`ms`/shard) | Load MB/s | **`R*` (per shard)** | Greedy Parity (`Native` / `Cowrie vs Native` / `Store↔Rest`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **4K** (`4,181`) — Legacy OFF (`overlayfs`, `dur=T`) | `0.225 GB` | `168.6 ms` | `88.9 ms` | `1.90×` | `2,494.9 ms` | `2,432.0 ms` | **`1.026×`** | — | `184.0 MB/s` (`1,224 ms`) | — | `15.4` | `14/64` / `17/64` / — |
| **4K** (`4,181`) — Fast ON (`/dev/shm`, `dur=F`) | `0.225 GB` | `168.6 ms` | `95.2 ms` (`99.5%`) | `1.77×` | `2,494.9 ms` | `2,506.9 ms` | **`0.995×`** *(4K trap confirmed!)* | — | **`1,999.8 MB/s`** (`113 ms`, **`10.87×` vs legacy**, fg tax `139.7→46.2 ms`) | `7,038 MB/s` | `1.53` | `14/64` / `16/64` / `28/64` |
| **32K** (`32,749`) — Fast ON | `1.77 GB` | `2,520.7 ms` | **`417.5 ms`** (`99.86%`) | **`6.04×`** | `4,844.0 ms` | **`2,698.3 ms`** | **`1.795×`** | `1.228×` | **`5,062.1 MB/s`** (`349.8 ms`) | `9,608 MB/s` | **`0.166`** | `23/64` / `16/64` / `44/64` |
| **64K** (`65,517`) — Fast ON | `3.54 GB` | `8,292.9 ms` | **`801.1 ms`** (`99.93%`) | **`10.35×`** | `10,649.8 ms` | **`3,185.5 ms`** | **`3.343×`** | `1.668×` | **`5,143.0 MB/s`** (`689.3 ms`) | `9,639 MB/s` | **`0.092`** | `40/64` / `28/64` / **`64/64`** |
| **128K** (`131,053`) — Fast ON | `7.09 GB` | `29,888.7 ms` | **`1,562.0 ms`** (`99.97%`) | **`19.13×`** | `32,480.9 ms` | **`3,939.1 ms`** | **`8.246×`** | **`3.339×`** | **`5,125.0 MB/s`** (`1,384 ms`) | `9,907 MB/s` | **`0.049`** | `24/64` / `11/64` / `61/64` |
| **196K** (`196,589`) — Fast ON | **`10.64 GB`** | **`64,910.3 ms` (`64.9 s`)** | **`2,319.9 ms`** (`99.98%`) | **`27.98×`** | **`67,652.3 ms` (`67.7 s`)** | **`4,636.7 ms`** | **`14.591×`** | **`5.809×`** | **`5,160.7 MB/s`** (`2,062 ms`) | **`10,222 MB/s`** | **`0.033`** | **`64/64` / `64/64` / `61/64`** |

*\*E2E-256 combines measured restart TTFT + measured `warm_hbm_256_decode_ms` (`9.48–10.70 s`). Note on parity: AWQ Marlin MoE kernels on Blackwell SM120 exhibit cross-process reduction nondeterminism even in plain native vLLM (`14/64`, `23/64`, `40/64`, `24/64` across restarts; `64/64` at 196K), while Cowrie's `StatePage` SHA-NI verified bytes achieved `64/64` store↔restore at 64K and `64/64` Cowrie-vs-native at 196K. Part 3 tests non-AWQ FP8 models (`Llama-3.1-8B-FP8`, `Qwen3.8-27B-FP8`) to check clean `64/64` determinism across all arms.*

### 2C. Honest Findings on HBM Eviction & Foreground Store Tax (`Carbon Law 2` Check)
- **HBM Eviction Ring (`8 × 32K = 14.17 GB` at `gpu_mem_util=0.38`):** `GLM-4.7` MLA's compact `54 KB/tok` KV fit all 8 sessions inside 38% of 95 GiB Blackwell HBM (`native_replay0_cached_tokens = 32,704`, no eviction triggered; Cowrie added `<3%` overhead while persisting `14.17 GB` at `5,170 MB/s`). Meanwhile, `25%` of this VM's `176.9 GiB` host RAM is **`44.22 GiB`**, empirically **confirming Carbon Law 2**: on a `176.9 GiB` VM, a `≤25%` RAM-capped `/dev/shm` tier (`44.2 GiB`) holds fewer total bytes than Blackwell's `~63 GiB` free HBM (so multi-session cloud HBM overflow beyond `~63 GiB` requires local NVMe or larger-RAM hosts, whereas **OS process restart / crash recovery / worker swap** wins massively even inside `44.2 GiB`!).
- **Foreground store tax above 1 GiB pinned cap:** At `4K` (`225 MB`, inside `1 GiB` pinned cap), foreground store tax dropped **`139.7 ms → 46.2 ms` (`3.0×` lower)**; at `32K–196K` (`1.77–10.64 GB`, intentionally above the `1 GiB` pinned cap to prevent cgroup OOM), first-call cold pageable allocation (`t.zero_()`) added `293–1,938 ms` (`3–11%` of cold prefill) on cold store #1, amortizing cleanly across `R* = 0.033–0.166`.

---

## 3. What Changed in Our Thinking (Pass / Fail Summary)

- **CARBON'S 4K KILL IS OFFICIALLY OVERTURNED AT `32K–250K` (BOTH PROFILES PASS G1 & G2 E2E GATES):**
  - **Profile E (RTX 3090 `btrfs`, `durable=True`):** **`13/13` PASS** (`12.1× → 59.0×` cold E2E64, `4.2× → 36.0×` E2E128/256, `R* = 0.02–0.39`, `100%` exact `64/64` & `128–256` greedy parity, `KL = 0.00`).
  - **Profile C (Blackwell `95 GiB` `/dev/shm` fast path):** **`4K` stays DEAD (`0.995×` E2E)**, while **`32K → 196K` PASSES EVERY GATE** (`1.80×` @ 32K, `3.34×` @ 64K, `8.25×` @ 128K, **`14.59×` @ 196K** E2E64; **`5.81×`** E2E256 @ 196K; **`5.16 GB/s`** save, **`10.22 GB/s`** load, **`R* = 0.033–0.166`**).
- **WHAT STAYS DEAD:** `4K` cloud KV (`0.995×` E2E), persistent `overlayfs` `O_DIRECT` (`338.8 MB/s`), and pretending `≤25%` of a `176 GiB` VM's RAM exceeds `63 GiB` HBM for pure in-process eviction without local NVMe.
- **Next — Part 3 (`reports/RUN-PART-3.md`, running in parallel now):**
  - **Cloud Blackwell:** Live `COWRIE_BACKEND_NATIVE_V4=1` software update unlocking previously `BLOCKED` `Meta-Llama-3.1-8B-Instruct-FP8` (`LBNHC` @ 32K/64K) and `Qwen/Qwen3.8-27B-FP8` (`4`-group Hybrid `MambaSpec` + `LBNHC`, testing `align` vs `terminal` mode!).
  - **Local RTX 3090:** Flexible `Eureka` scenarios (`E1` 6-turn agent loop + volatile headers + restart, `E2` post-`F8` fixed `B2B` across 3 models @ 30K, `E3` Edge Cross-Family `S3` Capsule @ 32K/64K).

PART 2 DONE
