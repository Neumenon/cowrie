# Cloudflare Sites Deployment Report

**Date (UTC):** 2026-12-01T06:13–06:16Z  
**Method:** Cloudflare MCP (`whoami`, `search`, `execute`) — no `wrangler`, no shell API tokens  
**Authenticated Identity:** `user:e42a8efb8c63fbee14d4e7d994d701fa` (`jethro.adeniran@gmail.com`)  
**Cloudflare Account:** `359669fe30b31d7d108e9708ce34b00c` (`Jethro.adeniran@gmail.com's Account`)  
**Status:** `DEPLOY DONE`

---

## 1. Account & Binding Inventory

All three target domains are served by standalone ES-module Cloudflare Workers bound via **Worker Custom Domains** (`GET /accounts/{account_id}/workers/domains`). No zone-level Worker Routes (`GET /zones/{zone_id}/workers/routes`) were configured on any of the three zones.

| Domain | Zone ID | Worker Script | Bound Custom Domains (`enabled: true`) | Unbound? |
| --- | --- | --- | --- | --- |
| `omenworks.dev` | `b23fe78e2102bfcfdad6288b70f1edcd` | `site-omenworks` | `omenworks.dev`, `www.omenworks.dev` | No |
| `femiadeniran.com` | `dbba56d26446227e392d72a8dba4249d` | `site-femiadeniran` | `femiadeniran.com`, `www.femiadeniran.com` | No |
| `mostlyquantized.com` | `c5217f895013a1e5288f0ded6e69d09c` | `site-mostlyquantized` | `mostlyquantized.com`, `www.mostlyquantized.com` | No |

**Untouched account resources (out of scope):**
- Pages project: `reports` (`reports-5q7.pages.dev`)
- Workers: `mcp-demo`, `mcp-demo1`, `my-mcp-server`, `wyscout-mcp`
- DNS records, zones, billing, and TLS certificates were not modified.

---

## 2. Build & Upload Summary

Assets were assembled by running `/home/omen/sites/build_workers.py`, which copies the 12 receipt JSON files from `/home/omen/cowrie/receipts/` into `/home/omen/sites/omenworks/receipts/`, regenerates `llms-full.txt` per site, and compiles each site's HTML, Markdown, `llms.txt`, SVGs, and fallback commit metadata into a self-contained ES module (`worker.js`). All three generated `worker.js` modules passed `node --check`.

Each Worker was uploaded via `PUT /accounts/359669fe30b31d7d108e9708ce34b00c/workers/scripts/{script_name}` (`multipart/form-data`, `main_module: "worker.js"`, content type `application/javascript+module`) with pre-upload SHA-256 verification inside the Cloudflare MCP sandbox and dynamic preservation of existing Worker settings.

| Domain | Worker | Deployment ID | Version ID | ETag | Deployed At (UTC) | `worker.js` Size & SHA-256 (Before → After) |
| --- | --- | --- | --- | --- | --- | --- |
| `omenworks.dev` | `site-omenworks` | `bfb6950e-28c9-47df-a642-ccbee659bd42` | `a4ceca3f-22be-4ac1-9c56-e962c51a84a6` | `24921745c0161d0ca511e04d95e8bee1256cd6765ad63c925375b907b864b85c` | `2026-12-01T06:15:49.158181Z` | 115,370 B (`02bfc0f64ae1…`) → **121,492 B** (`9239ba5c0a3c35bafb9b491bc3c80139a7a030b035843c99bd8d152dfd5bfc8c`) |
| `femiadeniran.com` | `site-femiadeniran` | `11e61d6d-f55a-488b-9ed8-e70664dc5654` | `2cad070f-229f-4451-b09a-45ea8965c580` | `2c55d7afda14d1d9a7dd1dd0ae9b996d0acf8438893471fb6df1d71a5185ce4d` | `2026-12-01T06:13:41.900824Z` | 71,400 B (`4e8185a02687…`) → **71,522 B** (`9f61aee13b065729805f15240f82bd517bb8b75dbd668860df3970b8a9cc1132`) |
| `mostlyquantized.com` | `site-mostlyquantized` | `00a4e56c-2317-4879-9db2-9913f986f274` | `61b68130-d6b2-4201-9164-e17a57621900` | `3d0fb6002b724998d501a4205eb89983eccff1b8f60cc38f48470c1d833fb736` | `2026-12-01T06:13:34.582892Z` | 46,164 B (`3eee2c0ea6ea…`) → **47,757 B** (`6ca4134baa09b7cb7f72f064e7846536d9c53ad02fb6a5532b6fa6dd60c579cf`) |

### Preserved Settings & Bindings (Verified Post-Deploy)
For all three Workers (`GET /accounts/{account_id}/workers/scripts/{name}/settings` and `GET /accounts/{account_id}/workers/domains`):
- `compatibility_date`: `"2026-11-28"`
- `compatibility_flags`: `[]`
- `usage_model`: `"standard"`
- `bindings`: `[]` (no KV/D1/R2/secret bindings existed before or were removed)
- `schedules`: `[]`, `secrets`: `[]`, `logpush`: `false`
- All 6 Custom Domain bindings (`omenworks.dev`, `www.omenworks.dev`, `femiadeniran.com`, `www.femiadeniran.com`, `mostlyquantized.com`, `www.mostlyquantized.com`) remain active (`enabled: true`).

---

## 3. Files Uploaded (Embedded per Worker Bundle)

Each Worker uploads a single ES module part (`worker.js`, `application/javascript+module`) + JSON `metadata` part containing the following embedded source files:

- **`site-omenworks`** (`/home/omen/sites/omenworks/worker.js`, 121,492 bytes):
  - `index.html` (53,798 B), `benchmarks.html` (16,657 B), `estimator.html` (11,004 B), `log.html` (12,827 B)
  - `index.md` (4,676 B), `llms.txt` (4,168 B), synthesized `llms-full.txt` (8,850 B)
  - `favicon.svg` (375 B), `logo.svg` (580 B)
  - `RECEIPTS` upstream proxy map (12 `/receipts/*.json` endpoints) and `COWRIE_FALLBACK_COMMITS`
- **`site-femiadeniran`** (`/home/omen/sites/femiadeniran/worker.js`, 71,522 bytes):
  - `index.html` (38,572 B), `log.html` (12,137 B)
  - `index.md` (3,922 B), `llms.txt` (1,984 B), synthesized `llms-full.txt` (5,912 B)
  - `favicon.svg` (419 B), `logo.svg` (623 B)
  - `FEMI_FALLBACK_COMMITS` and `/dataformats` → `https://omenworks.dev/` 301 redirect
- **`site-mostlyquantized`** (`/home/omen/sites/mostlyquantized/worker.js`, 47,757 bytes):
  - `index.html` (29,983 B)
  - `index.md` (3,657 B), `llms.txt` (1,768 B), synthesized `llms-full.txt` (5,431 B)
  - `favicon.svg` (574 B), `logo.svg` (762 B)

---

## 4. Live Verification Results

### 4.1 Content Hashes (Before → After) & String Audit

All 16 content endpoints returned HTTP `200`, matched the freshly built local source files byte-for-byte, contained `v1.3.0`, and had **zero** matches for the withdrawn strings (`16/16`, `0 hijacks`, `3.27x`, `13 us`, `41,660.8x`, `Bend`).

| URL | HTTP | Before Size & SHA-256 | After Size & SHA-256 | `v1.3.0` Hits | Withdrawn Strings |
| --- | --- | --- | --- | --- | --- |
| `https://omenworks.dev/` | 200 | 51,686 B `a7ea85998fb32bbeda78d957fabe369fd18606fcfd36f74818d43df26591c6b6` | 53,798 B `8fb8761b6c27f7fd1e66206651f28ba7c4031f1dc332a90d91757708b8ecb918` | 14 | none |
| `https://omenworks.dev/llms.txt` | 200 | 2,494 B `54a8005906def1ba442fc455825f79230427706a79166a4f83f4aa4a8971de32` | 4,168 B `9903df6d2b65543c3cf50b98f92f98f3e1dab6c0bbbf6a343a207d5e2a1383c0` | 6 | none |
| `https://omenworks.dev/llms-full.txt` | 200 | 7,121 B `0269e7dd9b63a557cc4bd8eadd0791b287cd3c5ae491b0cf069a6e22fb14d9c8` | 8,850 B `8906e762ead504234cfc5175b5000292a2a14cbb1ca6c305ba8fb39bedec768d` | 10 | none |
| `https://omenworks.dev/benchmarks` | 200 | 15,743 B `fab294be573d7b8b11e1f87375c3749af4de2c50c5d671ba43cc9085982056a2` | 16,657 B `698e96ff68488f4773dff4b228261cbaa3aa0df9d494352a39422002a45bbd30` | 5 | none |
| `https://omenworks.dev/estimator` | 200 | 10,921 B `e693dfdf1f62e1bd5b11e72f4a832b7c8e76c6f64959b86dccfdd4681a3cf687` | 11,004 B `7ffb522a50955895272ca04858d3855690a7c718b3fffdfbe2f583bfaf73fd7f` | 4 | none |
| `https://omenworks.dev/log` | 200 | 13,817 B `f4600978fdad6a3b08545839bf0a3dc6eb7af49e7e78f90090dfe0f419d654ad` | 12,827 B `7e689dc83c8cc723ed4a6132e7227fa2f15011931022f8bb1a7bdf0537fd7118` | 3 | none |
| `https://omenworks.dev/index.md` | 200 | 4,621 B `36d7701d3693d201b63b22ea1e69c0c03e2cafc1d94db3e3f9f1d6490867a358` | 4,676 B `d9bdd47e217758aecedaf7f3890f7dae4cdaa36eba4a2aa970ded26bea00a3b3` | 4 | none |
| `https://femiadeniran.com/` | 200 | 38,506 B `d352f4bb07ef318623b30c84c1c1acd2f3697d36d583775b9845e6ea73e40afd` | 38,572 B `3ec4347aa590b233c06bfa69bf0f7810596a4b5e740a96b09485aa2359a9c570` | 8 | none |
| `https://femiadeniran.com/llms.txt` | 200 | 1,816 B `59cb0663093ff4595f639795bd69d930779307a8b8b15eb4f1c353111e0db6db` | 1,984 B `55e57320faf83cf22a6bcfa4ddd37e839dd9af2a71bd1aba4a529ce42fe0a92d` | 4 | none |
| `https://femiadeniran.com/llms-full.txt` | 200 | 5,136 B `d084219581d2c8a7060158fbd12d9fccb5389e6bce1d484a7c0ca5b7f02f5714` | 5,912 B `122c223df179848fd75cbe0eea809a15e9e0620316f240b594d93c040025a679` | 6 | none |
| `https://femiadeniran.com/log` | 200 | 12,548 B `45ce0c0833bdb87dabdfd2c7b7f03eb12219ee51bc577e4ec328535edc524b6a` | 12,137 B `26a273a884cb3e2e9b32c67e6f29dc3eb8b04bf87286a01d301af526686a527f` | 3 | none |
| `https://femiadeniran.com/index.md` | 200 | 3,314 B `dcecf0583739c9d28456a5957b9877b8fd5b8fa96a35586cdb93ebf85feb0270` | 3,922 B `0e2fc8305ec80cac01aa12fa59b9738d4649b117b0de59962707fbef68b98a76` | 2 | none |
| `https://mostlyquantized.com/` | 200 | 29,813 B `70c3675a5416efe2004734139a72a3c4b177d44c3931d0f782014a716adc138b` | 29,983 B `afcb3b4e3772104348e4eb363d168c1b5abbbdce2ded7b36168aefa93c88cd90` | 3 | none |
| `https://mostlyquantized.com/llms.txt` | 200 | 1,618 B `2b9897f0245459bbc2dcfaa5fb0bbb51cef3bbb9f22aee8d40e70ae2403b5807` | 1,768 B `ecc78c799dbb8cc1d19d9bd43b2f58bf83f71e3c1619d07c6503d251efb44597` | 3 | none |
| `https://mostlyquantized.com/llms-full.txt` | 200 | 4,583 B `b960fbdf9a969e1f2577934abb3a0237c0d1edd7b889e8e9bbdffd57ca641241` | 5,431 B `37cbfcc4a61b7ef755e5d848bf3761a21ab0e944752ebc272b96ab3d001f0933` | 4 | none |
| `https://mostlyquantized.com/index.md` | 200 | 2,959 B `55a3ef1e96da5f76d9c42745a40624f640ee3707a91da0e684f15ea121b67a12` | 3,657 B `6d9df97807e16578c09e32cd4a932edc3001efcac5b18bae19240f622d4524e2` | 1 | none |

### 4.2 Verification Commands & Output

```bash
for url in \
  https://omenworks.dev/ https://omenworks.dev/llms.txt https://omenworks.dev/llms-full.txt \
  https://omenworks.dev/benchmarks https://omenworks.dev/estimator https://omenworks.dev/log https://omenworks.dev/index.md \
  https://femiadeniran.com/ https://femiadeniran.com/llms.txt https://femiadeniran.com/llms-full.txt \
  https://femiadeniran.com/log https://femiadeniran.com/index.md \
  https://mostlyquantized.com/ https://mostlyquantized.com/llms.txt https://mostlyquantized.com/llms-full.txt \
  https://mostlyquantized.com/index.md; do
  tmp=$(mktemp)
  code=$(curl -sS -o "$tmp" -w "%{http_code}" "$url")
  sha=$(sha256sum "$tmp" | awk '{print $1}')
  bytes=$(wc -c < "$tmp")
  v13=$(grep -c "v1\.3\.0" "$tmp" || true)
  bad=$(grep -oE "(16/16|0 hijacks|3\.27x|13 us|41,660\.8x|Bend)" "$tmp" | sort -u | tr "\n" "," | sed "s/,$//")
  printf "%s | %6sB | v1.3.0=%2s | bad=[%s] | sha256=%s | %s\n" "$code" "$bytes" "$v13" "$bad" "$sha" "$url"
  rm -f "$tmp"
done
```

Observed output:
```text
200 |  53798B | v1.3.0=14 | bad=[] | sha256=8fb8761b6c27f7fd1e66206651f28ba7c4031f1dc332a90d91757708b8ecb918 | https://omenworks.dev/
200 |   4168B | v1.3.0= 6 | bad=[] | sha256=9903df6d2b65543c3cf50b98f92f98f3e1dab6c0bbbf6a343a207d5e2a1383c0 | https://omenworks.dev/llms.txt
200 |   8850B | v1.3.0=10 | bad=[] | sha256=8906e762ead504234cfc5175b5000292a2a14cbb1ca6c305ba8fb39bedec768d | https://omenworks.dev/llms-full.txt
200 |  16657B | v1.3.0= 5 | bad=[] | sha256=698e96ff68488f4773dff4b228261cbaa3aa0df9d494352a39422002a45bbd30 | https://omenworks.dev/benchmarks
200 |  11004B | v1.3.0= 4 | bad=[] | sha256=7ffb522a50955895272ca04858d3855690a7c718b3fffdfbe2f583bfaf73fd7f | https://omenworks.dev/estimator
200 |  12827B | v1.3.0= 3 | bad=[] | sha256=7e689dc83c8cc723ed4a6132e7227fa2f15011931022f8bb1a7bdf0537fd7118 | https://omenworks.dev/log
200 |   4676B | v1.3.0= 4 | bad=[] | sha256=d9bdd47e217758aecedaf7f3890f7dae4cdaa36eba4a2aa970ded26bea00a3b3 | https://omenworks.dev/index.md
200 |  38572B | v1.3.0= 8 | bad=[] | sha256=3ec4347aa590b233c06bfa69bf0f7810596a4b5e740a96b09485aa2359a9c570 | https://femiadeniran.com/
200 |   1984B | v1.3.0= 4 | bad=[] | sha256=55e57320faf83cf22a6bcfa4ddd37e839dd9af2a71bd1aba4a529ce42fe0a92d | https://femiadeniran.com/llms.txt
200 |   5912B | v1.3.0= 6 | bad=[] | sha256=122c223df179848fd75cbe0eea809a15e9e0620316f240b594d93c040025a679 | https://femiadeniran.com/llms-full.txt
200 |  12137B | v1.3.0= 3 | bad=[] | sha256=26a273a884cb3e2e9b32c67e6f29dc3eb8b04bf87286a01d301af526686a527f | https://femiadeniran.com/log
200 |   3922B | v1.3.0= 2 | bad=[] | sha256=0e2fc8305ec80cac01aa12fa59b9738d4649b117b0de59962707fbef68b98a76 | https://femiadeniran.com/index.md
200 |  29983B | v1.3.0= 3 | bad=[] | sha256=afcb3b4e3772104348e4eb363d168c1b5abbbdce2ded7b36168aefa93c88cd90 | https://mostlyquantized.com/
200 |   1768B | v1.3.0= 3 | bad=[] | sha256=ecc78c799dbb8cc1d19d9bd43b2f58bf83f71e3c1619d07c6503d251efb44597 | https://mostlyquantized.com/llms.txt
200 |   5431B | v1.3.0= 4 | bad=[] | sha256=37cbfcc4a61b7ef755e5d848bf3761a21ab0e944752ebc272b96ab3d001f0933 | https://mostlyquantized.com/llms-full.txt
200 |   3657B | v1.3.0= 1 | bad=[] | sha256=6d9df97807e16578c09e32cd4a932edc3001efcac5b18bae19240f622d4524e2 | https://mostlyquantized.com/index.md
```

### 4.3 Redirects, Headers, API & Receipts Verification

- **Redirects (all HTTP `301`):**
  - `https://www.omenworks.dev/` → `https://omenworks.dev/`
  - `https://www.femiadeniran.com/` → `https://femiadeniran.com/`
  - `https://www.mostlyquantized.com/` → `https://mostlyquantized.com/`
  - `https://femiadeniran.com/dataformats` → `https://omenworks.dev/`
- **Response headers verified on all three apex pages:**
  - `content-type: text/html; charset=utf-8`
  - `cache-control: public, max-age=300`
  - `link: </index.md>; rel="alternate"; type="text/markdown", </llms.txt>; rel="describedby"; type="text/plain"`
  - `vary: Accept`
  - `content-signal: ai-train=yes, search=yes, ai-input=yes`
  - `referrer-policy: strict-origin-when-cross-origin`
  - `x-content-type-options: nosniff`
- **Omenworks receipts & auxiliary endpoints (all HTTP `200`):**
  - `/receipts/run-index.json`, `/receipts/security.json`, `/receipts/lean.json`, `/receipts/formal.json`, `/receipts/a2-split.json`, `/receipts/cloud-big-moe.json`, `/receipts/edge-32k-250k.json`, `/receipts/b2-80task.json`, `/receipts/b2.json`, `/receipts/complete.json`, `/receipts/shani.json`, `/receipts/wasm.json`
  - `https://omenworks.dev/api/github-log`, `https://omenworks.dev/robots.txt`, `https://omenworks.dev/sitemap.xml`
  - `https://femiadeniran.com/api/github-log`

---

## 5. Unbound Domains / Follow-Ups

- **Left unbound:** None. All three domains (`omenworks.dev`, `femiadeniran.com`, `mostlyquantized.com`) and their `www.` hostnames are bound to their respective Workers and serving live `v1.3.0` content.
