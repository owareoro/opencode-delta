# opencode-delta

Cut the bytes OpenCode uploads each turn. OpenCode re-sends the whole conversation on every request; this shim remembers what it already sent and uploads only what changed.

```
OpenCode --(localhost, full body)--> shim --(recipe: ~0.2 KB)--> Worker --(full body)--> model API
                                      |                            |
                             byte diff, allowlist,         auth, base lookup, byte splice,
                             fallback                      forward, stream back
```

Real-world result on a Go session: a **702 KB** request body became **~0.2 KB** on the wire (98% shared prefix). The upstream receives a byte-identical body, so prompt caching and streamed responses are unaffected.

## How it works

- **Worker** (`worker.mjs`): deliberately dumb relay. Checks an unguessable path and a shared token, loads the previous body from the configured store (KV or R2) by SHA-256 hash, applies the shim's copy/insert recipe, stores the new body, forwards to the allowlisted upstream, streams the response back.
- **Shim** (`shim.mjs`, `diff.mjs`): all the clever work. Byte-level diff against the most similar remembered body (no JSON parsing), host allowlist, pass-through for non-chat requests, and automatic fallback to a direct call if the Worker is unavailable.
- Only `POST` requests to `chat/completions`, `messages`, or `responses` use the delta path. Everything else (`GET /models`, auth, etc.) goes straight to the upstream.

## Requirements

- Node.js 20+ (tested on Node 24)
- A Cloudflare account (the free Workers plan is enough)
- OpenCode v2

## Deploy the Worker

```sh
npm ci                            # installs wrangler from package-lock.json
cp wrangler.toml.example wrangler.toml
npx wrangler login                # or use CLOUDFLARE_API_TOKEN
npx wrangler kv namespace create KV
```

Paste the returned namespace ID into your local `wrangler.toml` where it says `REPLACE_WITH_KV_NAMESPACE_ID` (`wrangler.toml` is gitignored; `wrangler.toml.example` is the tracked template).

To store bases in R2 instead, create the bucket and give it a 1-day expiry rule, then set `STORE_MODE = "R2"` in `wrangler.toml`:

```sh
npx wrangler r2 bucket create opencode-delta-bases
npx wrangler r2 bucket lifecycle add opencode-delta-bases expire-bases b/ --expire-days 1
```

Both bindings stay in the config; `STORE_MODE` selects one backend at runtime. There is no cross-read between them.

Generate three secrets and upload them:

```sh
openssl rand -hex 24              # PATH_SECRET
openssl rand -hex 24              # SHIM_TOKEN
openssl rand -base64 32           # ENC_KEY

npx wrangler secret put PATH_SECRET
npx wrangler secret put SHIM_TOKEN
npx wrangler secret put ENC_KEY
npx wrangler deploy
```

`ENC_KEY` encrypts bodies in KV (AES-GCM, random IV per write). It is required: the Worker returns 500 without it. Each stored value is `IV(12) || ciphertext+tag(16)`; an older `DE1`-prefixed format is still readable but no longer written.

Your Worker URL is:

```
https://opencode-delta.<account>.workers.dev/<PATH_SECRET>
```

## Run the shim

```sh
cp .env.example .shim.env
# edit .shim.env: set WORKER_URL and SHIM_TOKEN to the same values as above
./opencode-proxy                  # or: npm run proxy
```

`opencode-proxy` sources `.shim.env` and runs the shim with `node --watch`, so edits to `shim.mjs` / `diff.mjs` reload automatically. It binds to `127.0.0.1:8787` by default.

Check it:

```sh
curl -s http://127.0.0.1:8787/__shim/health
```

The health response shows `origBytes` vs `wireBytes` as human-readable sizes (e.g. `37.3 GB`), plus delta/fallback counters. Byte fields (`origBytes`, `wireBytes`, `incomingBytes`, `fallbackWireBytes`, `cachedBytes`) are formatted strings; counts and timings stay numeric. `incomingBytes` is the actual number of bytes OpenCode sent to the shim — i.e. what a direct, no-proxy upload would have put on the wire — and `compressedRequests` counts how many of those arrived with `Content-Encoding`. `fallbackWireBytes` records only the direct upstream send during a fallback, while `wireBytes` also includes the bytes already spent on the failed Worker upload (so the two differ when the Worker responded); `fbNetwork`, `fb5xx`, `fb4xx`, and `fbNoHeader` break `fallbacks` down by cause. `stores` counts committed bases; `altBaseRetries` counts 409s recovered by retrying a different cached base; `pinnedBases` and `pinnedKeys` show how many sessions currently hold a base and which session IDs they belong to. Each request log line includes `session=<id>` (falls back to `default` when no session header is present). Timing counters (`totalMs`, `lastMs`, `workerMs`, `pipeMs`) are cumulative milliseconds. Each request log line shows the incoming size and encoding alongside the wire size. Set `SHIM_TRACE=1` for verbose per-request tracing. With `STATS_FILE` set, counters are restored on startup and snapshotted every `STATS_SAVE_MS`, so editing the source or restarting the machine no longer loses the numbers (`lastError` is the most recent error, not a cumulative counter).

Incoming gzipped/br/zstd request bodies are decoded before diffing, so the delta path works with compressed clients. `Content-Encoding` is stripped before forwarding.

## OpenCode v2 config

The most reliable setup is to override the **built-in** provider's `baseURL` so OpenCode keeps its native authentication (including Console OAuth forwarded to OpenCode Go):

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "providers": {
    "opencode-go": {
      "settings": {
        "baseURL": "http://127.0.0.1:8787/go/v1"
      }
    }
  }
}
```

Add an `opencode` entry with `baseURL: "http://127.0.0.1:8787/zen/v1"` for Zen traffic too. Keep your API key / account connection in OpenCode as usual (`/connect`); the shim passes the Authorization header through and the Worker forwards it.

Path-style URLs also work for any allowlisted host:
`http://127.0.0.1:8787/r/https://opencode.ai/zen/v1`.

Config changes in OpenCode reload automatically; `opencode reload` or `/reload` forces a reload.

## Configuration

Shim (`.shim.env`):

| Variable | Default | Meaning |
| --- | --- | --- |
| `WORKER_URL` | — | Worker base URL including `PATH_SECRET` (required) |
| `SHIM_TOKEN` | — | Must match the Worker secret (required) |
| `PORT` / `HOST` | `8787` / `127.0.0.1` | Local listener |
| `ALLOW_HOSTS` | `opencode.ai` | Comma-separated allowlist; `*.example.com` supported |
| `ALIASES` | zen/go defaults | JSON map of path aliases |
| `DELTA_PATHS` | `/(chat/completions|messages|responses)$` | Regex of POST paths using deltas |
| `STORE_MIN` | `32768` | Only store bodies at least this big (lower to get deltas on short turns) |
| `PIN_BASE` | on | Reuse one Worker base across turns; `0` disables pinning |
| `STORE_DELTA_MIN` | `65536` | Commit a new base when the recipe grows past this many bytes |
| `STORE_AGE_MAX` | `3600` | Or when the pinned base is this many seconds old |
| `BASE_MIN` | `4096` | Minimum shared prefix before using a base |
| `CACHE_MB` | `256` | In-memory body cache (bytes cap) |
| `CACHE_COUNT` | `16` | Max remembered bodies, roughly concurrent sessions |
| `PIN_TTL_MS` | `86400000` | Sweep pins inactive this long in ms; `0` disables the sweep |
| `STATS_FILE` | — | Persist health stats across restarts to this JSON file |
| `STATS_SAVE_MS` | `60000` | Snapshot interval in ms (min 1000) |
| `FALLBACK_DIRECT` | on | Set `0` to disable direct fallback when the Worker is down |
| `FALLBACK_GZIP` | `auto` | `auto`: gzip the fallback only if the incoming request was compressed; `1` force on, `0` force off |
| `SHIM_TRACE` | off | Set `1` for verbose logging |

Worker (`wrangler.toml` / secrets):

| Variable | Default | Meaning |
| --- | --- | --- |
| `KV` | — | KV namespace binding |
| `R2` | — | R2 bucket binding (required when `STORE_MODE=R2`) |
| `PATH_SECRET` | — | Secret path component |
| `SHIM_TOKEN` | — | Shared token |
| `ENC_KEY` | — | Base64 32-byte AES-GCM key for stored bodies (required) |
| `ALLOW_HOSTS` | `opencode.ai` | Upstream allowlist |
| `STORE_MODE` | `KV` | `KV` or `R2`; which store holds base bodies |
| `KV_TTL` | `14400` | Seconds a stored body lives in KV mode only |
| `STORE_WAIT_MS` | `50` | Max time to wait for a store write before finishing it in the background (`0` = always background) |
| `MAX_BODY` | `64 MiB` | Maximum rebuilt body |
| `UPSTREAM_API_KEY` | — | Optional injected key (untested against Zen) |

## Safety

- Shim binds to loopback, rejects foreign `Host` headers and any `Origin` / `Sec-Fetch-Site` header (browser pages cannot use it), and only talks to `ALLOW_HOSTS`.
- Worker uses an unguessable path plus `x-shim-token`, has its own allowlist, and only accepts HTTPS.

## Limits and caveats

- **Free KV:** 100,000 reads/day and 1,000 writes/day (per account, shared across Workers), 1 GB storage, 25 MiB max value. Paid Workers removes the cap.
- **R2 mode:** `STORE_MODE = "R2"` stores bases as `b/<hash>` objects in the bucket from `[[r2_buckets]]`; it is a single backend, so flipping modes makes existing bases invisible and each session pays one full resend before re-storing. R2 has no per-object TTL — the bucket lifecycle rule expires bases after 1 day instead of KV's `KV_TTL` — and the 25 MiB cap applies in both modes. R2's free tier (10 GB, 1M writes and 10M reads per month) avoids KV's daily write cliff.
- **Storage size:** each key's metadata has `size` (plaintext body bytes) and `stored` (encrypted bytes on disk). The Cloudflare dashboard's size figure counts all retained KV versions, so it can be much larger than the sum of current values. To see the logical total: `npx wrangler kv key list --namespace-id <id> --remote` and sum `metadata.size`.
- **Encryption scope:** KV bodies are encrypted at rest, so a dashboard/API reader sees ciphertext. The Worker still sees plaintext because it rebuilds the body and forwards it upstream; the shim's in-memory cache is plaintext too. This is not end-to-end encryption.
- **Base pinning saves writes:** the shim decides when to commit a new base — only when the recipe grows past `STORE_DELTA_MIN` or the base ages past `STORE_AGE_MAX`. Several turns reuse the same KV value. Pinning is per `x-opencode-session`, so concurrent sessions don't churn each other's base (requests without a session header share a `default` pin). If a write fails (e.g. the daily quota runs out), the shim keeps using the old base, so deltas continue with that prefix rather than re-uploading every turn. If a write exceeds `STORE_WAIT_MS`, the Worker finishes it in the background and reports the new base immediately — latency stays bounded and the base still advances. A 409 (base evicted or expired, or a background write that hasn't landed yet) clears that session's pin, then retries a delta against up to three other cached bodies before resorting to a full resend. That middle step avoids a full upload when a confirmed older base is still in KV. Pins are also swept after `PIN_TTL_MS` (default 24 h) so abandoned sessions cannot hold their base bodies forever; `PIN_TTL_MS=0` disables that sweep.
- **Worker CPU:** copying the stored body takes ~1 ms at 0.4 MB, ~8 ms at 10 MB. Free plan allows 10 ms per invocation; large histories may be tight.
- Bodies over 25 MiB are forwarded but not stored.
- After compaction/pruning rewrites old history, the next request re-uploads most of the body once, then deltas resume.
- Incoming compressed request bodies are decoded before diffing, so `Content-Encoding` no longer excludes a request from the delta path.
- If the Worker is unreachable, the shim logs a warning and sends the request directly with the full body. Set `FALLBACK_DIRECT=0` to disable.
- **Important:** Zen free-tier models reject traffic relayed through a Cloudflare Worker egress IP (`429 Free usage limit reached`). Deltas work with OpenCode Go / paid traffic. This is a reason to prefer native support inside the client.
- `!! Worker rejected SHIM_TOKEN (401)` is logged for *any* upstream 401, not just token failures.

## Tests

```sh
npm test
```

39 tests: diff round-trips, a 12-turn session, streaming, KV loss, fallback, fallback reasons/byte accounting, compressed requests, gzip fallback negotiation, base reuse, age refresh, per-session pinning, write-quota failure, slow-write timeout, 409 alternative-base retry, zero-wait failed-write recovery, encrypted stores, old marked-store reads, size metadata, config parsing, stats persistence/restore, pin sweeping, human-readable health sizes, allowlists, R2-mode stores/409 recovery/failed writes/mode validation. Tested against a mock upstream and `wrangler dev --local`; not against every deployed provider.

## License

MIT. See [LICENSE](LICENSE).
