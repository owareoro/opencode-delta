// worker.mjs — deliberately dumb relay. No JSON, no session logic.
//   1. check secret path + token
//   2. read the recipe (optionally gzip), fetch the base body from the configured store by hash
//   3. splice bytes into the full request body, store it under its hash
//   4. forward it to the (allowlisted) upstream and stream the response straight back
//
// Bindings / config:
//   KV            KV namespace            (binding, used when STORE_MODE=KV)
//   R2            R2 bucket               (binding, required when STORE_MODE=R2)
//   STORE_MODE    "KV" (default) or "R2": which store holds base bodies
//   PATH_SECRET   unguessable path part   (secret)  -> POST /<PATH_SECRET>/relay
//   SHIM_TOKEN    shared token            (secret)  -> x-shim-token header
//   ALLOW_HOSTS   comma list, default "opencode.ai", "*.example.com" allowed
//   UPSTREAM_API_KEY  optional secret: injected as the upstream key (untested against Zen)
//   KV_TTL        seconds a stored body lives, default 14400
//   STORE_WAIT_MS ms to wait for a KV write before falling back to waitUntil, default 500
//   ENC_KEY       base64 32-byte AES-GCM key; bodies are encrypted at rest in KV
//   MAX_BODY      bytes, default 64 MiB
//   ALLOW_HTTP    "1" to allow http:// targets (tests only)

const MiB = 1048576;
const KV_VALUE_MAX = 25 * MiB;

const STRIP_REQ = new Set([
  'host', 'connection', 'content-length', 'content-encoding', 'content-type', 'transfer-encoding',
  'accept-encoding', 'keep-alive', 'te', 'trailer', 'upgrade', 'proxy-authorization',
  'proxy-authenticate', 'x-shim-token', 'x-real-ip', 'true-client-ip',
]);
const STRIP_RES = new Set(['connection', 'keep-alive', 'transfer-encoding', 'content-length']);
const HEX64 = /^[0-9a-f]{64}$/;

// Stored KV layout: IV(12) || ciphertext+tag(16).
// Old writes had a 3-byte "DE1" prefix; still readable, but no longer written.
const OLD_MARK = new Uint8Array([0x44, 0x45, 0x31]); // "DE1"
const IV_LEN = 12;
const TAG_LEN = 16;
const STORED_OVERHEAD = IV_LEN + TAG_LEN;

let keyCacheRaw = null, keyCachePromise = null;
function encKey(env) {
  const raw = env.ENC_KEY;
  if (!raw) return null;
  if (raw !== keyCacheRaw) {
    keyCacheRaw = raw;
    const bin = atob(raw.replace(/-/g, '+').replace(/_/g, '/'));
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
    keyCachePromise = crypto.subtle.importKey('raw', bytes, 'AES-GCM', false, ['encrypt', 'decrypt']);
  }
  return keyCachePromise;
}

async function encodeStored(out, key) {
  const iv = crypto.getRandomValues(new Uint8Array(IV_LEN));
  const ct = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, out));
  const buf = new Uint8Array(iv.length + ct.length);
  buf.set(iv, 0); buf.set(ct, iv.length);
  return buf;
}

async function decodeStored(bytes, key) {
  if (!key) throw new Error('ENC_KEY missing');
  const off = bytes.length >= OLD_MARK.length && bytes[0] === OLD_MARK[0] &&
    bytes[1] === OLD_MARK[1] && bytes[2] === OLD_MARK[2] ? OLD_MARK.length : 0;
  const iv = bytes.subarray(off, off + IV_LEN);
  const ct = bytes.subarray(off + IV_LEN);
  return new Uint8Array(await crypto.subtle.decrypt({ name: 'AES-GCM', iv }, key, ct));
}

/** Base bodies are content-addressed; the encrypted payload is identical in both stores. */
async function readStored(env, mode, hash) {
  if (mode === 'KV') {
    const b = await env.KV.get(`b:${hash}`, 'arrayBuffer');
    return b ? new Uint8Array(b) : null;
  }
  const o = await env.R2.get(`b/${hash}`);
  return o ? new Uint8Array(await o.arrayBuffer()) : null;
}

async function writeStored(env, mode, hash, payload, size) {
  const now = Date.now();
  if (mode === 'KV') {
    return env.KV.put(`b:${hash}`, payload, {
      expirationTtl: Math.max(60, Number(env.KV_TTL) || 14400),
      // Dashboard "size" counts all KV versions; these are the real logical sizes.
      metadata: { t: now, size, stored: payload.length },
    });
  }
  // R2 has no per-object TTL; a bucket lifecycle rule expires objects after a day.
  return env.R2.put(`b/${hash}`, payload, {
    customMetadata: { t: String(now), size: String(size), stored: String(payload.length) },
  });
}

function reply(status, text, extra = {}) {
  return new Response(text, { status, headers: { 'x-delta-worker': '1', ...extra } });
}

function safeEq(a, b) {
  if (a.length !== b.length) return false;
  let d = 0;
  for (let i = 0; i < a.length; i++) d |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return d === 0;
}

function hostOk(host, list) {
  for (const p of list) {
    if (p.startsWith('*.') ? host.endsWith(p.slice(1)) : host === p) return true;
  }
  return false;
}

/** Rebuild the full body from base + recipe. Exported so the tests exercise this exact code. */
export function applyRecipe(base, recipe, outLen) {
  const out = new Uint8Array(outLen);
  const dv = new DataView(recipe.buffer, recipe.byteOffset, recipe.byteLength);
  let o = 0, p = 0;
  while (p < recipe.length) {
    const t = recipe[p];
    if (t === 1) {
      if (!base || p + 9 > recipe.length) throw new Error('bad copy');
      const off = dv.getUint32(p + 1), len = dv.getUint32(p + 5);
      p += 9;
      if (off + len > base.length || o + len > outLen) throw new Error('copy out of range');
      out.set(base.subarray(off, off + len), o);
      o += len;
    } else if (t === 2) {
      if (p + 5 > recipe.length) throw new Error('bad insert');
      const len = dv.getUint32(p + 1);
      p += 5;
      if (p + len > recipe.length || o + len > outLen) throw new Error('insert out of range');
      out.set(recipe.subarray(p, p + len), o);
      o += len; p += len;
    } else {
      throw new Error('unknown op');
    }
  }
  if (o !== outLen) throw new Error('length mismatch');
  return out;
}

export default {
  async fetch(req, env, ctx) {
    const mode = String(env.STORE_MODE || 'KV').toUpperCase();
    if (mode !== 'KV' && mode !== 'R2') return reply(500, 'bad STORE_MODE');
    if (!env.PATH_SECRET || !env.SHIM_TOKEN || !env.ENC_KEY ||
        (mode === 'KV' ? !env.KV : !env.R2)) return new Response('misconfigured', { status: 500 });
    const key = await encKey(env);

    const url = new URL(req.url);
    if (req.method !== 'POST' || url.pathname !== `/${env.PATH_SECRET}/relay`) {
      return new Response('not found', { status: 404 });
    }
    if (!safeEq(req.headers.get('x-shim-token') || '', env.SHIM_TOKEN)) return reply(401, 'unauthorized');

    // --- target (allowlist) ---
    let target;
    try { target = new URL(req.headers.get('x-delta-target') || ''); } catch { return reply(400, 'bad target'); }
    const okScheme = target.protocol === 'https:' || (env.ALLOW_HTTP === '1' && target.protocol === 'http:');
    const hosts = (env.ALLOW_HOSTS || 'opencode.ai').split(',').map((s) => s.trim().toLowerCase()).filter(Boolean);
    if (!okScheme || target.username || target.password || !hostOk(target.hostname, hosts)) {
      return reply(403, 'target not allowed');
    }

    // --- metadata ---
    const baseHash = req.headers.get('x-delta-base');
    const resultHash = req.headers.get('x-delta-result');
    const outLen = Number(req.headers.get('x-delta-len'));
    const maxBody = Number(env.MAX_BODY) || 64 * MiB;
    if ((baseHash && !HEX64.test(baseHash)) || (resultHash && !HEX64.test(resultHash))) return reply(400, 'bad hash');
    if (!Number.isInteger(outLen) || outLen <= 0) return reply(400, 'bad length');
    if (outLen > maxBody) return reply(413, 'too large');

    // --- recipe ---
    let recipeBuf;
    try {
      const stream = req.headers.get('x-delta-enc') === 'gzip'
        ? req.body.pipeThrough(new DecompressionStream('gzip'))
        : req.body;
      recipeBuf = new Uint8Array(await new Response(stream).arrayBuffer());
    } catch { return reply(400, 'bad recipe encoding'); }

    // --- base ---
    let base = null;
    if (baseHash) {
      let b;
      try { b = await readStored(env, mode, baseHash); }
      catch { return reply(409, 'base unreadable', { 'x-delta-miss': '1' }); }
      if (!b) return reply(409, 'base missing', { 'x-delta-miss': '1' });
      try { base = await decodeStored(b, key); }
      catch { return reply(409, 'base unreadable', { 'x-delta-miss': '1' }); }
    }

    let out;
    try { out = applyRecipe(base, recipeBuf, outLen); } catch (e) {
      return reply(baseHash ? 409 : 400, `bad recipe: ${e.message}`, baseHash ? { 'x-delta-miss': '1' } : {});
    }

    // --- store when the shim asks ---.
    // The shim decides when to commit a new base; on a failed write we keep serving the old base
    // so deltas continue even when the free-plan write quota is exhausted.
    let stored = '0', currentBase = baseHash || '';
    if (resultHash && out.length + STORED_OVERHEAD <= KV_VALUE_MAX) {
      const waitRaw = Number(env.STORE_WAIT_MS);
      const waitMs = Number.isFinite(waitRaw) ? waitRaw : 500;
      // Only wait briefly on the critical path. Slow writes continue via waitUntil and still
      // advance the pin (the 409 path in the shim recovers if the write ultimately fails).
      const settled = encodeStored(out, key)
        .then((payload) => writeStored(env, mode, resultHash, payload, out.length))
        .then(() => 'ok', () => 'fail');
      let timer;
      const timedOut = new Promise((resolve) => { timer = setTimeout(() => resolve('timeout'), waitMs); });
      const outcome = await Promise.race([settled, timedOut]);
      clearTimeout(timer);
      if (outcome === 'ok') {
        stored = '1';
        currentBase = resultHash;
      } else if (outcome === 'timeout') {
        // Keep the STORE_WAIT_MS latency bound, but let the write finish and advance the pin.
        // Otherwise the base never refreshes and recipes grow until they approach a full body.
        ctx.waitUntil(settled);
        stored = '1';
        currentBase = resultHash;
      }
      // A hard 'fail' leaves the previous base in place.
    }

    // --- forward ---
    const h = new Headers();
    for (const [k, v] of req.headers) {
      if (STRIP_REQ.has(k) || k.startsWith('x-delta-') || k.startsWith('cf-') || k.startsWith('x-forwarded-')) continue;
      h.set(k, v);
    }
    const ct = req.headers.get('x-delta-ct');
    if (ct) h.set('content-type', ct);
    if (env.UPSTREAM_API_KEY) {
      h.set('authorization', `Bearer ${env.UPSTREAM_API_KEY}`);
      if (h.has('x-api-key')) h.set('x-api-key', env.UPSTREAM_API_KEY);
    }

    const up = await fetch(target, { method: 'POST', headers: h, body: out, redirect: 'manual' });

    const rh = new Headers();
    for (const [k, v] of up.headers) if (!STRIP_RES.has(k)) rh.set(k, v);
    rh.set('x-delta-worker', '1');
    rh.set('x-delta-stored', stored);
    rh.set('x-delta-base-current', currentBase);
    return new Response(up.body, { status: up.status, statusText: up.statusText, headers: rh });
  },
};
