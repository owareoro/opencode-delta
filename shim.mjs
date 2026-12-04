#!/usr/bin/env node
// shim.mjs — local proxy. All the clever work lives here.
//
//   OpenCode --(plain, localhost)--> shim --(tiny copy/insert recipe)--> Worker --> OpenCode Zen / Go
//
// * Only big POSTs to chat/messages/responses endpoints go through the Worker. Everything else
//   (GET /models, auth checks, ...) goes straight to the upstream, untouched.
// * Targets are allowlisted (default: opencode.ai only).
// * The shim keeps recent request bodies in memory, picks the one sharing the longest prefix with
//   the new body, and sends only a recipe: "copy these byte ranges, insert these bytes".
// * If the Worker no longer has the base (409), it re-sends once in full.
//
// Config (env):
//   WORKER_URL      https://<name>.<acct>.workers.dev/<PATH_SECRET>        (required)
//   SHIM_TOKEN      same value as the Worker secret                        (required)
//   PORT / HOST     default 8787 / 127.0.0.1
//   ALLOW_HOSTS     comma list, default "opencode.ai" ("*.example.com" ok)
//   ALIASES         JSON {"zen":"https://opencode.ai/zen","go":"https://opencode.ai/zen/go"}
//   DELTA_PATHS     regex for POST paths that use delta, default (chat/completions|messages|responses)$
//   STORE_MIN       only store bodies >= this many bytes in the Worker's KV (default 32768)
//   BASE_MIN        minimum shared prefix to bother with a base (default 4096)
//   CACHE_MB        memory for remembered bodies (default 256)
//   CACHE_COUNT     max remembered bodies, i.e. roughly concurrent sessions (default 16)
//   PIN_TTL_MS      max age of a committed pin in ms, default 86400000 (0 disables sweep)
//   STATS_FILE      path to persist stats across restarts (default: none)
//   STATS_SAVE_MS   interval for stat snapshots in ms, default 60000 (min 1000)
//   FALLBACK_DIRECT "0" to disable falling back to a direct upstream call if the Worker is broken
//   ALLOW_INSECURE  "1" allows http:// targets (tests only)

import http from 'node:http';
import crypto from 'node:crypto';
import zlib from 'node:zlib';
import { readFileSync, writeFileSync, renameSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import { promisify } from 'node:util';
import { pathToFileURL } from 'node:url';
import { commonLen, makeRecipe, encodeRecipe, encodeFull } from './diff.mjs';

const gzip = promisify(zlib.gzip);
const gunzip = promisify(zlib.gunzip);
const brotliDecompress = promisify(zlib.brotliDecompress);
const zstdDecompress = promisify(zlib.zstdDecompress);
const MiB = 1048576;
const HOP = new Set([
  'host', 'connection', 'content-length', 'transfer-encoding', 'keep-alive', 'te', 'trailer',
  'upgrade', 'proxy-authorization', 'proxy-authenticate', 'accept-encoding', 'content-encoding', 'expect',
]);
const STRIP_RES = new Set(['connection', 'keep-alive', 'transfer-encoding', 'content-length', 'content-encoding']);

export function configFromEnv(env = process.env) {
  return {
    port: Number(env.PORT) || 8787,
    host: env.HOST || '127.0.0.1',
    workerUrl: (env.WORKER_URL || '').replace(/\/+$/, ''),
    token: env.SHIM_TOKEN || '',
    allowHosts: (env.ALLOW_HOSTS || 'opencode.ai').split(',').map((s) => s.trim().toLowerCase()).filter(Boolean),
    aliases: env.ALIASES
      ? JSON.parse(env.ALIASES)
      : { zen: 'https://opencode.ai/zen', go: 'https://opencode.ai/zen/go' },
    deltaPaths: new RegExp(env.DELTA_PATHS || '/(chat/completions|messages|responses)$'),
    storeMin: Number(env.STORE_MIN) || 32768,
    storeDeltaMin: Number.isFinite(Number(env.STORE_DELTA_MIN)) ? Number(env.STORE_DELTA_MIN) : 64 * 1024,
    storeAgeMs: (Number.isFinite(Number(env.STORE_AGE_MAX)) ? Number(env.STORE_AGE_MAX) : 3600) * 1000,
    baseMin: Number(env.BASE_MIN) || 4096,
    cacheBytes: (Number(env.CACHE_MB) || 256) * MiB,
    cacheCount: Number(env.CACHE_COUNT) || 16,
    maxBody: 256 * MiB,
    fallbackDirect: env.FALLBACK_DIRECT !== '0',
    pinTtlMs: Number.isFinite(Number(env.PIN_TTL_MS)) && Number(env.PIN_TTL_MS) >= 0
      ? Number(env.PIN_TTL_MS) : 86400000,
    statsFile: env.STATS_FILE || '',
    statsSaveMs: Number.isFinite(Number(env.STATS_SAVE_MS)) && Number(env.STATS_SAVE_MS) >= 1000
      ? Number(env.STATS_SAVE_MS) : 60000,
    // auto: gzip the fallback only if the incoming request was compressed; 1/0 force it.
    fallbackGzip: env.FALLBACK_GZIP === '1' ? true : env.FALLBACK_GZIP === '0' ? false : 'auto',
    pinBase: env.PIN_BASE !== '0',
    allowInsecure: env.ALLOW_INSECURE === '1',
    quiet: env.QUIET === '1',
    trace: env.SHIM_TRACE === '1',
  };
}

class BodyCache {
  constructor(maxBytes, maxCount) { this.m = new Map(); this.bytes = 0; this.maxBytes = maxBytes; this.maxCount = maxCount; }
  put(hash, buf) {
    if (this.m.has(hash)) { this.bytes -= this.m.get(hash).length; this.m.delete(hash); }
    this.m.set(hash, buf); this.bytes += buf.length;
    while (this.m.size > this.maxCount || this.bytes > this.maxBytes) {
      const [k, v] = this.m.entries().next().value;
      this.m.delete(k); this.bytes -= v.length;
    }
  }
  delete(hash) { const v = this.m.get(hash); if (v) { this.bytes -= v.length; this.m.delete(hash); } }
  entries() { return this.m.entries(); } // oldest -> newest
}

const sha256 = (buf) => crypto.createHash('sha256').update(buf).digest('hex');
const kb = (n) => `${(n / 1024).toFixed(1)}K`;

/** Byte counts in the health response are for humans; counters and timings stay numeric. */
export function humanBytes(n) {
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let v = n, i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${i === 0 ? v : v.toFixed(1)} ${units[i]}`;
}

/** Write a stats snapshot atomically. No-op when no file is configured. */
export function saveStats(stats, file) {
  if (!file) return;
  mkdirSync(dirname(file), { recursive: true });
  const tmp = `${file}.tmp`;
  writeFileSync(tmp, JSON.stringify({ savedAt: new Date().toISOString(), stats }));
  renameSync(tmp, file);
}

/** Restore counters from a saveStats snapshot. A missing or corrupt file is ignored. */
export function loadStats(stats, file) {
  if (!file) return;
  try {
    const saved = JSON.parse(readFileSync(file, 'utf8'))?.stats;
    if (!saved || typeof saved !== 'object') return;
    for (const k of new Set([...Object.keys(stats), 'lastError'])) {
      const v = saved[k];
      if (typeof stats[k] === 'number' && Number.isFinite(v)) stats[k] = v;
      else if (k === 'lastError' && v && typeof v === 'object' && !Array.isArray(v)) stats[k] = v;
    }
  } catch (e) {
    console.error('[shim] could not load stats from', file, '-', e.message);
  }
}

/** Drop pins whose last committed base is older than ttlMs. Returns the count removed. */
export function sweepPins(pinned, ttlMs, now = Date.now()) {
  if (!(ttlMs > 0)) return 0;
  const cutoff = now - ttlMs;
  let n = 0;
  for (const [k, v] of pinned) {
    if (v.at < cutoff) { pinned.delete(k); n++; }
  }
  return n;
}

export function createShim(cfg) {
  const cache = new BodyCache(cfg.cacheBytes, cfg.cacheCount);
  const stats = {
    requests: 0, delta: 0, passthrough: 0, fullUploads: 0, misses: 0, fallbacks: 0,
    origBytes: 0, wireBytes: 0, incomingBytes: 0, compressedRequests: 0, fallbackWireBytes: 0,
    totalMs: 0, lastMs: 0, workerMs: 0, pipeMs: 0, stores: 0, altBaseRetries: 0,
    fbNetwork: 0, fb5xx: 0, fb4xx: 0, fbNoHeader: 0,
  };
  // One committed base per OpenCode session, so concurrent sessions don't churn each other's base.
  const pinned = new Map();
  const sessionKey = (req) => String(
    req.headers['x-opencode-session'] || req.headers['x-opencode-session-id'] ||
    req.headers['x-session-id'] || 'default'
  );
  const log = (...a) => { if (!cfg.quiet) console.error('[shim]', ...a); };
  const trace = (...a) => { if (cfg.trace) console.error('[trace]', ...a); };

  loadStats(stats, cfg.statsFile);
  if (cfg.statsFile) {
    const t = setInterval(() => saveStats(stats, cfg.statsFile), cfg.statsSaveMs);
    t.unref();
  }
  if (cfg.pinTtlMs > 0) {
    const t = setInterval(() => {
      const n = sweepPins(pinned, cfg.pinTtlMs);
      if (n) log(`swept ${n} expired pin(s)`);
    }, Math.min(cfg.pinTtlMs, 3600000));
    t.unref();
  }

  // ---------- target resolution + allowlist ----------
  function hostAllowed(h) {
    return cfg.allowHosts.some((p) => (p.startsWith('*.') ? h.endsWith(p.slice(1)) : h === p));
  }

  function resolveTarget(rawUrl) {
    const q = rawUrl.indexOf('?');
    const path = q < 0 ? rawUrl : rawUrl.slice(0, q);
    const query = q < 0 ? '' : rawUrl.slice(q);
    let target;
    try {
      if (path.startsWith('/r/')) {
        // /r/https://host/path  (tolerates a collapsed "https:/host")
        const m = /^(https?):\/{1,2}/i.exec(path.slice(3));
        if (!m) return null;
        target = new URL(`${m[1].toLowerCase()}://${path.slice(3 + m[0].length)}${query}`);
      } else {
        const m = /^\/([A-Za-z0-9_-]+)(\/.*)?$/.exec(path);
        if (!m || !Object.hasOwn(cfg.aliases, m[1])) return null;
        target = new URL(`${cfg.aliases[m[1]].replace(/\/+$/, '')}${m[2] || ''}${query}`);
      }
    } catch { return null; }
    const okScheme = target.protocol === 'https:' || (cfg.allowInsecure && target.protocol === 'http:');
    if (!okScheme || target.username || target.password) return null;
    if (target.port && !cfg.allowInsecure) return null;
    if (!hostAllowed(target.hostname)) return null;
    return target;
  }

  // ---------- helpers ----------
  function localHostOk(req) {
    const h = (req.headers.host || '').toLowerCase().replace(/:\d+$/, '');
    return h === '127.0.0.1' || h === 'localhost' || h === '[::1]';
  }

  async function readBody(req) {
    const chunks = []; let n = 0;
    for await (const c of req) {
      n += c.length;
      if (n > cfg.maxBody) throw Object.assign(new Error('request too large'), { status: 413 });
      chunks.push(c);
    }
    req._wireIn = n; // actual bytes OpenCode sent -- what a direct (no-proxy) upload would cost
    let buf = Buffer.concat(chunks);
    const ce = (req.headers['content-encoding'] || 'identity').toLowerCase().trim();
    // Node's http server does not decode request bodies; do it here so the delta path
    // works with compressed requests too. The encoding header is stripped by forwardHeaders.
    if (ce === 'gzip') buf = await gunzip(buf);
    else if (ce === 'br') buf = await brotliDecompress(buf);
    else if (ce === 'zstd') buf = await zstdDecompress(buf);
    else if (ce !== 'identity' && ce !== '') throw Object.assign(new Error(`unsupported content-encoding: ${ce}`), { status: 415 });
    if (buf.length > cfg.maxBody) throw Object.assign(new Error('request too large'), { status: 413 });
    req._decodedEncoding = ce === '' ? 'identity' : ce;
    return buf;
  }

  function forwardHeaders(req) {
    const h = {};
    for (const [k, v] of Object.entries(req.headers)) if (!HOP.has(k)) h[k] = Array.isArray(v) ? v.join(', ') : v;
    return h;
  }

  async function pipeResponse(r, res) {
    const headers = {};
    for (const [k, v] of r.headers) if (!STRIP_RES.has(k) && !k.startsWith('x-delta-')) headers[k] = v;
    if (r.status >= 400) {
      const errBody = (await r.clone().text().catch(() => '')).slice(0, 2000);
      stats.lastError = { status: r.status, body: errBody, at: new Date().toISOString() };
      log(`!! response ${r.status}: ${errBody.slice(0, 240)}`);
    }
    trace('pipe start', r.status, 'ct', r.headers.get('content-type'), 'te', r.headers.get('transfer-encoding'), 'len', r.headers.get('content-length'));
    res.writeHead(r.status, headers);
    res.flushHeaders();
    if (!r.body) { trace('pipe end (no body)'); return res.end(); }
    let bytes = 0, chunks = 0;
    const t0 = Date.now();
    try {
      for await (const chunk of r.body) {
        bytes += chunk.length; chunks++;
        if (!res.write(chunk)) await once(res, 'drain');
      }
      res.end();
      stats.pipeMs += Date.now() - t0;
      trace('pipe end', { bytes, chunks, ms: Date.now() - t0, finished: res.writableFinished });
    } catch (e) {
      trace('pipe error', e.message, { bytes, chunks, ms: Date.now() - t0 });
      res.destroy();
    }
  }

  // ---------- delta planning ----------
  function plan(body, key) {
    // With pinning, always diff against this session's committed base so one base can serve
    // several turns. Without it, fall back to the best-matching cached body.
    const pin = pinned.get(key);
    if (cfg.pinBase && pin) {
      const n = commonLen(pin.body, 0, body, 0);
      if (n >= cfg.baseMin) {
        const recipe = encodeRecipe(makeRecipe(pin.body, body), body);
        if (recipe.length < body.length * 0.9) return { baseHash: pin.hash, recipe, shared: n };
      }
    }
    let best = null, bestHash = null, bestN = 0;
    for (const [h, buf] of cache.entries()) { // oldest -> newest, so ties go to the newest
      if (cfg.pinBase && pin && h === pin.hash) continue;
      const n = commonLen(buf, 0, body, 0);
      if (n >= bestN) { best = buf; bestHash = h; bestN = n; }
    }
    if (best && bestN >= cfg.baseMin) {
      const recipe = encodeRecipe(makeRecipe(best, body), body);
      if (recipe.length < body.length * 0.9) return { baseHash: bestHash, recipe, shared: bestN };
    }
    return { baseHash: null, recipe: encodeFull(body), shared: 0 };
  }

  async function sendViaWorker(req, target, body, p, hash, store, signal) {
    let payload = p.recipe, enc = 'identity';
    if (payload.length >= 512) {
      const z = await gzip(payload, { level: 6 });
      if (z.length < payload.length * 0.95) { payload = z; enc = 'gzip'; }
    }
    const headers = {
      ...forwardHeaders(req),
      'content-type': 'application/octet-stream',
      'x-delta-ct': req.headers['content-type'] || 'application/json',
      'x-shim-token': cfg.token,
      'x-delta-target': target.href,
      'x-delta-len': String(body.length),
      'x-delta-enc': enc,
    };
    if (p.baseHash) headers['x-delta-base'] = p.baseHash;
    if (store) headers['x-delta-result'] = hash;
    const r = await fetch(`${cfg.workerUrl}/relay`, { method: 'POST', headers, body: payload, signal, redirect: 'manual' });
    return { r, wire: payload.length };
  }

  // ---------- request paths ----------
  async function passthrough(req, res, target, body, signal, opts = {}) {
    stats.passthrough++;
    const headers = forwardHeaders(req);
    let out = body;
    // Only the Worker-unavailable fallback opts in; normal passthrough stays untouched.
    if (opts.gzip && body.length >= 512 && req.method !== 'GET' && req.method !== 'HEAD') {
      out = await gzip(body, { level: 6 });
      headers['content-encoding'] = 'gzip';
    }
    trace('direct send', req.method, target.href, { body: body.length, wire: out.length, gzip: !!headers['content-encoding'] });
    const t0 = Date.now();
    const r = await fetch(target, {
      method: req.method, headers,
      body: req.method === 'GET' || req.method === 'HEAD' ? undefined : out,
      signal, redirect: 'manual',
    });
    trace('direct response', r.status, { ms: Date.now() - t0, ct: r.headers.get('content-type'), te: r.headers.get('transfer-encoding') });
    await pipeResponse(r, res);
    return out.length;
  }

  async function relayDelta(req, res, target, body, signal) {
    const hash = sha256(body);
    const key = sessionKey(req);
    const pin = pinned.get(key);
    let p = plan(body, key);
    // The shim owns the write decision: reuse this session's committed base until the recipe
    // grows past STORE_DELTA_MIN or the base ages past STORE_AGE_MAX. On a failed write, keep
    // the old base instead of re-uploading every turn.
    const age = pin ? Date.now() - pin.at : Infinity;
    const shouldStore = !cfg.pinBase || !pin ||
      p.recipe.length >= cfg.storeDeltaMin || age >= cfg.storeAgeMs;
    let store = body.length >= cfg.storeMin && shouldStore;
    trace('worker send', req.method, req.url, { body: body.length, base: !!p.baseHash, recipe: p.recipe.length, store });
    let totalWire = 0, networkRetried = false;
    async function sendAttempt(planObj, doStore) {
      for (;;) {
        const tw0 = Date.now();
        const attempt = await sendViaWorker(req, target, body, planObj, hash, doStore, signal).catch((e) => ({ err: e }));
        const ms = Date.now() - tw0;
        stats.workerMs += ms;
        totalWire += attempt.wire || 0;
        trace('worker response', attempt.r ? attempt.r.status : 'network error', {
          ms, worker: attempt.r?.headers.get('x-delta-worker'), stored: attempt.r?.headers.get('x-delta-stored'),
          ct: attempt.r?.headers.get('content-type'), te: attempt.r?.headers.get('transfer-encoding'),
          err: attempt.err?.message, code: attempt.err?.cause?.code,
        });
        // Retry at most once on a network-level failure (fbNetwork); HTTP responses (5xx/4xx/no-header) never retry.
        if (attempt.r || networkRetried || signal?.aborted) return attempt;
        networkRetried = true;
        trace('worker network retry', req.method, req.url, { err: attempt.err?.message, code: attempt.err?.cause?.code });
        await sleep(50, undefined, signal ? { signal } : undefined).catch(() => {});
        if (signal?.aborted) return attempt;
      }
    }
    let { r, err } = await sendAttempt(p, store);

    if (r && r.status === 409 && r.headers.get('x-delta-miss')) {
      stats.misses++;
      if (p.baseHash) cache.delete(p.baseHash);
      if (cfg.pinBase) pinned.delete(key);
      await r.arrayBuffer().catch(() => {});

      // Middle ground before a full resend: try another cached body as the base.
      // This commonly happens when an optimistic pin's background write hasn't landed yet;
      // the previous, confirmed base is still in KV and in our cache.
      const candidates = [...cache.entries()]
        .filter(([h]) => h !== p.baseHash)
        .map(([h, buf]) => {
          const n = commonLen(buf, 0, body, 0);
          return { h, n, recipe: n >= cfg.baseMin ? encodeRecipe(makeRecipe(buf, body), body) : null };
        })
        .filter((c) => c.recipe && c.recipe.length < body.length * 0.9)
        .sort((a, b) => b.n - a.n)
        .slice(0, 3);

      for (const c of candidates) {
        stats.altBaseRetries++;
        p = { baseHash: c.h, recipe: c.recipe, shared: c.n };
        store = body.length >= cfg.storeMin;
        ({ r, err } = await sendAttempt(p, store));
        if (!r || r.status !== 409 || !r.headers.get('x-delta-miss')) break;
        cache.delete(c.h);
        await r.arrayBuffer().catch(() => {});
      }

      if (r && r.status === 409 && r.headers.get('x-delta-miss')) {
        p = { baseHash: null, recipe: encodeFull(body), shared: 0 };
        store = body.length >= cfg.storeMin; // a lost base must always be re-stored
        ({ r, err } = await sendAttempt(p, store));
      }
    }

    const workerBroke = !r || !r.headers.get('x-delta-worker');
    if (workerBroke && cfg.fallbackDirect) {
      stats.fallbacks++;
      const reason = !r ? 'fbNetwork'
        : r.status >= 500 ? 'fb5xx'
        : r.status >= 400 ? 'fb4xx'
        : 'fbNoHeader';
      stats[reason]++;
      const useGzip = cfg.fallbackGzip === true ||
        (cfg.fallbackGzip === 'auto' && !!req._decodedEncoding && req._decodedEncoding !== 'identity');
      log(`!! Worker unavailable [${reason}] (${r ? `HTTP ${r.status}` : `network error: ${err?.cause?.code || err?.message || 'unknown'}`}); ` +
        `wasted ${kb(totalWire)} on Worker; sending DIRECT` + (useGzip ? ' gzip' : ' full body') + ` ${kb(body.length)}`);
      if (r) await r.arrayBuffer().catch(() => {});
      stats.origBytes += body.length;
      const directWire = await passthrough(req, res, target, body, signal, { gzip: !!useGzip });
      // The failed Worker upload was real bytes on the wire too; fallbackWireBytes stays direct-only.
      stats.wireBytes += directWire + totalWire;
      stats.fallbackWireBytes += directWire;
      return;
    }
    if (!r) throw new Error('Worker unreachable');

    if (r.status === 401) log('!! Worker rejected SHIM_TOKEN (401)');
    const stored = r.headers.get('x-delta-stored') === '1';
    const currentBase = r.headers.get('x-delta-base-current');
    if (stored) {
      stats.stores++;
      if (store) cache.put(hash, body);
      if (cfg.pinBase) pinned.set(key, { hash, body, at: Date.now() });
    } else if (cfg.pinBase && currentBase && pin && currentBase !== pin.hash) {
      // Worker kept or switched to a different base; follow it.
      pinned.delete(key);
    }

    stats.delta++; if (!p.baseHash) stats.fullUploads++;
    stats.origBytes += body.length; stats.wireBytes += totalWire;
    const compressed = req._decodedEncoding && req._decodedEncoding !== 'identity';
    const inNote = compressed
      ? `in ${req._decodedEncoding} ${kb(req._wireIn)} (decoded ${kb(body.length)})`
      : `in plain ${kb(req._wireIn)}`;
    log(`${req.method} ${new URL(req.url, 'http://x').pathname}  session=${key}  ${inNote} -> wire ${kb(totalWire)}` +
      (p.baseHash ? `  (${((p.shared / body.length) * 100).toFixed(0)}% shared prefix)` : '  (full)'));
    await pipeResponse(r, res);
  }

  async function handle(req, res) {
    // Drive-by protection: a web page in your browser must not be able to use this relay.
    if (!localHostOk(req) || req.headers.origin || req.headers['sec-fetch-site']) {
      res.writeHead(403); return res.end('forbidden');
    }
    if (req.url === '/__shim/health') {
      const view = { ...stats };
      for (const k of ['origBytes', 'wireBytes', 'incomingBytes', 'fallbackWireBytes']) view[k] = humanBytes(stats[k]);
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ ok: true, stats: view, pinnedBases: pinned.size, pinnedKeys: [...pinned.keys()], cachedBodies: cache.m.size, cachedBytes: humanBytes(cache.bytes) }));
    }
    const target = resolveTarget(req.url);
    if (!target) { res.writeHead(404); return res.end('unknown or disallowed target'); }

    stats.requests++;
    const t0 = Date.now();
    const body = await readBody(req);
    stats.incomingBytes += req._wireIn;
    if (req._decodedEncoding && req._decodedEncoding !== 'identity') stats.compressedRequests++;
    trace('request', req.method, req.url, { wireIn: req._wireIn, decoded: body.length, ct: req.headers['content-type'], ce: req._decodedEncoding });
    const ac = new AbortController();
    res.on('close', () => {
      const ms = Date.now() - t0;
      stats.totalMs += ms; stats.lastMs = ms;
      trace('client close', req.url, { finished: res.writableFinished, aborted: ac.signal.aborted, ms });
      if (!res.writableFinished) ac.abort();
    });

    // Compressed bodies are decoded in readBody, so content-encoding no longer excludes the delta path.
    const eligible = req.method === 'POST' && cfg.deltaPaths.test(target.pathname) &&
      /json/i.test(req.headers['content-type'] || '') && body.length > 0 && cfg.workerUrl && cfg.token;
    return eligible ? relayDelta(req, res, target, body, ac.signal) : passthrough(req, res, target, body, ac.signal);
  }

  const server = http.createServer((req, res) => {
    handle(req, res).catch((e) => {
      trace('handler error', e.message, e.cause?.code, e.cause?.message, e.stack?.split('\n')[1]?.trim());
      log('error:', e.message);
      if (!res.headersSent) { res.writeHead(e.status || 502, { 'content-type': 'text/plain' }); res.end(`shim error: ${e.message}`); }
      else res.destroy();
    });
  });
  server.on('connection', (s) => s.setNoDelay(true));
  server.requestTimeout = 0; // long streaming responses
  server.headersTimeout = 60_000;
  return { server, stats, cache };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const cfg = configFromEnv();
  if (!cfg.workerUrl || !cfg.token) {
    console.error('Set WORKER_URL and SHIM_TOKEN (see README). Running as a plain allowlisted proxy, no delta.');
  }
  const { server, stats } = createShim(cfg);
  // node --watch sends SIGTERM on a source edit; save before it exits so a restart is cheap.
  const shutdown = () => { saveStats(stats, cfg.statsFile); process.exit(0); };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
  server.listen(cfg.port, cfg.host, () => {
    console.error(`[shim] listening on http://${cfg.host}:${cfg.port}  allow=${cfg.allowHosts.join(',')}  worker=${cfg.workerUrl ? 'yes' : 'NO'}`);
  });
}
