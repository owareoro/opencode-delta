import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import crypto from 'node:crypto';
import zlib from 'node:zlib';
import worker, { applyRecipe } from './worker.mjs';
import { makeRecipe, encodeRecipe } from './diff.mjs';
import { createShim, configFromEnv, loadStats, saveStats, sweepPins } from './shim.mjs';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

// ---------------------------------------------------------------- helpers
const listen = (server) => new Promise((r) => server.listen(0, '127.0.0.1', () => r(server.address().port)));
const close = (server) => new Promise((r) => { server.closeAllConnections?.(); server.close(r); });

let seed = 12345;
const rnd = () => ((seed = (seed * 1664525 + 1013904223) >>> 0) / 2 ** 32);
const words = ['alpha', 'beta', 'gamma', 'delta', 'tool_use', 'function', 'return', 'const', '{"a":1}', 'path/to/file.ts'];
function text(bytes) {
  let s = '';
  while (s.length < bytes) s += words[(rnd() * words.length) | 0] + (rnd() < 0.2 ? crypto.randomBytes(6).toString('hex') : '') + ' ';
  return s.slice(0, bytes);
}

function fakeKV() {
  const m = new Map();
  let writes = 0, failWrites = false, writeDelay = 0;
  return {
    store: m,
    set failWrites(v) { failWrites = v; },
    set writeDelay(v) { writeDelay = v; },
    get writes() { return writes; },
    async get(k) { const b = m.get(k)?.value; return b ? b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength) : null; },
    async getWithMetadata(k) {
      const rec = m.get(k);
      if (!rec) return { value: null, metadata: null };
      return {
        value: rec.value.buffer.slice(rec.value.byteOffset, rec.value.byteOffset + rec.value.byteLength),
        metadata: rec.metadata,
      };
    },
    async put(k, v, opts) {
      if (writeDelay) await new Promise((r) => setTimeout(r, writeDelay));
      if (failWrites) throw new Error('KV write quota exceeded');
      m.set(k, { value: Buffer.from(v), metadata: opts?.metadata || null, opts });
      writes++;
    },
  };
}

function fakeR2() {
  const m = new Map();
  let writes = 0, failWrites = false;
  return {
    store: m,
    set failWrites(v) { failWrites = v; },
    get writes() { return writes; },
    async get(k) {
      const body = m.get(k)?.body;
      return body
        ? { arrayBuffer: async () => body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength) }
        : null;
    },
    async put(k, v, opts) {
      if (failWrites) throw new Error('R2 write failed');
      m.set(k, { body: Buffer.from(v), customMetadata: opts?.customMetadata || null });
      writes++;
    },
  };
}

async function startUpstream() {
  const seen = [];
  const server = http.createServer(async (req, res) => {
    const chunks = []; for await (const c of req) chunks.push(c);
    let body = Buffer.concat(chunks);
    if ((req.headers['content-encoding'] || '').toLowerCase() === 'gzip') body = zlib.gunzipSync(body);
    seen.push({ method: req.method, url: req.url, headers: req.headers, body });
    if (req.method === 'GET') { res.writeHead(200, { 'content-type': 'application/json' }); return res.end('{"data":[]}'); }
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write('data: 1\n\n');
    await new Promise((r) => setTimeout(r, 200));
    res.end('data: 2\n\n');
  });
  return { server, seen, port: await listen(server) };
}

async function startWorker(overrides = {}) {
  const kv = fakeKV();
  const r2 = fakeR2();
  const state = { requests: 0, fail: false, status: 0, noHeader: false, dropCount: 0 };
  const env = {
    PATH_SECRET: 's3cret', SHIM_TOKEN: 'tok', ALLOW_HOSTS: '127.0.0.1', ALLOW_HTTP: '1', KV: kv, R2: r2,
    ENC_KEY: Buffer.from('0123456789abcdef0123456789abcdef').toString('base64'),
    ...overrides,
  };
  const server = http.createServer(async (req, res) => {
    if (state.dropCount > 0) { state.requests++; state.dropCount--; req.socket.destroy(); return; }
    const chunks = []; for await (const c of req) chunks.push(c);
    state.requests++;
    if (state.fail) { res.writeHead(502); return res.end('bad gateway'); }
    if (state.status) { res.writeHead(state.status); return res.end('bad'); }
    if (state.noHeader) { res.writeHead(200, { 'content-type': 'application/json' }); return res.end('{}'); }
    const request = new Request('http://worker.test' + req.url, {
      method: req.method, headers: req.headers, body: req.method === 'GET' ? undefined : Buffer.concat(chunks),
    });
    const pending = [];
    let r;
    try { r = await worker.fetch(request, env, { waitUntil: (p) => pending.push(p) }); }
    catch (e) { res.writeHead(500); return res.end(`worker threw: ${e.message}`); }
    res.writeHead(r.status, Object.fromEntries(r.headers));
    if (r.body) for await (const c of r.body) res.write(c);
    res.end();
    await Promise.all(pending);
  });
  return { server, kv, r2, state, env, port: await listen(server) };
}

async function startAll(shimOverrides = {}, workerOverrides = {}) {
  const up = await startUpstream();
  const w = await startWorker(workerOverrides);
  const cfg = {
    ...configFromEnv({}),
    workerUrl: `http://127.0.0.1:${w.port}/s3cret`, token: 'tok',
    allowHosts: ['127.0.0.1'], allowInsecure: true, quiet: true,
    aliases: { zen: `http://127.0.0.1:${up.port}/zen` },
    ...shimOverrides,
  };
  const shim = createShim(cfg);
  const shimPort = await listen(shim.server);
  return {
    up, w, shim, shimPort, base: `http://127.0.0.1:${shimPort}`,
    async stop() { await Promise.all([close(up.server), close(w.server), close(shim.server)]); },
  };
}

// Simulates OpenCode: grows by an assistant+tool-result pair each turn, moves cache_control to the last 2 messages,
// and puts a big tools array AFTER the messages (so the diff must handle a changing middle and a stable tail).
function session() {
  const history = [{ role: 'system', text: text(6000) }, { role: 'user', text: 'fix the bug' }];
  const tools = Array.from({ length: 30 }, (_, i) => ({ name: `tool_${i}`, description: text(500) }));
  return {
    add(kbs) { history.push({ role: 'assistant', text: text(300) }, { role: 'user', text: text(kbs * 1024) }); },
    body() {
      const n = history.length;
      const messages = history.map((m, i) => ({
        role: m.role,
        content: [{ type: 'text', text: m.text, ...(i >= n - 2 ? { cache_control: { type: 'ephemeral' } } : {}) }],
      }));
      return Buffer.from(JSON.stringify({ model: 'x', messages, tools, stream: true }));
    },
  };
}

const post = (url, body, headers = {}) =>
  fetch(url, { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body });

const postGzip = (url, body, headers = {}) =>
  post(url, zlib.gzipSync(body), { 'content-encoding': 'gzip', ...headers });

test('config: CACHE_COUNT is configurable', () => {
  assert.equal(configFromEnv({}).cacheCount, 16);
  assert.equal(configFromEnv({ CACHE_COUNT: '64' }).cacheCount, 64);
});

// ---------------------------------------------------------------- diff
test('diff: random edits always rebuild exactly, and local edits stay small', () => {
  for (let c = 0; c < 150; c++) {
    const base = Buffer.from(text(30000 + ((rnd() * 40000) | 0)));
    let next = Buffer.from(base);
    const edits = 1 + ((rnd() * 4) | 0);
    for (let e = 0; e < edits; e++) {
      const pos = (rnd() * next.length) | 0;
      const kind = rnd();
      if (kind < 0.4) next = Buffer.concat([next.subarray(0, pos), Buffer.from(text(1 + ((rnd() * 3000) | 0))), next.subarray(pos)]);
      else if (kind < 0.7) next = Buffer.concat([next.subarray(0, pos), next.subarray(Math.min(next.length, pos + 1 + ((rnd() * 5000) | 0)))]);
      else next = Buffer.concat([next.subarray(0, pos), Buffer.from('X'.repeat(1 + ((rnd() * 40) | 0))), next.subarray(pos + 20)]);
    }
    const recipe = encodeRecipe(makeRecipe(base, next), next);
    const out = applyRecipe(base, recipe, next.length);
    assert.ok(Buffer.from(out).equals(next), `case ${c} rebuilt wrongly`);
    if (edits === 1 && next.length > 30000) assert.ok(recipe.length < next.length * 0.35, `case ${c}: recipe ${recipe.length} of ${next.length}`);
  }
});

test('diff: unrelated bodies fall back to ~full insert but still rebuild', () => {
  const a = crypto.randomBytes(50000), b = crypto.randomBytes(50000);
  const out = applyRecipe(a, encodeRecipe(makeRecipe(a, b), b), b.length);
  assert.ok(Buffer.from(out).equals(b));
});

test('diff: big deletion (pruned tool output) is re-aligned', () => {
  const head = Buffer.from(text(20000)), gone = Buffer.from(text(200000)), tail = Buffer.from(text(60000));
  const base = Buffer.concat([head, gone, tail]);
  const next = Buffer.concat([head, Buffer.from('[output pruned]'), tail]);
  const recipe = encodeRecipe(makeRecipe(base, next), next);
  assert.ok(Buffer.from(applyRecipe(base, recipe, next.length)).equals(next));
  assert.ok(recipe.length < 1000, `recipe was ${recipe.length}`);
});

// ---------------------------------------------------------------- end to end
test('e2e: 12-turn session is byte-identical upstream and the wire size stays flat', async () => {
  const t = await startAll();
  try {
    const s = session();
    const wires = [], origs = [];
    for (let turn = 0; turn < 12; turn++) {
      s.add(16);
      const body = s.body();
      const before = t.shim.stats.wireBytes;
      const r = await post(`${t.base}/zen/v1/messages`, body, { authorization: 'Bearer real-key', 'x-test': 'yes' });
      assert.equal(r.status, 200);
      assert.equal(await r.text(), 'data: 1\n\ndata: 2\n\n');
      const got = t.up.seen.at(-1);
      assert.ok(got.body.equals(body), `turn ${turn}: upstream body differs`);
      assert.equal(got.url, '/zen/v1/messages');
      assert.equal(got.headers.authorization, 'Bearer real-key');
      assert.equal(got.headers['x-test'], 'yes');
      assert.equal(got.headers['content-type'], 'application/json');
      assert.equal(got.headers['x-shim-token'], undefined);
      origs.push(body.length); wires.push(t.shim.stats.wireBytes - before);
    }
    console.log('  orig KB:', origs.map((n) => (n / 1024) | 0).join(' '));
    console.log('  wire KB:', wires.map((n) => (n / 1024) | 0).join(' '));
    assert.ok(origs.at(-1) > 200 * 1024);
    for (const w of wires.slice(3)) assert.ok(w < 26 * 1024, `wire ${w}`); // ~16 KB new content per turn
    assert.ok(wires.at(-1) < origs.at(-1) * 0.12);
    assert.equal(t.shim.stats.misses, 0);
  } finally { await t.stop(); }
});

test('e2e: response streams through (first chunk arrives before the end)', async () => {
  const t = await startAll();
  try {
    const s = session(); s.add(40);
    const r = await post(`${t.base}/zen/v1/chat/completions`, s.body());
    const reader = r.body.getReader();
    const t0 = Date.now();
    await reader.read(); const first = Date.now() - t0;
    while (!(await reader.read()).done);
    const total = Date.now() - t0;
    assert.ok(total - first >= 120, `first=${first}ms total=${total}ms (not streamed?)`);
  } finally { await t.stop(); }
});

test('e2e: Worker lost its KV -> 409 -> one full resend, session continues', async () => {
  const t = await startAll();
  try {
    const s = session();
    for (let i = 0; i < 5; i++) { s.add(16); await (await post(`${t.base}/zen/v1/messages`, s.body())).text(); }
    t.w.kv.store.clear();
    s.add(16);
    const body = s.body();
    const r = await post(`${t.base}/zen/v1/messages`, body);
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.equal(t.shim.stats.misses, 1);
    // and the next turn is a delta again
    s.add(16);
    const before = t.shim.stats.wireBytes;
    await (await post(`${t.base}/zen/v1/messages`, s.body())).text();
    assert.ok(t.shim.stats.wireBytes - before < 26 * 1024);
  } finally { await t.stop(); }
});

test('e2e: parallel sessions each pick their own base', async () => {
  const t = await startAll();
  try {
    const a = session(), b = session();
    for (let i = 0; i < 4; i++) { a.add(16); b.add(16); await (await post(`${t.base}/zen/v1/messages`, a.body())).text(); await (await post(`${t.base}/zen/v1/messages`, b.body())).text(); }
    a.add(16);
    const before = t.shim.stats.wireBytes;
    await (await post(`${t.base}/zen/v1/messages`, a.body())).text();
    assert.ok(t.shim.stats.wireBytes - before < 26 * 1024);
  } finally { await t.stop(); }
});

test('e2e: broken Worker -> falls back to a direct upstream call', async () => {
  const t = await startAll();
  try {
    t.w.state.fail = true;
    const s = session(); s.add(40);
    const body = s.body();
    const r = await post(`${t.base}/zen/v1/chat/completions`, body);
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.equal(t.shim.stats.fallbacks, 1);
  } finally { await t.stop(); }
});

test('e2e: compressed request is decoded and still takes the delta path', async () => {
  const t = await startAll();
  try {
    const s = session(); s.add(16);
    const body = s.body();
    let r = await postGzip(`${t.base}/zen/v1/messages`, body);
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.equal(t.shim.stats.delta, 1);
    assert.equal(t.shim.stats.fallbacks, 0);
    s.add(16);
    const body2 = s.body();
    r = await postGzip(`${t.base}/zen/v1/messages`, body2);
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body2));
    assert.equal(t.shim.stats.compressedRequests, 2);
    assert.ok(t.shim.stats.incomingBytes > t.shim.stats.wireBytes);
    assert.ok(t.shim.stats.wireBytes < body2.length);
  } finally { await t.stop(); }
});

test('e2e: fallback gzips when explicitly enabled', async () => {
  const t = await startAll({ fallbackGzip: true });
  try {
    t.w.state.fail = true;
    const s = session(); s.add(40);
    const body = s.body();
    const r = await post(`${t.base}/zen/v1/chat/completions`, body);
    assert.equal(r.status, 200); await r.text();
    assert.equal(t.up.seen.at(-1).headers['content-encoding'], 'gzip');
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.ok(t.shim.stats.fallbackWireBytes < body.length);
  } finally { await t.stop(); }
});

test('e2e: auto fallback gzips when the incoming request was compressed', async () => {
  const t = await startAll();
  try {
    t.w.state.fail = true;
    const s = session(); s.add(40);
    const body = s.body();
    const r = await postGzip(`${t.base}/zen/v1/chat/completions`, body);
    assert.equal(r.status, 200); await r.text();
    assert.equal(t.up.seen.at(-1).headers['content-encoding'], 'gzip');
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.ok(t.shim.stats.fallbackWireBytes < body.length);
  } finally { await t.stop(); }
});

test('e2e: fallback stays plain by default', async () => {
  const t = await startAll();
  try {
    t.w.state.fail = true;
    const s = session(); s.add(40);
    const body = s.body();
    const r = await post(`${t.base}/zen/v1/chat/completions`, body);
    assert.equal(r.status, 200); await r.text();
    assert.equal(t.up.seen.at(-1).headers['content-encoding'], undefined);
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.equal(t.shim.stats.fallbackWireBytes, body.length);
  } finally { await t.stop(); }
});

test('e2e: GET /models bypasses the Worker', async () => {
  const t = await startAll();
  try {
    const r = await fetch(`${t.base}/zen/v1/models`, { headers: { authorization: 'Bearer k' } });
    assert.equal(r.status, 200); await r.text();
    assert.equal(t.w.state.requests, 0);
    assert.equal(t.up.seen.at(-1).headers.authorization, 'Bearer k');
  } finally { await t.stop(); }
});

// ---------------------------------------------------------------- security
test('shim: allowlist, browser-origin and Host checks', async () => {
  const t = await startAll();
  try {
    let r = await post(`${t.base}/r/https://evil.example/v1/messages`, '{}');
    assert.equal(r.status, 404);
    r = await post(`${t.base}/r/https://127.0.0.1@evil.example/v1/messages`, '{}');
    assert.equal(r.status, 404);
    r = await post(`${t.base}/nope/v1/messages`, '{}');
    assert.equal(r.status, 404);
    r = await post(`${t.base}/zen/v1/messages`, '{}', { origin: 'http://evil.example' });
    assert.equal(r.status, 403);
    const status = await new Promise((res) => {
      http.request({ host: '127.0.0.1', port: t.shimPort, path: '/zen/v1/models', headers: { host: 'evil.example' } }, (x) => { x.resume(); res(x.statusCode); }).end();
    });
    assert.equal(status, 403);
    assert.equal(t.up.seen.length, 0);
    // embedded form to an allowed host works
    r = await fetch(`${t.base}/r/http://127.0.0.1:${t.up.port}/zen/v1/models`);
    assert.equal(r.status, 200); await r.text();
  } finally { await t.stop(); }
});

test('worker: reuses one base until the diff threshold is reached', async () => {
  const t = await startAll({ storeDeltaMin: 1000000, storeAgeMs: 3600000 });
  try {
    const s = session();
    for (let i = 0; i < 12; i++) {
      s.add(16);
      const body = s.body();
      const r = await post(`${t.base}/zen/v1/messages`, body);
      assert.equal(r.status, 200); await r.text();
      assert.ok(t.up.seen.at(-1).body.equals(body), `turn ${i}: upstream body differs`);
    }
    assert.equal(t.w.kv.writes, 1);
    assert.equal(t.shim.stats.misses, 0);
  } finally { await t.stop(); }
});

test('worker: refreshes the base when it ages out', async () => {
  const t = await startAll({ storeDeltaMin: 1000000, storeAgeMs: 0 });
  try {
    const s = session();
    for (let i = 0; i < 6; i++) {
      s.add(16);
      const body = s.body();
      const r = await post(`${t.base}/zen/v1/messages`, body);
      assert.equal(r.status, 200); await r.text();
      assert.ok(t.up.seen.at(-1).body.equals(body));
    }
    assert.equal(t.w.kv.writes, 6);
  } finally { await t.stop(); }
});

test('worker: slow KV writes finish in background and still advance the pin', async () => {
  const t = await startAll({ storeDeltaMin: 1, storeAgeMs: 3600000 }, { STORE_WAIT_MS: '20' });
  try {
    const s = session();
    s.add(16);
    let r = await post(`${t.base}/zen/v1/messages`, s.body());
    assert.equal(r.status, 200); await r.text();

    t.w.kv.writeDelay = 600;
    s.add(16);
    const body = s.body();
    const before = t.shim.stats.wireBytes;
    const t0 = Date.now();
    r = await post(`${t.base}/zen/v1/messages`, body);
    const elapsed = Date.now() - t0;
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.ok(elapsed < 400, `request waited ${elapsed}ms for a slow KV write`);
    assert.ok(t.shim.stats.wireBytes - before < 26 * 1024);
    assert.equal(t.shim.stats.misses, 0);

    // The background write must land, so the next turn uses the new base with no 409.
    await new Promise((resolve) => setTimeout(resolve, 700));
    s.add(16);
    const body2 = s.body();
    const before2 = t.shim.stats.wireBytes;
    r = await post(`${t.base}/zen/v1/messages`, body2);
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body2));
    assert.ok(t.shim.stats.wireBytes - before2 < 26 * 1024);
    assert.equal(t.shim.stats.misses, 0);
  } finally { await t.stop(); }
});

test('worker: a 409 retries against another cached base before a full resend', async () => {
  const t = await startAll({ storeDeltaMin: 1, storeAgeMs: 3600000 }, { STORE_WAIT_MS: '20' });
  try {
    const s = session();
    s.add(16);
    let r = await post(`${t.base}/zen/v1/messages`, s.body());
    assert.equal(r.status, 200); await r.text();
    const fullUploads = t.shim.stats.fullUploads;

    t.w.kv.writeDelay = 600;
    s.add(16);
    r = await post(`${t.base}/zen/v1/messages`, s.body());
    assert.equal(r.status, 200); await r.text();

    // Immediately follow up: the optimistic pin's background write hasn't landed, so KV
    // misses it. The shim should retry a delta against the previous confirmed base.
    s.add(16);
    const body = s.body();
    const before = t.shim.stats.wireBytes;
    r = await post(`${t.base}/zen/v1/messages`, body);
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.equal(t.shim.stats.misses, 1);
    assert.ok(t.shim.stats.altBaseRetries >= 1, 'expected an alternative-base retry');
    assert.equal(t.shim.stats.fullUploads, fullUploads, 'should not have fallen back to a full upload');
    assert.ok(t.shim.stats.wireBytes - before < 60 * 1024);
  } finally { await t.stop(); }
});

test('worker: STORE_WAIT_MS=0 recovers a failed background write via cached base', async () => {
  const t = await startAll({ storeDeltaMin: 1, storeAgeMs: 3600000 }, { STORE_WAIT_MS: '0' });
  try {
    const s = session();
    s.add(16);
    let r = await post(`${t.base}/zen/v1/messages`, s.body());
    assert.equal(r.status, 200); await r.text();
    const fullUploads = t.shim.stats.fullUploads;

    t.w.kv.writeDelay = 100;
    t.w.kv.failWrites = true;
    s.add(16);
    r = await post(`${t.base}/zen/v1/messages`, s.body());
    assert.equal(r.status, 200); await r.text();

    s.add(16);
    const body = s.body();
    r = await post(`${t.base}/zen/v1/messages`, body);
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.equal(t.shim.stats.misses, 1);
    assert.ok(t.shim.stats.altBaseRetries >= 1);
    assert.equal(t.shim.stats.fullUploads, fullUploads);
  } finally { await t.stop(); }
});

test('worker: keeps a separate pinned base per session', async () => {
  const t = await startAll({ storeDeltaMin: 1000000, storeAgeMs: 3600000 });
  try {
    const a = session(), b = session();
    for (let i = 0; i < 4; i++) {
      a.add(16); b.add(16);
      for (const [id, s] of [['s1', a], ['s2', b]]) {
        const body = s.body();
        const r = await post(`${t.base}/zen/v1/messages`, body, { 'x-opencode-session': id });
        assert.equal(r.status, 200); await r.text();
        assert.ok(t.up.seen.at(-1).body.equals(body), `${id} turn ${i}: upstream body differs`);
      }
    }
    const health = await (await fetch(`${t.base}/__shim/health`)).json();
    assert.equal(health.pinnedBases, 2);
    assert.equal(t.w.kv.writes, 2);
    assert.equal(t.shim.stats.misses, 0);
  } finally { await t.stop(); }
});

test('worker: keeps using the old base when KV writes run out', async () => {
  const t = await startAll({ storeDeltaMin: 1000000, storeAgeMs: 3600000 });
  try {
    const s = session();
    const turn = async () => {
      s.add(16);
      const body = s.body();
      const r = await post(`${t.base}/zen/v1/messages`, body);
      assert.equal(r.status, 200); await r.text();
      assert.ok(t.up.seen.at(-1).body.equals(body));
    };
    for (let i = 0; i < 3; i++) await turn();
    assert.equal(t.w.kv.writes, 1);
    t.w.kv.failWrites = true;
    const before = t.shim.stats.wireBytes;
    for (let i = 0; i < 3; i++) await turn();
    assert.equal(t.w.kv.writes, 1);
    assert.equal(t.shim.stats.misses, 0);
    assert.ok(t.shim.stats.wireBytes - before < 60 * 1024);
  } finally { await t.stop(); }
});

test('worker: default thresholds reduce KV writes', async () => {
  const t = await startAll();
  try {
    const s = session();
    for (let i = 0; i < 12; i++) {
      s.add(16);
      const body = s.body();
      const r = await post(`${t.base}/zen/v1/messages`, body);
      assert.equal(r.status, 200); await r.text();
      assert.ok(t.up.seen.at(-1).body.equals(body));
    }
    assert.ok(t.w.kv.writes > 1 && t.w.kv.writes < 12, `writes = ${t.w.kv.writes}`);
  } finally { await t.stop(); }
});

test('worker: KV stores are encrypted and metadata records the real size', async () => {
  const t = await startAll();
  try {
    const s = session(); s.add(16);
    const body = s.body();
    const r = await post(`${t.base}/zen/v1/messages`, body);
    assert.equal(r.status, 200); await r.text();

    const [key, entry] = [...t.w.kv.store.entries()][0];
    assert.ok(key.startsWith('b:'));
    const stored = entry.value;
    assert.ok(!stored.includes(Buffer.from('cache_control')), 'plaintext leaked into KV');
    assert.equal(stored.length, body.length + 28); // 12-byte IV + 16-byte tag, no marker

    const k = await crypto.webcrypto.subtle.importKey(
      'raw', Buffer.from('0123456789abcdef0123456789abcdef'), 'AES-GCM', false, ['decrypt']
    );
    const plain = Buffer.from(await crypto.webcrypto.subtle.decrypt(
      { name: 'AES-GCM', iv: stored.subarray(0, 12) }, k, stored.subarray(12)
    ));
    assert.ok(plain.equals(body));
    assert.equal(entry.metadata.size, body.length);
    assert.equal(entry.metadata.stored, stored.length);
    assert.equal(entry.opts.expirationTtl, 14400);
  } finally { await t.stop(); }
});

test('worker: old marked stores are still readable', async () => {
  const t = await startAll();
  try {
    const s = session(); s.add(16);
    const first = s.body();
    await (await post(`${t.base}/zen/v1/messages`, first)).text();
    const [key] = [...t.w.kv.store.keys()];

    const k = await crypto.webcrypto.subtle.importKey(
      'raw', Buffer.from('0123456789abcdef0123456789abcdef'), 'AES-GCM', false, ['encrypt']
    );
    const iv = crypto.webcrypto.getRandomValues(new Uint8Array(12));
    const ct = Buffer.from(await crypto.webcrypto.subtle.encrypt({ name: 'AES-GCM', iv }, k, first));
    t.w.kv.store.set(key, { value: Buffer.concat([Buffer.from('DE1'), Buffer.from(iv), ct]), metadata: null });

    s.add(16);
    const body = s.body();
    const r = await post(`${t.base}/zen/v1/messages`, body);
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.equal(t.shim.stats.misses, 0);
  } finally { await t.stop(); }
});

test('worker: an unreadable encrypted base 409s and recovers', async () => {
  const t = await startAll();
  try {
    const s = session(); s.add(16);
    await (await post(`${t.base}/zen/v1/messages`, s.body())).text();
    const [key] = [...t.w.kv.store.keys()];
    t.w.kv.store.set(key, { value: Buffer.concat([Buffer.from('DE1'), Buffer.alloc(20, 0xff)]), metadata: null });

    s.add(16);
    const body = s.body();
    const r = await post(`${t.base}/zen/v1/messages`, body);
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.equal(t.shim.stats.misses, 1);
  } finally { await t.stop(); }
});

test('worker: secret path, token and target allowlist', async () => {
  const t = await startAll();
  try {
    const hdr = (extra = {}) => ({ 'x-shim-token': 'tok', 'x-delta-target': `http://127.0.0.1:${t.up.port}/x`, 'x-delta-len': '1', ...extra });
    const call = (path, headers) => fetch(`http://127.0.0.1:${t.w.port}${path}`, { method: 'POST', headers, body: Buffer.from([2, 0, 0, 0, 1, 65]) });
    assert.equal((await call('/wrong/relay', hdr())).status, 404);
    assert.equal((await call('/s3cret/relay', hdr({ 'x-shim-token': 'bad' }))).status, 401);
    assert.equal((await call('/s3cret/relay', hdr({ 'x-delta-target': 'https://evil.example/x' }))).status, 403);
    assert.equal((await call('/s3cret/relay', hdr({ 'x-delta-target': `http://127.0.0.1@evil.example/x` }))).status, 403);
    assert.equal((await call('/s3cret/relay', hdr({ 'x-delta-base': 'a'.repeat(64) }))).status, 409);
    assert.equal(t.up.seen.length, 0);
    const ok = await call('/s3cret/relay', hdr());
    assert.equal(ok.status, 200);
    await ok.text();
    assert.equal(t.up.seen.length, 1);
  } finally { await t.stop(); }
});

test('config: pin TTL, stats file and save interval are configurable', () => {
  const cfg = configFromEnv({ PIN_TTL_MS: '1000', STATS_FILE: '/tmp/stats.json', STATS_SAVE_MS: '5000' });
  assert.equal(cfg.pinTtlMs, 1000);
  assert.equal(cfg.statsFile, '/tmp/stats.json');
  assert.equal(cfg.statsSaveMs, 5000);
  assert.equal(configFromEnv({ PIN_TTL_MS: '0' }).pinTtlMs, 0);
  assert.equal(configFromEnv({ STATS_SAVE_MS: '10' }).statsSaveMs, 60000);
  assert.equal(configFromEnv({}).pinTtlMs, 86400000);
});

test('stats: saveStats/loadStats round-trip counters and lastError', () => {
  const dir = mkdtempSync(join(tmpdir(), 'delta-stats-'));
  try {
    const file = join(dir, 'nested', 'stats.json');
    const lastError = { status: 429, body: 'overloaded', at: '2026-11-30T06:46:59.066Z' };
    const stats = { requests: 7, delta: 6, stores: 2, lastMs: 123, lastError };
    saveStats(stats, file);
    stats.requests = 0; stats.lastMs = 0; delete stats.lastError;
    loadStats(stats, file);
    assert.equal(stats.requests, 7);
    assert.equal(stats.delta, 6);
    assert.equal(stats.lastMs, 123);
    assert.deepEqual(stats.lastError, lastError);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('stats: createShim restores counters from STATS_FILE', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'delta-shim-stats-'));
  try {
    const file = join(dir, 'stats.json');
    saveStats({ requests: 21, stores: 3 }, file);
    const cfg = { ...configFromEnv({}), statsFile: file, quiet: true };
    const { server, stats } = createShim(cfg);
    assert.equal(stats.requests, 21);
    assert.equal(stats.stores, 3);
    await listen(server);
    await close(server);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('shim: sweepPins drops only pins older than the TTL', () => {
  const now = 1000000;
  const pinned = new Map([
    ['old', { at: now - 86400001 }],
    ['edge', { at: now - 86400000 }],
    ['new', { at: now - 1000 }],
  ]);
  assert.equal(sweepPins(pinned, 86400000, now), 1);
  assert.deepEqual([...pinned.keys()], ['edge', 'new']);
  assert.equal(sweepPins(pinned, 0, now), 0);
  assert.equal(sweepPins(pinned, 1000, now), 1);
});

test('shim: health endpoint reports human-readable byte sizes', async () => {
  const cfg = { ...configFromEnv({}), quiet: true };
  const { server, stats } = createShim(cfg);
  try {
    stats.origBytes = 40045605307;
    stats.wireBytes = 985414320;
    stats.fallbackWireBytes = 706048639;
    const port = await listen(server);
    const body = await (await fetch(`http://127.0.0.1:${port}/__shim/health`)).json();
    assert.equal(body.stats.origBytes, '37.3 GB');
    assert.equal(body.stats.wireBytes, '939.8 MB');
    assert.equal(body.stats.fallbackWireBytes, '673.3 MB');
    assert.equal(typeof body.stats.requests, 'number');
  } finally { await close(server); }
});

test('worker: R2 mode stores encrypted bases in the bucket and leaves KV untouched', async () => {
  const t = await startAll({ storeDeltaMin: 1000000, storeAgeMs: 3600000 }, { STORE_MODE: 'R2' });
  try {
    const s = session();
    let body, firstBody;
    for (let i = 0; i < 4; i++) {
      s.add(16);
      body = s.body();
      if (i === 0) firstBody = body;
      const r = await post(`${t.base}/zen/v1/messages`, body);
      assert.equal(r.status, 200); await r.text();
      assert.ok(t.up.seen.at(-1).body.equals(body));
    }
    assert.equal(t.w.r2.writes, 1);
    assert.equal(t.w.kv.writes, 0);
    assert.equal(t.shim.stats.misses, 0);

    const [key, entry] = [...t.w.r2.store.entries()][0];
    assert.ok(key.startsWith('b/'));
    assert.ok(!entry.body.includes(Buffer.from('cache_control')), 'plaintext leaked into R2');
    assert.equal(entry.body.length, firstBody.length + 28); // 12-byte IV + 16-byte tag, no marker
    assert.equal(entry.customMetadata.size, String(firstBody.length));
    assert.equal(entry.customMetadata.stored, String(entry.body.length));
    assert.ok(Number(entry.customMetadata.t) > 0);
  } finally { await t.stop(); }
});

test('worker: a missing R2 object 409s and recovers', async () => {
  const t = await startAll({ storeDeltaMin: 1000000, storeAgeMs: 3600000 }, { STORE_MODE: 'R2' });
  try {
    const s = session(); s.add(16);
    await (await post(`${t.base}/zen/v1/messages`, s.body())).text();
    const [key] = [...t.w.r2.store.keys()];
    t.w.r2.store.delete(key);

    s.add(16);
    const body = s.body();
    const r = await post(`${t.base}/zen/v1/messages`, body);
    assert.equal(r.status, 200); await r.text();
    assert.ok(t.up.seen.at(-1).body.equals(body));
    assert.equal(t.shim.stats.misses, 1);
    assert.equal(t.w.r2.writes, 2);
  } finally { await t.stop(); }
});

test('worker: R2 mode keeps using the old base when bucket writes fail', async () => {
  const t = await startAll({ storeDeltaMin: 1000000, storeAgeMs: 3600000 }, { STORE_MODE: 'R2' });
  try {
    const s = session();
    const turn = async () => {
      s.add(16);
      const body = s.body();
      const r = await post(`${t.base}/zen/v1/messages`, body);
      assert.equal(r.status, 200); await r.text();
      assert.ok(t.up.seen.at(-1).body.equals(body));
    };
    for (let i = 0; i < 3; i++) await turn();
    assert.equal(t.w.r2.writes, 1);
    t.w.r2.failWrites = true;
    const before = t.shim.stats.wireBytes;
    for (let i = 0; i < 3; i++) await turn();
    assert.equal(t.w.r2.writes, 1);
    assert.equal(t.shim.stats.misses, 0);
    assert.ok(t.shim.stats.wireBytes - before < 60 * 1024);
  } finally { await t.stop(); }
});

test('worker: rejects an unknown STORE_MODE', async () => {
  const t = await startAll({}, { STORE_MODE: 's3' });
  try {
    const r = await fetch(`http://127.0.0.1:${t.w.port}/s3cret/relay`, {
      method: 'POST',
      headers: {
        'x-shim-token': 'tok', 'x-delta-target': `http://127.0.0.1:${t.up.port}/x`, 'x-delta-len': '1',
      },
      body: Buffer.from([2, 0, 0, 0, 1, 65]),
    });
    assert.equal(r.status, 500);
    assert.equal(await r.text(), 'bad STORE_MODE');
  } finally { await t.stop(); }
});

async function fallbackPost(t) {
  const s = session(); s.add(40);
  const body = s.body();
  const r = await post(`${t.base}/zen/v1/chat/completions`, body);
  assert.equal(r.status, 200); await r.text();
  assert.ok(t.up.seen.at(-1).body.equals(body));
  return body;
}

test('shim: 5xx fallback tags fb5xx and counts the wasted Worker upload', async () => {
  const t = await startAll();
  try {
    t.w.state.fail = true;
    const body = await fallbackPost(t);
    const s = t.shim.stats;
    assert.equal(s.fallbacks, 1);
    assert.equal(s.fb5xx, 1);
    assert.equal(s.fbNetwork, 0); assert.equal(s.fb4xx, 0); assert.equal(s.fbNoHeader, 0);
    assert.equal(s.fallbackWireBytes, body.length); // direct-only
    assert.ok(s.wireBytes > s.fallbackWireBytes, 'wireBytes must include the failed Worker upload');
  } finally { await t.stop(); }
});

test('shim: network fallback tags fbNetwork with no Worker bytes on the wire', async () => {
  const t = await startAll({ workerUrl: 'http://127.0.0.1:1/s3cret' });
  try {
    const body = await fallbackPost(t);
    const s = t.shim.stats;
    assert.equal(s.fallbacks, 1);
    assert.equal(s.fbNetwork, 1);
    assert.equal(s.fb4xx, 0); assert.equal(s.fb5xx, 0); assert.equal(s.fbNoHeader, 0);
    assert.equal(s.fallbackWireBytes, body.length);
    assert.equal(s.wireBytes, body.length);
  } finally { await t.stop(); }
});

test('shim: 4xx and missing-header fallbacks get their own counters', async () => {
  for (const [setup, reason] of [
    [(t) => { t.w.state.status = 400; }, 'fb4xx'],
    [(t) => { t.w.state.noHeader = true; }, 'fbNoHeader'],
  ]) {
    const t = await startAll();
    try {
      setup(t);
      const body = await fallbackPost(t);
      const s = t.shim.stats;
      assert.equal(s.fallbacks, 1);
      assert.equal(s[reason], 1);
      assert.equal(s.fallbackWireBytes, body.length);
      assert.ok(s.wireBytes > s.fallbackWireBytes);
    } finally { await t.stop(); }
  }
});

test('shim: fbNetwork retries once before falling back, while 5xx/4xx/no-header never retry', async () => {
  // Transient network drop recovers on the single retry without falling back.
  {
    const t = await startAll();
    try {
      t.w.state.dropCount = 1;
      await fallbackPost(t);
      const s = t.shim.stats;
      assert.equal(t.w.state.requests, 2);
      assert.equal(s.delta, 1);
      assert.equal(s.fallbacks, 0);
      assert.equal(s.fbNetwork, 0);
      assert.equal(s.fallbackWireBytes, 0);
    } finally { await t.stop(); }
  }

  // Persistent network drop stops after 1 retry and falls back with direct-only wire bytes.
  {
    const t = await startAll();
    try {
      t.w.state.dropCount = 5;
      const body = await fallbackPost(t);
      const s = t.shim.stats;
      assert.equal(t.w.state.requests, 2);
      assert.equal(s.fallbacks, 1);
      assert.equal(s.fbNetwork, 1);
      assert.equal(s.fallbackWireBytes, body.length);
      assert.equal(s.wireBytes, body.length);
    } finally { await t.stop(); }
  }

  // HTTP 5xx, 4xx, and missing-header responses must never be retried.
  for (const setup of [
    (t) => { t.w.state.fail = true; },
    (t) => { t.w.state.status = 400; },
    (t) => { t.w.state.noHeader = true; },
  ]) {
    const t = await startAll();
    try {
      setup(t);
      await fallbackPost(t);
      assert.equal(t.w.state.requests, 1);
      assert.equal(t.shim.stats.fallbacks, 1);
    } finally { await t.stop(); }
  }
});
