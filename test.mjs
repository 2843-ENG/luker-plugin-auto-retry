import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';

import express from 'express';

const pluginModule = await import('./index.mjs');

function listen(server) {
    return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server.address().port)));
}

function close(server) {
    return new Promise((resolve) => server.close(() => resolve()));
}

const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'luker-auto-retry-'));
const emitter = new EventEmitter();
const exitHooks = [];
const context = {
    plugin: { id: 'auto-retry', dir: tempDir, name: 'Auto Retry', description: 'test' },
    events: {
        EVENT_NAMES: {
            GENERATION_STARTED: 'generation-started',
            GENERATION_SUCCEEDED: 'generation-succeeded',
            GENERATION_FAILED: 'generation-failed',
        },
        on: (...args) => emitter.on(...args),
        off: (...args) => emitter.off(...args),
    },
    onExit(fn) { exitHooks.push(fn); },
    users: {
        accountsEnabled: false,
        fromRequest: () => ({ handle: 'default-user', directories: null, profile: { handle: 'default-user', admin: true } }),
        requireAdmin: (_req, _res, next) => next(),
    },
};

const router = express.Router();
await pluginModule.init(router, context);

const app = express();
app.use(express.json());
app.use((req, _res, next) => {
    req.user = { profile: { handle: 'default-user', admin: true } };
    next();
});
app.use('/api/plugins/auto-retry', router);
const pluginServer = http.createServer(app);
const pluginPort = await listen(pluginServer);
const apiBase = `http://127.0.0.1:${pluginPort}/api/plugins/auto-retry`;

async function apiJson(pathname, options = {}) {
    const res = await fetch(`${apiBase}${pathname}`, {
        ...options,
        headers: { 'content-type': 'application/json', ...(options.headers || {}) },
    });
    return { status: res.status, body: await res.json() };
}

let configResult = await apiJson('/config', {
    method: 'POST',
    body: JSON.stringify({
        enabled: true,
        skipLocalhost: false,
        maxRetries: 2,
        baseDelayMs: 25,
        maxDelayMs: 500,
        statusWhitelist: '429, 500-599',
        retryOnNetworkError: true,
        respectRetryAfter: true,
    }),
});
assert.equal(configResult.status, 200);
assert.equal(configResult.body.config.maxRetries, 2);

// Invalid whitelist must be rejected.
const invalidWhitelist = await apiJson('/config', {
    method: 'POST',
    body: JSON.stringify({ statusWhitelist: 'abc' }),
});
assert.equal(invalidWhitelist.status, 400);

const counts = new Map();
const hit = (key) => {
    const next = (counts.get(key) || 0) + 1;
    counts.set(key, next);
    return next;
};

const upstreamServer = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => {
        const bodyText = Buffer.concat(chunks).toString('utf8');
        const url = req.url || '/';
        if (url === '/flaky-500') {
            const n = hit(url);
            if (n <= 2) {
                res.writeHead(500, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ error: `boom ${n}` }));
            } else {
                res.writeHead(200, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ ok: true, attempts: n }));
            }
            return;
        }
        if (url === '/flaky-echo') {
            const n = hit(url);
            if (n <= 1) {
                res.writeHead(503, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ error: 'unavailable' }));
            } else {
                res.writeHead(200, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ ok: true, attempts: n, body: bodyText }));
            }
            return;
        }
        if (url === '/always-500') {
            const n = hit(url);
            res.writeHead(500, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ error: `still failing ${n}` }));
            return;
        }
        if (url === '/flaky-reset') {
            const n = hit(url);
            if (n <= 2) {
                req.socket.destroy();
            } else {
                res.writeHead(200, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ ok: true, attempts: n }));
            }
            return;
        }
        if (url === '/flaky-stream') {
            const n = hit(url);
            if (n <= 1) {
                res.writeHead(502, { 'content-type': 'text/plain' });
                res.end('bad gateway');
            } else {
                res.writeHead(200, { 'content-type': 'text/event-stream' });
                res.write('data: {"choices":[{"delta":{"content":"hi"}}]}\n\n');
                res.write('data: [DONE]\n\n');
                res.end();
            }
            return;
        }
        if (url === '/slow-fail') {
            const n = hit(url);
            res.writeHead(500, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ error: `fail ${n}` }));
            return;
        }
        if (url === '/not-retryable') {
            const n = hit(url);
            res.writeHead(400, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ error: `bad ${n}` }));
            return;
        }
        const n = hit(url);
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: true, attempts: n }));
    });
});
const upstreamPort = await listen(upstreamServer);
const upstreamBase = `http://127.0.0.1:${upstreamPort}`;

// Import node-fetch AFTER the plugin installed its http.request patch.
const { default: nodeFetch } = await import('node-fetch');

// 1. HTTP 500 x2 then 200.
{
    const res = await nodeFetch(`${upstreamBase}/flaky-500`);
    assert.equal(res.status, 200);
    assert.deepEqual(await res.json(), { ok: true, attempts: 3 });
    assert.equal(counts.get('/flaky-500'), 3);
}

// 2. Request body must be replayed intact across retries.
{
    const payload = JSON.stringify({ model: 'test', messages: [{ role: 'user', content: '你好，重试' }] });
    const res = await nodeFetch(`${upstreamBase}/flaky-echo`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: payload,
    });
    assert.equal(res.status, 200);
    const data = await res.json();
    assert.equal(data.body, payload);
    assert.equal(data.attempts, 2);
}

// 3. Exhausted retries return the last upstream response.
{
    const res = await nodeFetch(`${upstreamBase}/always-500`);
    assert.equal(res.status, 500);
    assert.equal(counts.get('/always-500'), 3);
}

// 4. Network reset is retried.
{
    const res = await nodeFetch(`${upstreamBase}/flaky-reset`);
    assert.equal(res.status, 200);
    assert.deepEqual(await res.json(), { ok: true, attempts: 3 });
}

// 5. Streaming response after retry still delivers SSE body.
{
    const res = await nodeFetch(`${upstreamBase}/flaky-stream`);
    assert.equal(res.status, 200);
    const text = await res.text();
    assert.match(text, /"content":"hi"/);
    assert.match(text, /\[DONE\]/);
    assert.equal(counts.get('/flaky-stream'), 2);
}

// 6. Non-whitelisted status is not retried.
{
    const res = await nodeFetch(`${upstreamBase}/not-retryable`);
    assert.equal(res.status, 400);
    assert.equal(counts.get('/not-retryable'), 1);
}

// 7. Aborted request must not retry.
{
    await apiJson('/config', {
        method: 'POST',
        body: JSON.stringify({ maxRetries: 3, baseDelayMs: 250, maxDelayMs: 1000 }),
    });
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 60);
    let aborted = false;
    try {
        await nodeFetch(`${upstreamBase}/slow-fail`, { signal: controller.signal });
    } catch (error) {
        aborted = true;
        assert.equal(error.name, 'AbortError');
    }
    assert.equal(aborted, true);
    await new Promise((resolve) => setTimeout(resolve, 450));
    assert.equal(counts.get('/slow-fail'), 1);

    // Restore low delays for remaining checks.
    await apiJson('/config', {
        method: 'POST',
        body: JSON.stringify({ maxRetries: 2, baseDelayMs: 25, maxDelayMs: 500 }),
    });
}

// 8. Failed request auto-resend should happen before client sees response; the
//    original fork of fetch returned status 200 with upstream errors; here
//    node-fetch sees the recovered 200 directly.
// 9. generation-started/succeeded/failed events tracked in /status.
{
    emitter.emit('generation-started', { jobId: 'job-1', handle: 'default-user', endpoint: 'chat-completions', type: 'normal' });
    let status = await apiJson('/status');
    assert.equal(status.body.generations.activeCount, 1);
    assert.equal(status.body.generations.counters.started, 1);

    emitter.emit('generation-failed', { jobId: 'job-1', handle: 'default-user', endpoint: 'chat-completions', type: 'normal', error: 'boom' });
    status = await apiJson('/status');
    assert.equal(status.body.generations.activeCount, 0);
    assert.equal(status.body.generations.counters.failed, 1);
    assert.equal(status.body.generations.lastEvent.event, 'failed');
    assert.ok(status.body.stats.retriesScheduled >= 8, `expected retriesScheduled >= 8, got ${status.body.stats.retriesScheduled}`);
    assert.ok(status.body.recentRetries.length > 0);
}

// 10. Release hooks restore http.request and remove listeners.
const patchedRef = http.request;
await pluginModule.exit();
assert.notEqual(http.request, patchedRef);
assert.equal(emitter.listenerCount('generation-started'), 0);
assert.equal(emitter.listenerCount('generation-failed'), 0);
assert.equal(emitter.listenerCount('generation-succeeded'), 0);

await close(upstreamServer);
await close(pluginServer);
fs.rmSync(tempDir, { recursive: true, force: true });
console.log('ALL AUTO-RETRY TESTS PASSED');
