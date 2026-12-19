import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import zlib from 'node:zlib';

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

const defaultsProbe = await apiJson('/config');
assert.equal(defaultsProbe.body.defaults.minResponseChars, 200);
assert.equal(defaultsProbe.body.defaults.retryOnSoftFailure, true);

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
        retryOnSoftFailure: true,
        minResponseChars: 0,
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
const LONG_TEXT = '夜色沉入窗棂，酒馆的灯火在雨声里轻轻摇晃，她抬起头，把那段被遗忘的故事继续讲了下去。';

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
        if (url === '/soft-empty') {
            const n = hit(url);
            if (n <= 2) {
                res.writeHead(200, { 'content-type': 'application/json' });
                res.end('');
            } else {
                res.writeHead(200, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ ok: true, attempts: n }));
            }
            return;
        }
        if (url === '/soft-error-json') {
            const n = hit(url);
            if (n <= 1) {
                res.writeHead(200, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ error: { message: 'upstream overloaded', type: 'server_error' } }));
            } else {
                res.writeHead(200, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ ok: true, attempts: n }));
            }
            return;
        }
        if (url === '/soft-empty-choices') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'application/json' });
            if (n <= 1) {
                res.end(JSON.stringify({ choices: [{ message: { role: 'assistant', content: '' }, finish_reason: 'stop' }] }));
            } else {
                res.end(JSON.stringify({ choices: [{ message: { role: 'assistant', content: 'hello' }, finish_reason: 'stop' }] }));
            }
            return;
        }
        if (url === '/soft-sse-empty') {
            const n = hit(url);
            if (n <= 2) {
                res.writeHead(200, { 'content-type': 'text/event-stream' });
                res.write(': keep-alive\n\n');
                res.write('data: [DONE]\n\n');
                res.end();
            } else {
                res.writeHead(200, { 'content-type': 'text/event-stream' });
                res.write('data: {"choices":[{"delta":{"content":"recovered"}}]}\n\n');
                res.write('data: [DONE]\n\n');
                res.end();
            }
            return;
        }
        if (url === '/soft-sse-error') {
            const n = hit(url);
            if (n <= 1) {
                res.writeHead(200, { 'content-type': 'text/event-stream' });
                res.write('event: error\n');
                res.write('data: {"type":"error","error":{"message":"stream overloaded"}}\n\n');
                res.end();
            } else {
                res.writeHead(200, { 'content-type': 'text/event-stream' });
                res.write('data: {"choices":[{"delta":{"content":"ok"}}]}\n\n');
                res.write('data: [DONE]\n\n');
                res.end();
            }
            return;
        }
        if (url === '/soft-sse-normal') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'text/event-stream' });
            res.write(': OPENROUTER PROCESSING\n\n');
            res.write('data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n');
            res.write('data: {"choices":[{"delta":{"content":"hello"}}]}\n\n');
            res.write('data: [DONE]\n\n');
            res.end();
            return;
        }
        if (url === '/soft-sse-200-then-500') {
            const n = hit(url);
            if (n <= 1) {
                res.writeHead(200, { 'content-type': 'text/event-stream' });
                res.end();
            } else {
                res.writeHead(500, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ error: 'boom' }));
            }
            return;
        }
        if (url === '/soft-gzip') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'application/json', 'content-encoding': 'gzip' });
            const payload = n <= 1
                ? JSON.stringify({ error: 'gzip upstream error' })
                : JSON.stringify({ ok: true, attempts: n });
            res.end(zlib.gzipSync(Buffer.from(payload, 'utf8')));
            return;
        }
        if (url === '/soft-always-empty') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end('');
            return;
        }
        if (url === '/soft-200-then-500') {
            const n = hit(url);
            if (n <= 1) {
                res.writeHead(200, { 'content-type': 'application/json' });
                res.end('');
            } else {
                res.writeHead(500, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ error: `still failing ${n}` }));
            }
            return;
        }
        if (url === '/soft-binary') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'image/png' });
            res.end();
            return;
        }
        if (url === '/soft-disabled-empty') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end('');
            return;
        }
        if (url === '/short-json') {
            const n = hit(url);
            const content = n <= 1 ? '抱歉，我无法协助这个请求。' : LONG_TEXT;
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ choices: [{ message: { role: 'assistant', content }, finish_reason: 'stop' }] }));
            return;
        }
        if (url === '/short-sse') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'text/event-stream' });
            if (n <= 1) {
                res.write('data: {"choices":[{"delta":{"content":"抱歉"}}]}\n\n');
            } else {
                res.write('data: {"choices":[{"delta":{"content":"夜色沉入窗棂，"}}]}\n\n');
                res.write('data: {"choices":[{"delta":{"content":"酒馆的灯火在雨声里轻轻摇晃，故事继续。"}}]}\n\n');
            }
            res.write('data: [DONE]\n\n');
            res.end();
            return;
        }
        if (url === '/long-sse-first') {
            hit(url);
            res.writeHead(200, { 'content-type': 'text/event-stream' });
            res.write(': OPENROUTER PROCESSING\n\n');
            res.write('data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n');
            res.write(`data: ${JSON.stringify({ choices: [{ delta: { content: LONG_TEXT } }] })}\n\n`);
            res.write('data: [DONE]\n\n');
            res.end();
            return;
        }
        if (url === '/tool-short-json') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({
                choices: [{
                    message: {
                        role: 'assistant',
                        content: null,
                        tool_calls: [{ id: 'call_1', type: 'function', function: { name: 'roll_dice', arguments: '{}' } }],
                    },
                    finish_reason: 'tool_calls',
                }],
            }));
            return;
        }
        if (url === '/tool-short-sse') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'text/event-stream' });
            res.write('data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"roll_dice","arguments":""}}]}}]}\n\n');
            res.write('data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]}}]}\n\n');
            res.write('data: [DONE]\n\n');
            res.end();
            return;
        }
        if (url === '/noncompletion-short') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ ok: true, id: 'not-a-completion' }));
            return;
        }
        if (url === '/always-short-json') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ choices: [{ message: { role: 'assistant', content: `抱歉${n}` }, finish_reason: 'stop' }] }));
            return;
        }
        if (url === '/gemini-short') {
            const n = hit(url);
            const text = n <= 1 ? '抱歉' : LONG_TEXT;
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({
                candidates: [{ content: { parts: [{ text }], role: 'model' }, finishReason: 'STOP' }],
            }));
            return;
        }
        if (url === '/ollama-short') {
            const n = hit(url);
            const content = n <= 1 ? '抱歉' : LONG_TEXT;
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ model: 'test', message: { role: 'assistant', content }, done: true }));
            return;
        }
        if (url === '/plain-text-short') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
            if (n <= 1) {
                res.write('抱歉');
            } else {
                res.write(LONG_TEXT.slice(0, 10));
                res.write(LONG_TEXT.slice(10));
            }
            res.end();
            return;
        }
        if (url === '/responses-sse-short') {
            const n = hit(url);
            res.writeHead(200, { 'content-type': 'text/event-stream' });
            if (n <= 1) {
                res.write('data: {"type":"response.output_text.delta","delta":"抱歉"}\n\n');
                res.write(`data: ${JSON.stringify({
                    type: 'response.completed',
                    response: { object: 'response', output: [{ type: 'message', content: [{ type: 'output_text', text: '抱歉' }] }] },
                })}\n\n`);
            } else {
                res.write(`data: ${JSON.stringify({ type: 'response.output_text.delta', delta: LONG_TEXT.slice(0, 8) })}\n\n`);
                res.write(`data: ${JSON.stringify({ type: 'response.output_text.delta', delta: LONG_TEXT.slice(8) })}\n\n`);
                res.write('data: {"type":"response.completed","response":{"object":"response","output":[]}}\n\n');
            }
            res.end();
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

// 6b. HTTP 200 soft failures (empty body / error JSON / empty content) are retried.
{
    const beforeStatus = await apiJson('/status');
    const beforeSoft = beforeStatus.body.stats.softFailuresDetected || 0;

    // 200 with 0-byte body x2, then 200 valid JSON.
    const resEmpty = await nodeFetch(`${upstreamBase}/soft-empty`, { method: 'POST', body: '{}' });
    assert.equal(resEmpty.status, 200);
    assert.deepEqual(await resEmpty.json(), { ok: true, attempts: 3 });
    assert.equal(counts.get('/soft-empty'), 3);

    // 200 with error payload JSON.
    const resErr = await nodeFetch(`${upstreamBase}/soft-error-json`, { method: 'POST', body: '{}' });
    assert.equal(resErr.status, 200);
    assert.deepEqual(await resErr.json(), { ok: true, attempts: 2 });
    assert.equal(counts.get('/soft-error-json'), 2);

    // 200 with empty assistant content.
    const resEmptyChoices = await nodeFetch(`${upstreamBase}/soft-empty-choices`, { method: 'POST', body: '{}' });
    assert.equal(resEmptyChoices.status, 200);
    const choicesJson = await resEmptyChoices.json();
    assert.equal(choicesJson.choices[0].message.content, 'hello');
    assert.equal(counts.get('/soft-empty-choices'), 2);

    // 200 SSE with only keep-alive + [DONE] x2, then real content.
    const resSseEmpty = await nodeFetch(`${upstreamBase}/soft-sse-empty`, { method: 'POST', body: '{}' });
    assert.equal(resSseEmpty.status, 200);
    const sseEmptyText = await resSseEmpty.text();
    assert.match(sseEmptyText, /recovered/);
    assert.equal(counts.get('/soft-sse-empty'), 3);

    // 200 SSE carrying only an error event.
    const resSseError = await nodeFetch(`${upstreamBase}/soft-sse-error`, { method: 'POST', body: '{}' });
    assert.equal(resSseError.status, 200);
    const sseErrorText = await resSseError.text();
    assert.match(sseErrorText, /"content":"ok"/);
    assert.equal(counts.get('/soft-sse-error'), 2);

    // Normal SSE (keepalive + role chunk + content) must NOT retry and must deliver all bytes.
    const resSseNormal = await nodeFetch(`${upstreamBase}/soft-sse-normal`, { method: 'POST', body: '{}' });
    assert.equal(resSseNormal.status, 200);
    const sseNormalText = await resSseNormal.text();
    assert.match(sseNormalText, /OPENROUTER PROCESSING/);
    assert.match(sseNormalText, /"role":"assistant"/);
    assert.match(sseNormalText, /"content":"hello"/);
    assert.match(sseNormalText, /\[DONE\]/);
    assert.equal(counts.get('/soft-sse-normal'), 1);

    // Gzip-compressed 200 error JSON is retried; gzip body passes through intact.
    const resGzip = await nodeFetch(`${upstreamBase}/soft-gzip`, { method: 'POST', body: '{}' });
    assert.equal(resGzip.status, 200);
    assert.deepEqual(await resGzip.json(), { ok: true, attempts: 2 });
    assert.equal(counts.get('/soft-gzip'), 2);

    // Soft failure retried, then upstream returns 500s: final response is the real 500.
    const resThen500 = await nodeFetch(`${upstreamBase}/soft-200-then-500`, { method: 'POST', body: '{}' });
    assert.equal(resThen500.status, 500);
    assert.deepEqual(await resThen500.json(), { error: 'still failing 3' });
    assert.equal(counts.get('/soft-200-then-500'), 3);

    // Exhausted soft failure delivers last 200 response (empty) and counts as exhausted.
    const exhaustedBefore = (await apiJson('/status')).body.stats.retriesExhausted || 0;
    const resAlwaysEmpty = await nodeFetch(`${upstreamBase}/soft-always-empty`, { method: 'POST', body: '{}' });
    assert.equal(resAlwaysEmpty.status, 200);
    assert.equal(await resAlwaysEmpty.text(), '');
    assert.equal(counts.get('/soft-always-empty'), 3);
    const afterStatus = (await apiJson('/status')).body;
    assert.equal(afterStatus.stats.retriesExhausted, exhaustedBefore + 1);
    assert.ok(afterStatus.stats.softFailuresDetected >= beforeSoft + 7, `expected softFailuresDetected >= ${beforeSoft + 7}, got ${afterStatus.stats.softFailuresDetected}`);
    assert.ok(
        afterStatus.recentRetries.some(entry => entry.stage === 'exhausted' && String(entry.reason).includes('empty body')),
        'expected an exhausted recentRetries entry with "empty body"',
    );
    assert.ok(
        afterStatus.recentRetries.some(entry => entry.stage === 'retry' && String(entry.reason).includes('error payload')),
        'expected a retry recentRetries entry with "error payload"',
    );

    // Binary content types are not buffered/retried even when empty.
    const resBinary = await nodeFetch(`${upstreamBase}/soft-binary`, { method: 'POST', body: '{}' });
    assert.equal(resBinary.status, 200);
    assert.equal((await resBinary.arrayBuffer()).byteLength, 0);
    assert.equal(counts.get('/soft-binary'), 1);

    // Disabling retryOnSoftFailure turns soft-failure retries off.
    await apiJson('/config', {
        method: 'POST',
        body: JSON.stringify({ retryOnSoftFailure: false }),
    });
    const resDisabled = await nodeFetch(`${upstreamBase}/soft-disabled-empty`, { method: 'POST', body: '{}' });
    assert.equal(resDisabled.status, 200);
    assert.equal(await resDisabled.text(), '');
    assert.equal(counts.get('/soft-disabled-empty'), 1);
    await apiJson('/config', {
        method: 'POST',
        body: JSON.stringify({ retryOnSoftFailure: true }),
    });
}

// 6c. 2xx with too-short visible content (< minResponseChars) is retried.
{
    const softBefore = (await apiJson('/status')).body.stats.softFailuresDetected;
    await apiJson('/config', {
        method: 'POST',
        body: JSON.stringify({ minResponseChars: 20 }),
    });
    const cfgAfter = await apiJson('/config');
    assert.equal(cfgAfter.body.config.minResponseChars, 20);

    // Short JSON completion is retried; second attempt returns long content.
    const shortJson = await nodeFetch(`${upstreamBase}/short-json`, { method: 'POST', body: '{}' });
    assert.equal(shortJson.status, 200);
    const shortJsonBody = await shortJson.json();
    assert.equal(shortJsonBody.choices[0].message.content, LONG_TEXT);
    assert.equal(counts.get('/short-json'), 2);

    // Short SSE stream is buffered, judged too short, retried; long stream passes through.
    const shortSse = await nodeFetch(`${upstreamBase}/short-sse`, { method: 'POST', body: '{}' });
    assert.equal(shortSse.status, 200);
    const shortSseText = await shortSse.text();
    assert.match(shortSseText, /夜色沉入窗棂/);
    assert.match(shortSseText, /故事继续/);
    assert.equal(counts.get('/short-sse'), 2);

    // Long SSE on first attempt: no retry and all bytes (keepalive included) delivered.
    const longSse = await nodeFetch(`${upstreamBase}/long-sse-first`, { method: 'POST', body: '{}' });
    assert.equal(longSse.status, 200);
    const longSseText = await longSse.text();
    assert.match(longSseText, /OPENROUTER PROCESSING/);
    assert.ok(longSseText.includes(LONG_TEXT), 'expected long SSE content to be delivered intact');
    assert.equal(counts.get('/long-sse-first'), 1);

    // Tool calls count as valid output even with no/short visible text.
    const toolJson = await nodeFetch(`${upstreamBase}/tool-short-json`, { method: 'POST', body: '{}' });
    assert.equal(toolJson.status, 200);
    assert.equal((await toolJson.json()).choices[0].finish_reason, 'tool_calls');
    assert.equal(counts.get('/tool-short-json'), 1);

    const toolSse = await nodeFetch(`${upstreamBase}/tool-short-sse`, { method: 'POST', body: '{}' });
    assert.equal(toolSse.status, 200);
    const toolSseText = await toolSse.text();
    assert.match(toolSseText, /roll_dice/);
    assert.match(toolSseText, /\[DONE\]/);
    assert.equal(counts.get('/tool-short-sse'), 1);

    // Short non-completion JSON (unrelated API call) is never retried.
    const nonCompletion = await nodeFetch(`${upstreamBase}/noncompletion-short`, { method: 'POST', body: '{}' });
    assert.equal(nonCompletion.status, 200);
    assert.deepEqual(await nonCompletion.json(), { ok: true, id: 'not-a-completion' });
    assert.equal(counts.get('/noncompletion-short'), 1);

    // Always-short completions exhaust retries and deliver the last 200 body.
    const exhaustedBefore = (await apiJson('/status')).body.stats.retriesExhausted;
    const alwaysShort = await nodeFetch(`${upstreamBase}/always-short-json`, { method: 'POST', body: '{}' });
    assert.equal(alwaysShort.status, 200);
    assert.equal((await alwaysShort.json()).choices[0].message.content, '抱歉3');
    assert.equal(counts.get('/always-short-json'), 3);
    const statusAfter = (await apiJson('/status')).body;
    assert.equal(statusAfter.stats.retriesExhausted, exhaustedBefore + 1);
    assert.ok(statusAfter.stats.softFailuresDetected >= softBefore + 5, `expected softFailuresDetected >= ${softBefore + 5}, got ${statusAfter.stats.softFailuresDetected}`);
    assert.ok(
        statusAfter.recentRetries.some(entry => entry.stage === 'exhausted' && String(entry.reason).includes('response too short')),
        'expected an exhausted recentRetries entry with "response too short"',
    );
    assert.ok(
        statusAfter.recentRetries.some(entry => entry.stage === 'retry' && /response too short \(\d+ < 20 chars\)/.test(String(entry.reason))),
        'expected a retry recentRetries entry with short-response reason',
    );

    // minResponseChars = 0 disables the length threshold.
    await apiJson('/config', { method: 'POST', body: JSON.stringify({ minResponseChars: 0 }) });
    const shortDisabled = await nodeFetch(`${upstreamBase}/always-short-json`, { method: 'POST', body: '{}' });
    assert.equal(shortDisabled.status, 200);
    assert.equal((await shortDisabled.json()).choices[0].message.content, '抱歉4');
    assert.equal(counts.get('/always-short-json'), 4);
}

// 6d. Provider format coverage for the length threshold (Gemini / Ollama /
//     plain-text stream / OpenAI Responses SSE).
{
    await apiJson('/config', { method: 'POST', body: JSON.stringify({ minResponseChars: 20 }) });

    const gemini = await nodeFetch(`${upstreamBase}/gemini-short`, { method: 'POST', body: '{}' });
    assert.equal(gemini.status, 200);
    assert.equal((await gemini.json()).candidates[0].content.parts[0].text, LONG_TEXT);
    assert.equal(counts.get('/gemini-short'), 2);

    const ollama = await nodeFetch(`${upstreamBase}/ollama-short`, { method: 'POST', body: '{}' });
    assert.equal(ollama.status, 200);
    assert.equal((await ollama.json()).message.content, LONG_TEXT);
    assert.equal(counts.get('/ollama-short'), 2);

    const plainText = await nodeFetch(`${upstreamBase}/plain-text-short`, { method: 'POST', body: '{}' });
    assert.equal(plainText.status, 200);
    assert.equal(await plainText.text(), LONG_TEXT);
    assert.equal(counts.get('/plain-text-short'), 2);

    const responsesSse = await nodeFetch(`${upstreamBase}/responses-sse-short`, { method: 'POST', body: '{}' });
    assert.equal(responsesSse.status, 200);
    const responsesSseText = await responsesSse.text();
    assert.ok(responsesSseText.includes(LONG_TEXT.slice(0, 8)), 'expected long Responses SSE content');
    assert.ok(responsesSseText.includes(LONG_TEXT.slice(8)), 'expected long Responses SSE tail');
    assert.equal(counts.get('/responses-sse-short'), 2);

    await apiJson('/config', { method: 'POST', body: JSON.stringify({ minResponseChars: 0 }) });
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
