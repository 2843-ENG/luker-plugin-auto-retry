import fs from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import path from 'node:path';
import { Writable } from 'node:stream';
import { fileURLToPath } from 'node:url';

export const info = {
    id: 'auto-retry',
    name: 'Auto Retry',
    description: '当服务端出站请求失败时自动按策略重新发送（覆盖 LLM 生成等 node-fetch 上游请求）',
};

const DEFAULT_CONFIG = Object.freeze({
    enabled: true,
    maxRetries: 2,
    baseDelayMs: 1000,
    maxDelayMs: 15000,
    statusWhitelist: '429, 500-599',
    retryOnNetworkError: true,
    respectRetryAfter: true,
    skipLocalhost: true,
});

const CONFIG_FILE_NAME = 'config.json';
const MAX_RECENT_RETRIES = 40;
const MAX_ACTIVE_GENERATIONS = 200;
const LOOPBACK_HOSTS = new Set(['localhost', '127.0.0.1', '::1', '0:0:0:0:0:0:0:1']);

class HttpError extends Error {
    constructor(status, message) {
        super(message);
        this.status = status;
    }
}

let logPrefix = `[${info.id}]`;
let configPath = null;
let runtime = compileConfig({ ...DEFAULT_CONFIG });
let pluginContext = null;
let eventDisposers = [];
let cleanupDone = false;

let stats = createStats();
const recentRetries = [];
const activeGenerations = new Map();
const generationCounters = { started: 0, succeeded: 0, failed: 0 };
let lastGenerationEvent = null;

const originalHttpRequest = http.request;
const originalHttpsRequest = https.request;
let patchedHttpRequest = null;
let patchedHttpsRequest = null;
let patchInstalled = false;

function createStats() {
    return {
        startedAt: Date.now(),
        requestsObserved: 0,
        retriesScheduled: 0,
        retriesRecovered: 0,
        retriesExhausted: 0,
        requestsAborted: 0,
        lastRetryAt: null,
    };
}

function clampInt(value, min, max, fallback) {
    const n = Number(value);
    if (!Number.isFinite(n)) return fallback;
    return Math.min(max, Math.max(min, Math.round(n)));
}

function parseStatusWhitelist(input) {
    const raw = String(input ?? '').trim();
    const tokens = raw ? raw.split(/[\s,;]+/).filter(Boolean) : [];
    const sourceTokens = tokens.length > 0 ? tokens : ['429', '500-599'];
    const ranges = [];

    for (const token of sourceTokens) {
        let match = /^(\d{3})$/.exec(token);
        if (match) {
            const code = Number(match[1]);
            if (code < 100 || code > 599) {
                throw new HttpError(400, `状态码超出范围（100-599）：${token}`);
            }
            ranges.push({ start: code, end: code });
            continue;
        }
        match = /^(\d{3})-(\d{3})$/.exec(token);
        if (match) {
            const start = Number(match[1]);
            const end = Number(match[2]);
            if (start < 100 || end > 599 || start > end) {
                throw new HttpError(400, `状态码范围无效：${token}（需满足 100 <= 起始 <= 结束 <= 599）`);
            }
            ranges.push({ start, end });
            continue;
        }
        throw new HttpError(400, `无效的状态码或范围：${token}（示例：429, 500-599）`);
    }

    ranges.sort((a, b) => a.start - b.start || a.end - b.end);
    const merged = [];
    for (const range of ranges) {
        const last = merged[merged.length - 1];
        if (last && range.start <= last.end + 1) {
            if (range.end > last.end) last.end = range.end;
        } else {
            merged.push({ ...range });
        }
    }

    return {
        ranges: merged,
        canonical: merged
            .map(range => (range.start === range.end ? String(range.start) : `${range.start}-${range.end}`))
            .join(', '),
    };
}

function compileConfig(config) {
    const parsed = parseStatusWhitelist(config.statusWhitelist);
    return {
        config: Object.freeze({ ...config, statusWhitelist: parsed.canonical }),
        ranges: parsed.ranges,
    };
}

function normalizeConfigPatch(body, current) {
    if (!body || typeof body !== 'object' || Array.isArray(body)) {
        throw new HttpError(400, 'Invalid request body');
    }
    const next = { ...current };

    if ('enabled' in body) next.enabled = Boolean(body.enabled);
    if ('retryOnNetworkError' in body) next.retryOnNetworkError = Boolean(body.retryOnNetworkError);
    if ('respectRetryAfter' in body) next.respectRetryAfter = Boolean(body.respectRetryAfter);
    if ('skipLocalhost' in body) next.skipLocalhost = Boolean(body.skipLocalhost);
    if ('maxRetries' in body) next.maxRetries = clampInt(body.maxRetries, 0, 10, current.maxRetries);
    if ('baseDelayMs' in body) next.baseDelayMs = clampInt(body.baseDelayMs, 0, 60_000, current.baseDelayMs);
    if ('maxDelayMs' in body) next.maxDelayMs = clampInt(body.maxDelayMs, 0, 300_000, current.maxDelayMs);
    if ('statusWhitelist' in body) {
        next.statusWhitelist = parseStatusWhitelist(body.statusWhitelist).canonical;
    }

    return next;
}

function readConfigFromDisk() {
    if (!configPath || !fs.existsSync(configPath)) {
        return { ...DEFAULT_CONFIG };
    }
    try {
        const raw = fs.readFileSync(configPath, 'utf8');
        const parsed = JSON.parse(raw);
        return normalizeConfigPatch(parsed, DEFAULT_CONFIG);
    } catch (error) {
        console.error(`${logPrefix} Failed to read config, using defaults:`, error?.message || error);
        return { ...DEFAULT_CONFIG };
    }
}

function writeConfigToDisk(config) {
    if (!configPath) {
        throw new Error('Plugin config path is not initialized');
    }
    fs.mkdirSync(path.dirname(configPath), { recursive: true });
    const payload = JSON.stringify(config, null, 2);
    const tmpPath = `${configPath}.${process.pid}.${Date.now()}.tmp`;
    try {
        fs.writeFileSync(tmpPath, payload, { encoding: 'utf8', mode: 0o600 });
        fs.renameSync(tmpPath, configPath);
    } catch (error) {
        try { fs.rmSync(tmpPath, { force: true }); } catch { /* ignore */ }
        fs.writeFileSync(configPath, payload, { encoding: 'utf8', mode: 0o600 });
    }
}

function toPublicConfig(config) {
    return {
        enabled: Boolean(config.enabled),
        maxRetries: config.maxRetries,
        baseDelayMs: config.baseDelayMs,
        maxDelayMs: config.maxDelayMs,
        statusWhitelist: config.statusWhitelist,
        retryOnNetworkError: Boolean(config.retryOnNetworkError),
        respectRetryAfter: Boolean(config.respectRetryAfter),
        skipLocalhost: Boolean(config.skipLocalhost),
    };
}

function getRequestConfig() {
    return runtime.config;
}

function getRequestRanges() {
    return runtime.ranges;
}

function isRetryableStatus(status, ranges) {
    if (!Number.isFinite(status)) return false;
    for (const range of ranges) {
        if (status >= range.start && status <= range.end) return true;
    }
    return false;
}

function computeDelayMs(config, retryNumber, retryAfterHeader) {
    if (config.respectRetryAfter && retryAfterHeader) {
        const raw = Array.isArray(retryAfterHeader) ? retryAfterHeader[0] : retryAfterHeader;
        const header = String(raw ?? '').trim();
        if (header) {
            let ms = null;
            const seconds = Number(header);
            if (Number.isFinite(seconds) && seconds >= 0) {
                ms = seconds * 1000;
            } else {
                const dateMs = Date.parse(header);
                if (Number.isFinite(dateMs)) ms = Math.max(0, dateMs - Date.now());
            }
            if (ms !== null) {
                return Math.max(0, Math.min(config.maxDelayMs, Math.floor(ms)));
            }
        }
    }
    const exponent = Math.max(0, retryNumber - 1);
    const backoff = config.baseDelayMs * (2 ** exponent);
    return Math.max(0, Math.floor(Math.min(config.maxDelayMs, backoff)));
}

function isAbortError(error) {
    if (!error) return false;
    const name = String(error.name || '');
    const code = String(error.code || '');
    return name === 'AbortError' || name === 'CanceledError' || code === 'ABORT_ERR' || code === 'ERR_CANCELED';
}

function isLoopbackHost(hostname) {
    const normalized = String(hostname || '').trim().replace(/^\[|\]$/g, '').toLowerCase();
    return LOOPBACK_HOSTS.has(normalized);
}

function parseRequestArgs(args, defaultProtocol) {
    const first = args[0];
    let urlObj = null;
    let options = {};

    if (typeof first === 'string') {
        try { urlObj = new URL(first); } catch { /* ignore invalid URL, let original throw */ }
        if (args[1] && typeof args[1] === 'object') options = args[1];
    } else if (first instanceof URL) {
        urlObj = first;
        if (args[1] && typeof args[1] === 'object') options = args[1];
    } else if (first && typeof first === 'object') {
        options = first;
    }

    let hostname = String(options.hostname || urlObj?.hostname || options.host || '');
    if (!options.hostname && !urlObj && hostname.includes(':') && !hostname.startsWith('[') && !hostname.includes('::')) {
        hostname = hostname.split(':')[0];
    }
    const protocol = String(options.protocol || urlObj?.protocol || defaultProtocol);
    const method = String(options.method || 'GET').toUpperCase();
    let pathname = '/';
    try {
        pathname = urlObj ? urlObj.pathname : String(options.path || '/').split('?')[0];
    } catch { /* ignore */ }

    return {
        hostname: hostname.replace(/^\[|\]$/g, '').toLowerCase(),
        host: hostname,
        protocol,
        method,
        pathname,
        urlObj,
    };
}

function recordRecentRetry(entry) {
    recentRetries.push({
        time: new Date().toISOString(),
        ...entry,
    });
    if (recentRetries.length > MAX_RECENT_RETRIES) {
        recentRetries.splice(0, recentRetries.length - MAX_RECENT_RETRIES);
    }
}

class RetryClientRequest extends Writable {
    constructor({ requestFn, requestContext, callArgs, callback, requestInfo }) {
        super({ decodeStrings: true, autoDestroy: false });
        this.requestFn = requestFn;
        this.requestContext = requestContext;
        this.callArgs = callArgs;
        this.callback = callback;
        this.requestInfo = requestInfo;

        this.chunks = [];
        this.ended = false;
        this.completed = false;
        this.aborted = false;
        this.retriesScheduled = 0;

        this.attempt = null;
        this.attemptListeners = null;
        this.retryTimer = null;
        this.timeoutMs = null;

        this._startAttempt();
    }

    _startAttempt() {
        if (this.aborted || this.completed) return;

        let attempt;
        try {
            attempt = this.requestFn.apply(this.requestContext, this.callArgs);
        } catch (error) {
            this._handleAttemptError(null, error);
            return;
        }

        this.attempt = attempt;
        const onResponse = (res) => this._handleResponse(attempt, res);
        const onError = (error) => this._handleAttemptError(attempt, error);
        const onSocket = (socket) => {
            if (attempt === this.attempt) this.emit('socket', socket);
        };
        const onTimeout = () => {
            if (attempt === this.attempt) this.emit('timeout');
        };

        this.attemptListeners = { onResponse, onError, onSocket, onTimeout };
        attempt.on('response', onResponse);
        attempt.on('error', onError);
        attempt.on('socket', onSocket);
        attempt.on('timeout', onTimeout);

        if (this.timeoutMs !== null) {
            try { attempt.setTimeout(this.timeoutMs); } catch { /* ignore */ }
        }

        // Replay the buffered request body on retries. The first attempt gets
        // bytes directly through _write / _final.
        if (this.retriesScheduled > 0) {
            for (const chunk of this.chunks) {
                try { attempt.write(chunk); } catch { /* handled by error event */ }
            }
            if (this.ended) {
                try { attempt.end(); } catch { /* handled by error event */ }
            }
        }
    }

    _detachAttempt(attempt) {
        if (!attempt) return;
        const handlers = this.attemptListeners;
        if (handlers) {
            try { attempt.removeListener('response', handlers.onResponse); } catch { /* ignore */ }
            try { attempt.removeListener('error', handlers.onError); } catch { /* ignore */ }
            try { attempt.removeListener('socket', handlers.onSocket); } catch { /* ignore */ }
            try { attempt.removeListener('timeout', handlers.onTimeout); } catch { /* ignore */ }
        }
        if (this.attempt === attempt) {
            this.attempt = null;
            this.attemptListeners = null;
        }
    }

    _discardAttempt(attempt, res = null) {
        if (res) {
            try { res.on('error', () => {}); } catch { /* ignore */ }
            try { res.resume(); } catch { /* ignore */ }
            try { res.destroy(); } catch { /* ignore */ }
        }
        if (attempt) {
            // Keep a no-op error listener installed before detaching ours so a
            // late destroy()/socket error on a discarded attempt can never
            // surface as an unhandled 'error' event.
            try { attempt.on('error', () => {}); } catch { /* ignore */ }
        }
        this._detachAttempt(attempt);
        try { attempt?.destroy(); } catch { /* ignore */ }
    }

    _clearRetryTimer() {
        if (this.retryTimer) {
            clearTimeout(this.retryTimer);
            this.retryTimer = null;
        }
    }

    _scheduleAttempt(delayMs) {
        this._clearRetryTimer();
        if (this.aborted || this.completed) return;
        if (delayMs <= 0) {
            this._startAttempt();
            return;
        }
        this.retryTimer = setTimeout(() => {
            this.retryTimer = null;
            this._startAttempt();
        }, delayMs);
    }

    _handleResponse(attempt, res) {
        if (this.aborted || this.completed) {
            try { res.on('error', () => {}); } catch { /* ignore */ }
            try { res.resume(); } catch { /* ignore */ }
            try { res.destroy(); } catch { /* ignore */ }
            return;
        }
        if (attempt !== this.attempt) {
            try { res.on('error', () => {}); } catch { /* ignore */ }
            try { res.resume(); } catch { /* ignore */ }
            try { res.destroy(); } catch { /* ignore */ }
            return;
        }

        const config = getRequestConfig();
        const status = Number(res.statusCode) || 0;
        const retryable = isRetryableStatus(status, getRequestRanges());
        const canRetry = retryable && this.retriesScheduled < config.maxRetries;

        if (canRetry) {
            this.retriesScheduled += 1;
            const retryNumber = this.retriesScheduled;
            const delayMs = computeDelayMs(config, retryNumber, res.headers?.['retry-after']);
            stats.retriesScheduled += 1;
            stats.lastRetryAt = Date.now();
            const entry = {
                stage: 'retry',
                host: this.requestInfo.host,
                method: this.requestInfo.method,
                path: this.requestInfo.pathname,
                attempt: retryNumber,
                maxRetries: config.maxRetries,
                reason: `HTTP ${status}`,
                delayMs,
            };
            recordRecentRetry(entry);
            console.warn(`${logPrefix} ${entry.method} ${entry.host}${entry.path} failed with HTTP ${status}; retry ${retryNumber}/${config.maxRetries} in ${delayMs}ms`);

            this._discardAttempt(attempt, res);
            this._scheduleAttempt(delayMs);
            return;
        }

        this.completed = true;
        if (this.retriesScheduled > 0) {
            if (retryable) {
                stats.retriesExhausted += 1;
                recordRecentRetry({
                    stage: 'exhausted',
                    host: this.requestInfo.host,
                    method: this.requestInfo.method,
                    path: this.requestInfo.pathname,
                    attempt: this.retriesScheduled,
                    maxRetries: config.maxRetries,
                    reason: `HTTP ${status}`,
                    delayMs: 0,
                });
                console.warn(`${logPrefix} ${this.requestInfo.method} ${this.requestInfo.host}${this.requestInfo.pathname} still failing with HTTP ${status} after ${this.retriesScheduled} retries`);
            } else {
                stats.retriesRecovered += 1;
            }
        }

        if (typeof this.callback === 'function') {
            try { this.callback(res); } catch (error) {
                console.error(`${logPrefix} Response callback threw:`, error);
            }
        }
        this.emit('response', res);
    }

    _handleAttemptError(attempt, error) {
        if (this.aborted || this.completed) return;
        if (attempt && attempt !== this.attempt) return;

        if (isAbortError(error)) {
            this.completed = true;
            if (attempt) this._discardAttempt(attempt);
            this.emit('error', error);
            return;
        }

        const config = getRequestConfig();
        const canRetry = config.retryOnNetworkError && this.retriesScheduled < config.maxRetries;

        if (canRetry) {
            this.retriesScheduled += 1;
            const retryNumber = this.retriesScheduled;
            const delayMs = computeDelayMs(config, retryNumber, null);
            stats.retriesScheduled += 1;
            stats.lastRetryAt = Date.now();
            const reason = String(error?.code || error?.message || error || 'network error').slice(0, 160);
            const entry = {
                stage: 'retry',
                host: this.requestInfo.host,
                method: this.requestInfo.method,
                path: this.requestInfo.pathname,
                attempt: retryNumber,
                maxRetries: config.maxRetries,
                reason,
                delayMs,
            };
            recordRecentRetry(entry);
            console.warn(`${logPrefix} ${entry.method} ${entry.host}${entry.path} failed (${reason}); retry ${retryNumber}/${config.maxRetries} in ${delayMs}ms`);

            if (attempt) this._discardAttempt(attempt);
            this._scheduleAttempt(delayMs);
            return;
        }

        this.completed = true;
        if (this.retriesScheduled > 0) {
            stats.retriesExhausted += 1;
            recordRecentRetry({
                stage: 'exhausted',
                host: this.requestInfo.host,
                method: this.requestInfo.method,
                path: this.requestInfo.pathname,
                attempt: this.retriesScheduled,
                maxRetries: config.maxRetries,
                reason: String(error?.code || error?.message || error || 'network error').slice(0, 160),
                delayMs: 0,
            });
            console.warn(`${logPrefix} ${this.requestInfo.method} ${this.requestInfo.host}${this.requestInfo.pathname} failed after ${this.retriesScheduled} retries: ${error?.message || error}`);
        }

        this.emit('error', error);
        try { super.destroy(); } catch { /* ignore */ }
    }

    _write(chunk, encoding, callback) {
        let buffer;
        try {
            buffer = Buffer.isBuffer(chunk) ? Buffer.from(chunk) : Buffer.from(chunk, encoding === 'buffer' ? undefined : encoding);
        } catch (error) {
            callback(error);
            return;
        }
        this.chunks.push(buffer);
        if (this.attempt) {
            try { this.attempt.write(buffer); } catch { /* surfaced via attempt error event */ }
        }
        callback();
    }

    _final(callback) {
        this.ended = true;
        if (this.attempt) {
            try { this.attempt.end(); } catch { /* surfaced via attempt error event */ }
        }
        callback();
    }

    _destroy(error, callback) {
        this._clearRetryTimer();
        if (this.attempt) this._discardAttempt(this.attempt);
        callback(error);
    }

    abort() {
        if (!this.aborted && !this.completed) {
            this.aborted = true;
            stats.requestsAborted += 1;
        }
        this._clearRetryTimer();
        if (this.attempt) this._discardAttempt(this.attempt);
        this.completed = true;
        try { super.destroy(); } catch { /* ignore */ }
    }

    destroy(error) {
        if (!this.completed && !this.aborted) {
            this.aborted = true;
        }
        return super.destroy(error);
    }

    setTimeout(msecs, callback) {
        this.timeoutMs = Number(msecs) || 0;
        if (typeof callback === 'function') {
            this.once('timeout', callback);
        }
        if (this.attempt) {
            try { this.attempt.setTimeout(this.timeoutMs); } catch { /* ignore */ }
        }
        return this;
    }
}

function shouldWrapRequest(requestInfo) {
    const config = getRequestConfig();
    if (!config.enabled) return false;
    if (config.skipLocalhost && isLoopbackHost(requestInfo.hostname)) return false;
    return true;
}

function createPatchedRequest(originalRequest, defaultProtocol) {
    return function patchedRequest(...args) {
        let requestInfo;
        try {
            requestInfo = parseRequestArgs(args, defaultProtocol);
        } catch {
            return originalRequest.apply(this, args);
        }
        if (!shouldWrapRequest(requestInfo)) {
            return originalRequest.apply(this, args);
        }

        const callArgs = args.slice();
        let callback = null;
        if (typeof callArgs[callArgs.length - 1] === 'function') {
            callback = callArgs.pop();
        }

        stats.requestsObserved += 1;
        try {
            return new RetryClientRequest({
                requestFn: originalRequest,
                requestContext: this,
                callArgs,
                callback,
                requestInfo,
            });
        } catch (error) {
            console.error(`${logPrefix} Failed to wrap outgoing request, falling back to original:`, error);
            return originalRequest.apply(this, args);
        }
    };
}

function installHttpRetryPatch() {
    if (patchInstalled) return;
    patchedHttpRequest = createPatchedRequest(originalHttpRequest, 'http:');
    patchedHttpsRequest = createPatchedRequest(originalHttpsRequest, 'https:');
    http.request = patchedHttpRequest;
    https.request = patchedHttpsRequest;
    patchInstalled = true;
}

function uninstallHttpRetryPatch() {
    if (!patchInstalled) return;
    if (http.request === patchedHttpRequest) http.request = originalHttpRequest;
    if (https.request === patchedHttpsRequest) https.request = originalHttpsRequest;
    patchedHttpRequest = null;
    patchedHttpsRequest = null;
    patchInstalled = false;
}

function recordGenerationEvent(kind, payload) {
    const safePayload = payload && typeof payload === 'object' ? payload : {};
    const jobId = String(safePayload.jobId || '');
    const snapshot = {
        jobId,
        handle: String(safePayload.handle || ''),
        endpoint: String(safePayload.endpoint || ''),
        type: String(safePayload.type || ''),
        characterName: String(safePayload.characterName || ''),
        chatName: String(safePayload.chatName || ''),
        attempt: Number(safePayload.attempt) || 1,
        error: String(safePayload.error || '').slice(0, 200),
    };

    if (kind === 'started') {
        generationCounters.started += 1;
        if (jobId) {
            activeGenerations.delete(jobId);
            activeGenerations.set(jobId, { ...snapshot, startedAt: Date.now() });
            while (activeGenerations.size > MAX_ACTIVE_GENERATIONS) {
                const oldestKey = activeGenerations.keys().next().value;
                activeGenerations.delete(oldestKey);
            }
        }
    } else if (kind === 'succeeded') {
        generationCounters.succeeded += 1;
        if (jobId) activeGenerations.delete(jobId);
    } else if (kind === 'failed') {
        generationCounters.failed += 1;
        if (jobId) activeGenerations.delete(jobId);
    }

    lastGenerationEvent = {
        event: kind,
        time: new Date().toISOString(),
        ...snapshot,
    };
}

function registerServerEventListeners(context) {
    cleanupServerEventListeners();
    pluginContext = context;
    const events = context?.events;
    if (!events || typeof events.on !== 'function') {
        console.warn(`${logPrefix} context.events is unavailable; generation status tracking is disabled.`);
        return;
    }
    const names = events.EVENT_NAMES || {};
    const startedName = names.GENERATION_STARTED || 'generation-started';
    const succeededName = names.GENERATION_SUCCEEDED || 'generation-succeeded';
    const failedName = names.GENERATION_FAILED || 'generation-failed';

    const onStarted = (payload) => { try { recordGenerationEvent('started', payload); } catch { /* ignore */ } };
    const onSucceeded = (payload) => { try { recordGenerationEvent('succeeded', payload); } catch { /* ignore */ } };
    const onFailed = (payload) => { try { recordGenerationEvent('failed', payload); } catch { /* ignore */ } };

    events.on(startedName, onStarted);
    events.on(succeededName, onSucceeded);
    events.on(failedName, onFailed);
    eventDisposers = [
        () => events.off?.(startedName, onStarted),
        () => events.off?.(succeededName, onSucceeded),
        () => events.off?.(failedName, onFailed),
    ];
}

function cleanupServerEventListeners() {
    for (const dispose of eventDisposers) {
        try { dispose(); } catch { /* ignore */ }
    }
    eventDisposers = [];
}

function resolveOwner(req, context) {
    const owner = context?.users?.fromRequest?.(req);
    if (owner?.handle) return owner;
    if (context?.users && context.users.accountsEnabled === false) {
        return { handle: 'default-user', directories: null, profile: { handle: 'default-user', admin: true } };
    }
    return null;
}

function isAdminRequest(req, context) {
    if (context?.users?.accountsEnabled === false) return true;
    return Boolean(req?.user?.profile?.admin);
}

function resetStats() {
    stats = createStats();
    recentRetries.length = 0;
}

function buildStatusPayload() {
    return {
        ok: true,
        config: toPublicConfig(runtime.config),
        statusWhitelistRanges: runtime.ranges,
        patch: {
            installed: patchInstalled,
            httpPatched: http.request === patchedHttpRequest,
            httpsPatched: https.request === patchedHttpsRequest,
        },
        stats: { ...stats },
        recentRetries: recentRetries.slice().reverse(),
        generations: {
            activeCount: activeGenerations.size,
            active: Array.from(activeGenerations.values()).slice(-20),
            counters: { ...generationCounters },
            lastEvent: lastGenerationEvent,
        },
    };
}

function cleanup() {
    if (cleanupDone) return;
    cleanupDone = true;
    cleanupServerEventListeners();
    uninstallHttpRetryPatch();
}

/**
 * @param {import('express').Router} router
 * @param {import('@funnycups/luker').ServerPluginContext} context
 */
export async function init(router, context) {
    logPrefix = `[${context?.plugin?.id || info.id}]`;
    cleanupDone = false;
    const baseDir = context?.plugin?.dir || path.dirname(fileURLToPath(import.meta.url));
    configPath = path.join(baseDir, CONFIG_FILE_NAME);

    // Always start from a clean runtime state, even if the module was reloaded in tests.
    stats = createStats();
    recentRetries.length = 0;
    activeGenerations.clear();
    generationCounters.started = 0;
    generationCounters.succeeded = 0;
    generationCounters.failed = 0;
    lastGenerationEvent = null;

    runtime = compileConfig(readConfigFromDisk());
    installHttpRetryPatch();
    registerServerEventListeners(context);

    router.get('/config', (req, res) => {
        const owner = resolveOwner(req, context);
        if (!owner) {
            return res.status(401).json({ ok: false, error: 'Authentication required' });
        }
        return res.json({
            ok: true,
            config: toPublicConfig(runtime.config),
            defaults: toPublicConfig(DEFAULT_CONFIG),
            editable: isAdminRequest(req, context),
        });
    });

    router.post('/config', context?.users?.requireAdmin || ((_req, _res, next) => next()), (req, res) => {
        const owner = resolveOwner(req, context);
        if (!owner) {
            return res.status(401).json({ ok: false, error: 'Authentication required' });
        }
        try {
            const next = normalizeConfigPatch(req.body, runtime.config);
            writeConfigToDisk(next);
            runtime = compileConfig(next);
            return res.json({ ok: true, config: toPublicConfig(runtime.config) });
        } catch (error) {
            const status = error instanceof HttpError ? error.status : 500;
            if (status >= 500) {
                console.error(`${logPrefix} Failed to save config:`, error);
            }
            return res.status(status).json({ ok: false, error: String(error?.message || error) });
        }
    });

    router.get('/status', (req, res) => {
        const owner = resolveOwner(req, context);
        if (!owner) {
            return res.status(401).json({ ok: false, error: 'Authentication required' });
        }
        return res.json(buildStatusPayload());
    });

    router.post('/stats/reset', context?.users?.requireAdmin || ((_req, _res, next) => next()), (req, res) => {
        const owner = resolveOwner(req, context);
        if (!owner) {
            return res.status(401).json({ ok: false, error: 'Authentication required' });
        }
        resetStats();
        return res.json({ ok: true, stats: { ...stats } });
    });

    if (typeof context?.onExit === 'function') {
        context.onExit(cleanup);
    }

    console.log(`${logPrefix} Plugin loaded. Retry ${runtime.config.enabled ? 'enabled' : 'disabled'}, config: ${configPath}`);
}

export async function exit() {
    cleanup();
    console.log(`${logPrefix} Plugin unloaded.`);
}
