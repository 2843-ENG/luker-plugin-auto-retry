import fs from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import path from 'node:path';
import { PassThrough, Writable } from 'node:stream';
import { TextDecoder } from 'node:util';
import { fileURLToPath } from 'node:url';
import zlib from 'node:zlib';

export const info = {
    id: 'auto-retry',
    name: 'Auto Retry',
    description: '当服务端出站请求失败时自动按策略重新发送（覆盖 LLM 生成等 node-fetch 上游请求，含 HTTP 2xx 空响应/错误响应/正文过短）',
};

const DEFAULT_CONFIG = Object.freeze({
    enabled: true,
    maxRetries: 2,
    baseDelayMs: 1000,
    maxDelayMs: 15000,
    statusWhitelist: '429, 500-599',
    retryOnNetworkError: true,
    retryOnSoftFailure: true,
    minResponseChars: 200,
    respectRetryAfter: true,
    skipLocalhost: true,
});

const CONFIG_FILE_NAME = 'config.json';
const MAX_RECENT_RETRIES = 40;
const MAX_ACTIVE_GENERATIONS = 200;
const LOOPBACK_HOSTS = new Set(['localhost', '127.0.0.1', '::1', '0:0:0:0:0:0:0:1']);
const UNSUPPORTED_ENCODING = Symbol('unsupported-encoding');

// Soft-failure body inspection limits. Responses larger than these are
// treated as valid and streamed/passed through untouched.
const SOFT_BODY_MAX_BYTES = 4 * 1024 * 1024;
const SOFT_RAW_MAX_BYTES = 8 * 1024 * 1024;

const METADATA_ONLY_KEYS = new Set([
    'id', 'object', 'created', 'created_at', 'model', 'system_fingerprint', 'service_tier',
    'usage', 'usageMetadata', 'seed', 'prompt_filter_results', 'type', 'event', 'index',
    'done', 'done_reason', 'total_duration', 'load_duration', 'prompt_eval_count',
    'prompt_eval_duration', 'eval_count', 'eval_duration', 'responseId',
]);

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
        softFailuresDetected: 0,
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
    if ('retryOnSoftFailure' in body) next.retryOnSoftFailure = Boolean(body.retryOnSoftFailure);
    if ('respectRetryAfter' in body) next.respectRetryAfter = Boolean(body.respectRetryAfter);
    if ('skipLocalhost' in body) next.skipLocalhost = Boolean(body.skipLocalhost);
    if ('maxRetries' in body) next.maxRetries = clampInt(body.maxRetries, 0, 10, current.maxRetries);
    if ('baseDelayMs' in body) next.baseDelayMs = clampInt(body.baseDelayMs, 0, 60_000, current.baseDelayMs);
    if ('maxDelayMs' in body) next.maxDelayMs = clampInt(body.maxDelayMs, 0, 300_000, current.maxDelayMs);
    if ('minResponseChars' in body) next.minResponseChars = clampInt(body.minResponseChars, 0, 100_000, current.minResponseChars);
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
        retryOnSoftFailure: Boolean(config.retryOnSoftFailure),
        minResponseChars: config.minResponseChars,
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

function nonEmptyString(value) {
    return typeof value === 'string' && value.length > 0;
}

function getHeaderValue(res, name) {
    const headers = res?.headers;
    if (!headers) return '';
    const value = headers[name] ?? headers[String(name).toLowerCase()];
    if (Array.isArray(value)) return value[0] == null ? '' : String(value[0]);
    return value == null ? '' : String(value);
}

function destroyResponse(res) {
    if (!res) return;
    try { res.on('error', () => {}); } catch { /* ignore */ }
    try { res.resume(); } catch { /* ignore */ }
    try { res.destroy(); } catch { /* ignore */ }
}

function createPrematureCloseError(message) {
    const error = new Error(message || 'connection closed prematurely');
    error.code = 'ECONNRESET';
    return error;
}

function isInspectableContentType(contentType) {
    const ct = String(contentType || '').toLowerCase();
    if (!ct) return true;
    const base = ct.split(';')[0].trim();
    if (base.includes('json')) return true;
    if (base.startsWith('text/')) return true;
    if (base.includes('xml') || base.includes('javascript')) return true;
    if (base === 'application/x-www-form-urlencoded') return true;
    return false;
}

function createDecompressor(encodingHeader) {
    const tokens = String(encodingHeader || '')
        .toLowerCase()
        .split(',')
        .map(token => token.trim())
        .filter(Boolean);
    if (tokens.length === 0) return null;
    if (tokens.length > 1) return UNSUPPORTED_ENCODING;
    const encoding = tokens[0];
    if (encoding === 'identity' || encoding === 'none') return null;
    if (encoding === 'gzip' || encoding === 'x-gzip' || encoding === 'deflate') return zlib.createUnzip();
    if (encoding === 'br') return zlib.createBrotliDecompress();
    return UNSUPPORTED_ENCODING;
}

function createResponseFacade(res) {
    const facade = new PassThrough();
    // Never let an unattached/destroyed facade crash the process.
    facade.on('error', () => {});
    const copyKeys = [
        'statusCode', 'statusMessage', 'httpVersion', 'httpVersionMajor', 'httpVersionMinor',
        'headers', 'rawHeaders', 'url',
    ];
    for (const key of copyKeys) {
        const value = res?.[key];
        if (value === undefined) continue;
        try {
            facade[key] = Array.isArray(value) ? value.slice() : value;
        } catch { /* ignore */ }
    }
    try {
        Object.defineProperty(facade, 'complete', { get: () => Boolean(res?.complete), configurable: true });
        Object.defineProperty(facade, 'aborted', { get: () => Boolean(res?.aborted), configurable: true });
        Object.defineProperty(facade, 'trailers', { get: () => res?.trailers, configurable: true });
        if (res?.socket) {
            Object.defineProperty(facade, 'socket', { get: () => res.socket, configurable: true });
        }
    } catch { /* ignore */ }
    return facade;
}

function formatErrorValue(value) {
    if (value === null || value === undefined || value === false || value === '') return '';
    if (typeof value === 'string') return value.slice(0, 160);
    if (typeof value === 'object') {
        const message = value.message || value.detail || value.error_description || value.msg || value.status || value.type;
        if (typeof message === 'string' && message) return message.slice(0, 160);
        try {
            return JSON.stringify(value).slice(0, 160);
        } catch {
            return 'error';
        }
    }
    return String(value).slice(0, 160);
}

function extractPayloadError(obj) {
    if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return '';
    const hasChoices = Array.isArray(obj.choices) && obj.choices.length > 0;
    const hasCandidates = Array.isArray(obj.candidates) && obj.candidates.length > 0;
    if (hasChoices || hasCandidates) return '';
    if (obj.error) return formatErrorValue(obj.error) || 'error';
    if (obj.type === 'error') return formatErrorValue(obj.error || obj.message) || 'error';
    if (obj.success === false) return formatErrorValue(obj.error || obj.message) || 'success=false';
    if (obj.ok === false) return formatErrorValue(obj.error || obj.message) || 'ok=false';
    if (typeof obj.code === 'number' && obj.code >= 400 && typeof obj.message === 'string' && obj.message) {
        return `code ${obj.code}: ${obj.message.slice(0, 120)}`;
    }
    return '';
}

// ---------------------------------------------------------------------------
// Soft-failure (HTTP 2xx empty / error / too-short body) detection helpers
// ---------------------------------------------------------------------------

function countVisibleChars(text) {
    if (!text) return 0;
    const compact = String(text).replace(/\s+/g, '');
    let count = 0;
    for (const _char of compact) count += 1;
    return count;
}

function createTextAccumulator() {
    return {
        text: '',
        structural: false,
        addText(value) {
            if (typeof value === 'string' && value.length > 0) this.text += value;
        },
    };
}

function analyzeContentParts(blocks, acc) {
    if (typeof blocks === 'string') {
        acc.addText(blocks);
        return;
    }
    if (!Array.isArray(blocks)) return;
    for (const block of blocks) {
        if (block === null || block === undefined) continue;
        if (typeof block === 'string') {
            acc.addText(block);
            continue;
        }
        if (typeof block !== 'object') continue;
        const type = typeof block.type === 'string' ? block.type.toLowerCase() : '';
        if (type === 'thinking' || type === 'redacted_thinking' || type === 'reasoning') continue;
        if (nonEmptyString(block.thinking) && !nonEmptyString(block.text)) continue;
        if (nonEmptyString(block.text)) acc.addText(block.text);
        if (nonEmptyString(block.refusal)) acc.addText(block.refusal);
        if (!type || type === 'text' || type === 'output_text' || type === 'input_text' || type === 'refusal') {
            if (block.image_url || block.input_audio || block.source || block.functionCall || block.function_call || block.inlineData || block.inline_data || block.executableCode || block.codeExecutionResult) {
                acc.structural = true;
            }
            continue;
        }
        if (type === 'image_url' || type === 'input_image' || type === 'input_audio' || type === 'audio' || type === 'image') {
            acc.structural = true;
            continue;
        }
        // tool_use / tool_result / server_tool_use / web_search_tool_result / ...
        acc.structural = true;
    }
}

function analyzeMessage(message, acc) {
    if (message === null || message === undefined) return;
    if (typeof message === 'string') {
        acc.addText(message);
        return;
    }
    if (typeof message !== 'object') return;
    if (typeof message.content === 'string') acc.addText(message.content);
    else if (Array.isArray(message.content)) analyzeContentParts(message.content, acc);
    if (nonEmptyString(message.refusal)) acc.addText(message.refusal);
    // reasoning_content / reasoning / thinking are not visible output.
    if (Array.isArray(message.tool_calls) && message.tool_calls.length > 0) acc.structural = true;
    if (message.function_call && typeof message.function_call === 'object' && Object.keys(message.function_call).length > 0) acc.structural = true;
    if (Array.isArray(message.images) && message.images.length > 0) acc.structural = true;
    if (message.audio && typeof message.audio === 'object') {
        if (nonEmptyString(message.audio.transcript)) acc.addText(message.audio.transcript);
        if (nonEmptyString(message.audio.data)) acc.structural = true;
    }
}

function analyzeDelta(delta, acc) {
    if (delta === null || delta === undefined) return;
    if (typeof delta === 'string') {
        acc.addText(delta);
        return;
    }
    if (typeof delta !== 'object') return;
    const type = typeof delta.type === 'string' ? delta.type.toLowerCase() : '';
    const isReasoningDelta = type.includes('thinking') || type.includes('reasoning');
    if (!isReasoningDelta) {
        if (typeof delta.content === 'string') acc.addText(delta.content);
        else if (Array.isArray(delta.content)) analyzeContentParts(delta.content, acc);
        if (nonEmptyString(delta.text)) acc.addText(delta.text);
        if (nonEmptyString(delta.refusal)) acc.addText(delta.refusal);
    }
    if (nonEmptyString(delta.partial_json)) acc.structural = true;
    if (Array.isArray(delta.tool_calls) && delta.tool_calls.length > 0) acc.structural = true;
    if (delta.function_call && typeof delta.function_call === 'object' && Object.keys(delta.function_call).length > 0) acc.structural = true;
    if (delta.functionCall && typeof delta.functionCall === 'object' && Object.keys(delta.functionCall).length > 0) acc.structural = true;
    if (Array.isArray(delta.images) && delta.images.length > 0) acc.structural = true;
    if (delta.audio && typeof delta.audio === 'object') {
        if (nonEmptyString(delta.audio.transcript)) acc.addText(delta.audio.transcript);
        if (nonEmptyString(delta.audio.data)) acc.structural = true;
    }
}

function analyzeChoice(choice, acc) {
    if (!choice || typeof choice !== 'object') return;
    if (choice.message) analyzeMessage(choice.message, acc);
    if (choice.delta) analyzeDelta(choice.delta, acc);
    if (nonEmptyString(choice.text)) acc.addText(choice.text);
}

function analyzeGeminiParts(parts, acc) {
    if (!Array.isArray(parts)) return;
    for (const part of parts) {
        if (part === null || part === undefined) continue;
        if (typeof part === 'string') {
            acc.addText(part);
            continue;
        }
        if (typeof part !== 'object') continue;
        const isThought = part.thought === true || part.type === 'thinking';
        if (!isThought && nonEmptyString(part.text)) acc.addText(part.text);
        if (part.functionCall || part.function_call || part.inlineData || part.inline_data
            || part.executableCode || part.executable_code || part.codeExecutionResult || part.code_execution_result
            || part.fileData || part.file_data) {
            acc.structural = true;
        }
    }
}

function analyzeCandidate(candidate, acc) {
    if (!candidate || typeof candidate !== 'object') return;
    if (candidate.content && typeof candidate.content === 'object') analyzeGeminiParts(candidate.content.parts, acc);
    if (nonEmptyString(candidate.text)) acc.addText(candidate.text);
}

function analyzeResponsesOutput(output, acc) {
    if (!Array.isArray(output)) return;
    for (const item of output) {
        if (!item || typeof item !== 'object') continue;
        if (item.type === 'message') {
            if (typeof item.content === 'string') acc.addText(item.content);
            else analyzeContentParts(item.content, acc);
            if (nonEmptyString(item.refusal)) acc.addText(item.refusal);
            continue;
        }
        if (item.type === 'reasoning') continue;
        // function_call / custom_tool_call / web_search_call / image_generation_call...
        acc.structural = true;
    }
}

function analyzeCompletionBody(obj) {
    const acc = createTextAccumulator();
    const finish = (completion) => ({
        completion,
        text: acc.text,
        structural: acc.structural,
    });

    if (Array.isArray(obj.choices)) {
        for (const choice of obj.choices) analyzeChoice(choice, acc);
        return finish(true);
    }
    if (Array.isArray(obj.candidates)) {
        for (const candidate of obj.candidates) analyzeCandidate(candidate, acc);
        return finish(true);
    }
    if (obj.type === 'message' && (typeof obj.content === 'string' || Array.isArray(obj.content))) {
        analyzeMessage(obj, acc);
        return finish(true);
    }
    if (obj.object === 'response' && Array.isArray(obj.output)) {
        analyzeResponsesOutput(obj.output, acc);
        return finish(true);
    }
    if (obj.message && typeof obj.message === 'object' && !Array.isArray(obj.message)) {
        analyzeMessage(obj.message, acc);
        return finish(true);
    }
    if (typeof obj.response === 'string' && ('done' in obj || 'thinking' in obj)) {
        acc.addText(obj.response);
        return finish(true);
    }
    if (Array.isArray(obj.results) && obj.results.length > 0
        && obj.results.every(item => item && typeof item === 'object' && typeof item.text === 'string')) {
        for (const item of obj.results) acc.addText(item.text);
        return finish(true);
    }
    if (typeof obj.generated_text === 'string') {
        acc.addText(obj.generated_text);
        return finish(true);
    }
    return finish(false);
}

/**
 * Inspect a complete (non-stream) 2xx response body for "soft failures":
 * HTTP 200 but empty body / JSON error payload / no content or too-short
 * visible completion text. Non-completion JSON (unrelated API calls) passes.
 * @returns {string} empty string when the body is acceptable, otherwise a reason.
 */
function evaluateBodySoftFailure(text, contentType, minResponseChars = 0) {
    const raw = String(text || '');
    if (!raw.trim()) return 'empty body';
    const expectJson = /json/i.test(String(contentType || ''));

    let parsed;
    let parsedOk = false;
    try {
        parsed = JSON.parse(raw);
        parsedOk = true;
    } catch {
        parsedOk = false;
    }
    if (!parsedOk) {
        return expectJson ? 'invalid JSON body' : '';
    }
    if (parsed === null || typeof parsed !== 'object') return '';
    if (Array.isArray(parsed)) return '';

    const errorReason = extractPayloadError(parsed);
    if (errorReason) return `error payload: ${errorReason}`;

    const analysis = analyzeCompletionBody(parsed);
    if (!analysis.completion) return '';
    if (analysis.structural) return '';
    const chars = countVisibleChars(analysis.text);
    if (chars === 0) return 'empty content';
    if (minResponseChars > 0 && chars < minResponseChars) {
        return `response too short (${chars} < ${minResponseChars} chars)`;
    }
    return '';
}

/**
 * Evaluate one SSE `data:` payload / NDJSON line.
 * @returns {{ meaningful: boolean, error?: string }}
 */
/**
 * Analyze one SSE `data:` payload / NDJSON line / streamed JSON payload.
 * Returns visible text contribution + whether it carries non-text structural
 * content (tool calls, images, ...) which is always considered valid output.
 * @returns {{ text: string, structural: boolean, error: string, fallbackText: string }}
 */
function analyzeStreamPayload(payload) {
    const result = { text: '', structural: false, error: '', fallbackText: '' };
    const raw = String(payload || '').trim();
    if (!raw) return result;
    if (raw === '[DONE]' || raw === '[done]') return result;

    let obj;
    try {
        obj = JSON.parse(raw);
    } catch {
        // Non-JSON payload after `data:` is assumed to be real content.
        result.text = raw;
        return result;
    }
    if (obj === null || obj === undefined) return result;
    if (typeof obj !== 'object') {
        result.text = String(obj);
        return result;
    }
    if (Array.isArray(obj)) {
        if (obj.length > 0) result.structural = true;
        return result;
    }

    const errorReason = extractPayloadError(obj);
    if (errorReason) {
        result.error = errorReason;
        return result;
    }

    const type = typeof obj.type === 'string' ? obj.type : '';
    const acc = createTextAccumulator();
    const finish = () => {
        result.text = acc.text;
        result.structural = result.structural || acc.structural;
        return result;
    };

    // Anthropic / Claude SSE
    if (type === 'content_block_delta') {
        analyzeDelta(obj.delta || {}, acc);
        return finish();
    }
    if (type === 'content_block_start') {
        analyzeContentParts([obj.content_block], acc);
        return finish();
    }
    if (type === 'content_block_stop' || type === 'message_start' || type === 'message_stop' || type === 'message_delta' || type === 'ping') {
        return result;
    }

    // OpenAI Responses API streaming events
    if (type.startsWith('response.')) {
        const tail = type.slice('response.'.length);
        if (tail === 'failed' || tail === 'error') {
            const errValue = obj.response?.error || obj.error;
            result.error = formatErrorValue(errValue) || type;
            return result;
        }
        if (tail === 'output_text.delta' || tail === 'refusal.delta') {
            if (typeof obj.delta === 'string') acc.addText(obj.delta);
            return finish();
        }
        if (tail.endsWith('.delta')) {
            // Reasoning deltas are not visible output; function-call arguments,
            // audio or code deltas are structural content (never "too short").
            if (tail.startsWith('reasoning')) return result;
            if (obj.delta !== undefined && obj.delta !== null && obj.delta !== '') {
                result.structural = true;
            }
            return result;
        }
        if (tail === 'completed' || tail === 'incomplete') {
            const response = obj.response;
            if (response) {
                analyzeResponsesOutput(response.output, acc);
                if (acc.structural) {
                    result.structural = true;
                    return result;
                }
                if (acc.text) result.fallbackText = acc.text;
            }
            return result;
        }
        if (obj.item) {
            analyzeResponsesOutput([obj.item], acc);
            if (acc.structural) {
                result.structural = true;
                return result;
            }
            if (acc.text) result.fallbackText = acc.text;
            return result;
        }
        return result;
    }

    // OpenAI chat/completions chunks (and legacy text completions)
    if (Array.isArray(obj.choices)) {
        for (const choice of obj.choices) analyzeChoice(choice, acc);
        return finish();
    }

    // Gemini generateContent streaming chunks
    if (Array.isArray(obj.candidates)) {
        for (const candidate of obj.candidates) analyzeCandidate(candidate, acc);
        return finish();
    }

    // Anthropic non-stream message / generic role content arrays
    if (Array.isArray(obj.content) && (type === 'message' || type === 'assistant' || obj.role === 'assistant' || obj.role === 'user')) {
        analyzeContentParts(obj.content, acc);
        return finish();
    }

    // Ollama chat chunks: { message: { role, content }, done }
    if (obj.message && typeof obj.message === 'object' && !Array.isArray(obj.message)) {
        analyzeMessage(obj.message, acc);
        return finish();
    }

    // Ollama generate chunks / generic `response` text
    if (typeof obj.response === 'string') {
        acc.addText(obj.response);
        return finish();
    }

    // Kobold / other token streams
    if (nonEmptyString(obj.token)) acc.addText(obj.token);
    if (typeof obj.content === 'string') acc.addText(obj.content);
    if (typeof obj.text === 'string') acc.addText(obj.text);
    if (typeof obj.delta === 'string') acc.addText(obj.delta);
    else if (obj.delta && typeof obj.delta === 'object') analyzeDelta(obj.delta, acc);
    if (acc.text || acc.structural) return finish();

    if (obj.done === false || obj.done === true) return result;

    // Objects that only carry metadata (ids/usages/timestamps) are not content.
    const keys = Object.keys(obj);
    if (keys.length === 0) return result;
    if (keys.every(key => METADATA_ONLY_KEYS.has(key))) return result;

    // Unknown shapes: treat as real (structural) content to avoid holding or
    // falsely retrying responses we do not understand.
    result.structural = true;
    return result;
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
        this.activeRes = null;
        this.inspection = null;
        this.retryTimer = null;
        this.timeoutMs = null;
        this.socketEmitted = false;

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
        this.activeRes = null;
        const onResponse = (res) => this._handleResponse(attempt, res);
        const onError = (error) => this._handleAttemptError(attempt, error);
        const onSocket = (socket) => {
            // node-fetch attaches per-socket listeners on every 'socket' event
            // and only removes them when the request closes, so forwarding a
            // second socket from a retry would leak listeners on keep-alive sockets.
            if (!this.socketEmitted && attempt === this.attempt) {
                this.socketEmitted = true;
                this.emit('socket', socket);
            }
        };
        const onTimeout = () => {
            if (attempt === this.attempt) this.emit('timeout');
        };

        this.attemptListeners = { attempt, onResponse, onError, onSocket, onTimeout };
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

    _removeAttemptListeners(attempt) {
        const handlers = this.attemptListeners;
        if (!attempt || !handlers) return;
        try { attempt.removeListener('response', handlers.onResponse); } catch { /* ignore */ }
        try { attempt.removeListener('error', handlers.onError); } catch { /* ignore */ }
        try { attempt.removeListener('socket', handlers.onSocket); } catch { /* ignore */ }
        try { attempt.removeListener('timeout', handlers.onTimeout); } catch { /* ignore */ }
    }

    _detachAttempt(attempt) {
        if (!attempt) return;
        this._removeAttemptListeners(attempt);
        if (this.attempt === attempt) {
            this.attempt = null;
            this.attemptListeners = null;
        }
    }

    _discardAttempt(attempt, res = null) {
        if (res) destroyResponse(res);
        if (this.activeRes === res) this.activeRes = null;
        if (attempt) {
            // Keep a no-op error listener installed before detaching ours so a
            // late destroy()/socket error on a discarded attempt can never
            // surface as an unhandled 'error' event.
            try { attempt.on('error', () => {}); } catch { /* ignore */ }
            if (res) {
                try { attempt.on('response', (lateRes) => destroyResponse(lateRes)); } catch { /* ignore */ }
            }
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

    _emitResponse(resObj) {
        if (typeof this.callback === 'function') {
            try { this.callback(resObj); } catch (error) {
                console.error(`${logPrefix} Response callback threw:`, error);
            }
        }
        this.emit('response', resObj);
    }

    /**
     * Mimic a native ClientRequest emitting `close` once the delivered response
     * is done. node-fetch relies on `request.on('close')` to remove per-socket
     * listeners; without this, keep-alive sockets accumulate listeners.
     */
    _destroyTransport() {
        if (this.destroyed) return;
        try { super.destroy(); } catch { /* ignore */ }
    }

    _bindTransportClose(stream) {
        if (!stream || typeof stream.once !== 'function') return;
        if (stream.destroyed || stream.closed) {
            this._destroyTransport();
            return;
        }
        stream.once('close', () => this._destroyTransport());
    }

    _finishAccounting({ status, statusRetryable = false, softFailureReason = '' }) {
        if (this.retriesScheduled <= 0) return;
        if (statusRetryable || softFailureReason) {
            stats.retriesExhausted += 1;
            const reason = softFailureReason || `HTTP ${status}`;
            recordRecentRetry({
                stage: 'exhausted',
                host: this.requestInfo.host,
                method: this.requestInfo.method,
                path: this.requestInfo.pathname,
                attempt: this.retriesScheduled,
                maxRetries: getRequestConfig().maxRetries,
                reason,
                delayMs: 0,
            });
            console.warn(`${logPrefix} ${this.requestInfo.method} ${this.requestInfo.host}${this.requestInfo.pathname} still failing (${reason}) after ${this.retriesScheduled} retries`);
        } else {
            stats.retriesRecovered += 1;
        }
    }

    _resolveInspectionMode(res) {
        const config = getRequestConfig();
        if (!config.enabled || !config.retryOnSoftFailure || config.maxRetries <= 0) return null;
        if (this.requestInfo.method !== 'POST') return null;
        const status = Number(res.statusCode) || 0;
        if (status < 200 || status > 299 || status === 204 || status === 205) return null;
        const contentType = getHeaderValue(res, 'content-type').toLowerCase();
        if (contentType.includes('text/event-stream')) return 'sse';
        if (contentType.includes('ndjson') || contentType.includes('jsonl')) return 'ndjson';
        if (!isInspectableContentType(contentType)) return null;
        if (contentType.includes('json')) return 'body';
        return 'rawstream';
    }

    _handleResponse(attempt, res) {
        if (this.aborted || this.completed) {
            destroyResponse(res);
            return;
        }
        if (attempt !== this.attempt) {
            destroyResponse(res);
            return;
        }
        this._removeAttemptListeners(attempt);

        const config = getRequestConfig();
        const status = Number(res.statusCode) || 0;
        const statusRetryable = isRetryableStatus(status, getRequestRanges());

        if (statusRetryable && this.retriesScheduled < config.maxRetries) {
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

        const mode = this._resolveInspectionMode(res);
        if (mode) {
            const decoder = createDecompressor(getHeaderValue(res, 'content-encoding'));
            if (decoder !== UNSUPPORTED_ENCODING) {
                this._startInspection(attempt, res, mode, decoder);
                return;
            }
        }

        // Final (or non-inspected) response: deliver untouched.
        this._finishAccounting({ status, statusRetryable, softFailureReason: '' });
        this.completed = true;
        this.attempt = null;
        this.attemptListeners = null;
        this.activeRes = null;
        this._bindTransportClose(res);
        this._emitResponse(res);
    }

    // ------------------------- response inspection -------------------------

    _startInspection(attempt, res, mode, decoder) {
        const insp = {
            attempt,
            res,
            mode,
            decoder,
            contentType: getHeaderValue(res, 'content-type'),
            rawChunks: [],
            rawBytes: 0,
            decodedChunks: [],
            decodedBytes: 0,
            textDecoder: mode === 'body' ? null : new TextDecoder('utf-8'),
            lineBuffer: '',
            textChars: 0,
            sawContent: false,
            structural: false,
            resEnded: false,
            released: false,
            finished: false,
            cleanedUp: false,
            errorReason: '',
            onResData: null,
            onResEnd: null,
            onResError: null,
            onResAborted: null,
            onResClose: null,
        };

        insp.onResData = (chunk) => this._handleInspectionRawChunk(insp, chunk);
        insp.onResEnd = () => this._handleInspectionResEnd(insp);
        insp.onResError = (error) => this._handleInspectionBodyError(insp, error);
        insp.onResAborted = () => this._handleInspectionBodyError(insp, createPrematureCloseError('aborted'));
        insp.onResClose = () => {
            if (!insp.resEnded && !insp.finished && !insp.released) {
                this._handleInspectionBodyError(insp, createPrematureCloseError('connection closed before response completed'));
            }
        };

        this.inspection = insp;
        this.activeRes = res;
        this.attempt = attempt;

        res.on('data', insp.onResData);
        res.on('end', insp.onResEnd);
        res.on('error', insp.onResError);
        res.on('aborted', insp.onResAborted);
        res.on('close', insp.onResClose);

        if (decoder) {
            insp.onDecoderData = (chunk) => this._handleInspectionDecodedChunk(insp, chunk);
            insp.onDecoderEnd = () => this._handleInspectionDecoderEnd(insp);
            insp.onDecoderError = (error) => this._handleInspectionDecoderError(insp, error);
            decoder.on('data', insp.onDecoderData);
            decoder.on('end', insp.onDecoderEnd);
            decoder.on('error', insp.onDecoderError);
        }
    }

    _cleanupInspection(insp, { destroyRes = false } = {}) {
        if (!insp || insp.cleanedUp) return;
        insp.cleanedUp = true;
        try { insp.res.pause(); } catch { /* ignore */ }
        try {
            insp.res.removeListener('data', insp.onResData);
            insp.res.removeListener('end', insp.onResEnd);
            insp.res.removeListener('error', insp.onResError);
            insp.res.removeListener('aborted', insp.onResAborted);
            insp.res.removeListener('close', insp.onResClose);
        } catch { /* ignore */ }
        if (insp.decoder) {
            try {
                insp.decoder.removeListener('data', insp.onDecoderData);
                insp.decoder.removeListener('end', insp.onDecoderEnd);
                insp.decoder.removeListener('error', insp.onDecoderError);
                insp.decoder.on('error', () => {});
            } catch { /* ignore */ }
            try { insp.decoder.destroy(); } catch { /* ignore */ }
            insp.decoder = null;
        }
        if (this.activeRes === insp.res) this.activeRes = null;
        if (destroyRes && insp.res && !insp.res.destroyed) destroyResponse(insp.res);
    }

    _handleInspectionRawChunk(insp, chunk) {
        if (insp.finished || insp.released || insp.cleanedUp) return;
        const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        insp.rawChunks.push(buffer);
        insp.rawBytes += buffer.length;
        if (insp.rawBytes > SOFT_RAW_MAX_BYTES) {
            this._releaseInspectionAsValid(insp);
            return;
        }
        if (insp.decoder) {
            try {
                insp.decoder.write(buffer);
            } catch (error) {
                this._handleInspectionDecoderError(insp, error);
            }
            return;
        }
        if (insp.mode === 'body') {
            insp.decodedChunks.push(buffer);
            insp.decodedBytes += buffer.length;
            if (insp.decodedBytes > SOFT_BODY_MAX_BYTES) this._releaseInspectionAsValid(insp);
            return;
        }
        this._handleInspectionDecodedChunk(insp, buffer);
    }

    _handleInspectionDecodedChunk(insp, chunk) {
        if (insp.finished || insp.released || insp.cleanedUp) return;
        if (insp.mode === 'body') {
            insp.decodedChunks.push(chunk);
            insp.decodedBytes += chunk.length;
            if (insp.decodedBytes > SOFT_BODY_MAX_BYTES) this._releaseInspectionAsValid(insp);
            return;
        }
        let text = '';
        try {
            text = insp.textDecoder.decode(chunk, { stream: true });
        } catch { /* ignore malformed UTF-8 */ }
        if (text) this._consumeInspectionText(insp, text);
    }

    _consumeInspectionText(insp, text) {
        if (!text || insp.finished || insp.released || insp.cleanedUp) return;
        if (insp.mode === 'rawstream') {
            if (text.trim().length > 0) {
                insp.textChars += countVisibleChars(text);
                if (insp.textChars > 0) insp.sawContent = true;
                this._maybeReleaseInspection(insp);
            }
            return;
        }
        insp.lineBuffer += text;
        let index;
        while ((index = insp.lineBuffer.indexOf('\n')) !== -1) {
            let line = insp.lineBuffer.slice(0, index);
            insp.lineBuffer = insp.lineBuffer.slice(index + 1);
            if (line.endsWith('\r')) line = line.slice(0, -1);
            this._consumeInspectionLine(insp, line);
            if (insp.finished || insp.released || insp.cleanedUp) return;
        }
    }

    _consumeInspectionLine(insp, line) {
        if (insp.finished || insp.released || insp.cleanedUp) return;
        if (insp.mode === 'sse') {
            if (!line) return;
            if (line.startsWith(':')) return; // SSE comment / keepalive
            if (line.startsWith('data:')) {
                this._consumeStreamPayload(insp, line.slice(5).trim());
                return;
            }
            if (line.startsWith('event:') || line.startsWith('id:') || line.startsWith('retry:')) return;
            // Unexpected non-SSE line inside an event-stream: treat as content
            // to avoid holding or falsely retrying a non-standard response.
            if (line.trim()) this._releaseInspectionAsValid(insp);
            return;
        }
        // ndjson
        const trimmed = line.trim();
        if (!trimmed) return;
        this._consumeStreamPayload(insp, trimmed);
    }

    _consumeStreamPayload(insp, payload) {
        if (insp.finished || insp.released || insp.cleanedUp) return;
        const verdict = analyzeStreamPayload(payload);
        if (verdict.error) {
            if (!insp.errorReason) insp.errorReason = verdict.error;
            return;
        }
        if (verdict.structural) {
            insp.structural = true;
            this._releaseInspectionAsValid(insp);
            return;
        }
        if (verdict.text) {
            insp.textChars += countVisibleChars(verdict.text);
            if (insp.textChars > 0) insp.sawContent = true;
        } else if (verdict.fallbackText && insp.textChars === 0) {
            insp.textChars += countVisibleChars(verdict.fallbackText);
            if (insp.textChars > 0) insp.sawContent = true;
        }
        this._maybeReleaseInspection(insp);
    }

    _maybeReleaseInspection(insp) {
        if (insp.finished || insp.released || insp.cleanedUp) return;
        if (insp.structural) {
            this._releaseInspectionAsValid(insp);
            return;
        }
        const minChars = getRequestConfig().minResponseChars;
        if (minChars <= 0) {
            if (insp.sawContent) this._releaseInspectionAsValid(insp);
            return;
        }
        if (insp.textChars >= minChars) this._releaseInspectionAsValid(insp);
    }

    _handleInspectionResEnd(insp) {
        if (insp.finished || insp.released || insp.cleanedUp || insp.resEnded) return;
        if (insp.res.complete === false) {
            this._handleInspectionBodyError(insp, createPrematureCloseError('response ended prematurely'));
            return;
        }
        insp.resEnded = true;
        if (insp.rawBytes === 0) {
            this._handleInspectionSoftFailure(insp, 'empty body');
            return;
        }
        if (insp.decoder) {
            try {
                insp.decoder.end();
            } catch (error) {
                this._handleInspectionDecoderError(insp, error);
            }
            return;
        }
        this._finalizeInspection(insp);
    }

    _handleInspectionDecoderEnd(insp) {
        if (insp.finished || insp.released || insp.cleanedUp || !insp.resEnded) return;
        this._finalizeInspection(insp);
    }

    _handleInspectionDecoderError(insp, error) {
        if (insp.finished || insp.released || insp.cleanedUp || this.aborted || this.completed) return;
        console.warn(`${logPrefix} Failed to decompress ${this.requestInfo.host}${this.requestInfo.pathname} response for soft-failure inspection: ${error?.message || error}`);
        this._handleInspectionSoftFailure(insp, 'invalid compressed body');
    }

    _finalizeInspection(insp) {
        if (insp.finished || insp.released || insp.cleanedUp) return;
        const minChars = getRequestConfig().minResponseChars;
        if (insp.mode === 'body') {
            const text = Buffer.concat(insp.decodedChunks).toString('utf8');
            const reason = evaluateBodySoftFailure(text, insp.contentType, minChars);
            if (reason) {
                this._handleInspectionSoftFailure(insp, reason);
                return;
            }
            this._deliverBufferedResponse(insp, { softFailureReason: '' });
            return;
        }

        // Streaming modes: flush decoder and any trailing partial line.
        let tailText = '';
        try { tailText = insp.textDecoder.decode(); } catch { /* ignore */ }
        if (tailText) this._consumeInspectionText(insp, tailText);
        if (insp.finished || insp.released || insp.cleanedUp) return;
        if (insp.lineBuffer) {
            const tailLine = insp.lineBuffer;
            insp.lineBuffer = '';
            this._consumeInspectionLine(insp, tailLine);
            if (insp.finished || insp.released || insp.cleanedUp) return;
        }
        if (insp.structural) {
            this._releaseInspectionAsValid(insp);
            return;
        }

        let detail = '';
        if (insp.errorReason) {
            detail = `error event: ${insp.errorReason}`;
        } else if (!insp.sawContent) {
            detail = insp.mode === 'rawstream' ? 'empty body' : 'empty stream';
        } else if (minChars > 0 && insp.textChars < minChars) {
            detail = `response too short (${insp.textChars} < ${minChars} chars)`;
        }
        if (!detail) {
            // Threshold satisfied or disabled while the stream was ending.
            this._deliverBufferedResponse(insp, { softFailureReason: '' });
            return;
        }
        this._handleInspectionSoftFailure(insp, detail);
    }

    _handleInspectionSoftFailure(insp, detail) {
        if (insp.finished || insp.released || insp.cleanedUp) return;
        const config = getRequestConfig();
        const status = Number(insp.res.statusCode) || 0;
        const fullReason = `HTTP ${status} ${detail}`.slice(0, 200);
        stats.softFailuresDetected += 1;

        const canRetry = config.enabled && config.retryOnSoftFailure && this.retriesScheduled < config.maxRetries;
        if (canRetry) {
            this.retriesScheduled += 1;
            const retryNumber = this.retriesScheduled;
            const delayMs = computeDelayMs(config, retryNumber, null);
            stats.retriesScheduled += 1;
            stats.lastRetryAt = Date.now();
            const entry = {
                stage: 'retry',
                host: this.requestInfo.host,
                method: this.requestInfo.method,
                path: this.requestInfo.pathname,
                attempt: retryNumber,
                maxRetries: config.maxRetries,
                reason: fullReason,
                delayMs,
            };
            recordRecentRetry(entry);
            console.warn(`${logPrefix} ${entry.method} ${entry.host}${entry.path} ${fullReason}; retry ${retryNumber}/${config.maxRetries} in ${delayMs}ms`);

            const attempt = insp.attempt;
            const res = insp.res;
            insp.finished = true;
            this.inspection = null;
            this._cleanupInspection(insp, { destroyRes: false });
            this._discardAttempt(attempt, res);
            this._scheduleAttempt(delayMs);
            return;
        }

        this._deliverBufferedResponse(insp, { softFailureReason: fullReason });
    }

    _handleInspectionBodyError(insp, error) {
        if (insp.finished || insp.released || insp.cleanedUp || this.aborted || this.completed) return;
        const attempt = insp.attempt;
        insp.finished = true;
        this.inspection = null;
        this._cleanupInspection(insp, { destroyRes: true });
        this._handleAttemptError(attempt, error);
    }

    /**
     * Release a response whose body was determined to be real content:
     * flush buffered bytes into a facade stream, then pipe the remainder.
     * Called during data processing when the underlying res has NOT ended yet.
     */
    _releaseInspectionAsValid(insp) {
        if (insp.finished || insp.released || insp.cleanedUp) return;
        if (insp.resEnded) {
            this._deliverBufferedResponse(insp, { softFailureReason: '' });
            return;
        }
        const res = insp.res;
        const chunks = insp.rawChunks;
        const status = Number(res.statusCode) || 0;
        insp.finished = true;
        insp.released = true;
        this.inspection = null;
        this._cleanupInspection(insp, { destroyRes: false });

        this._finishAccounting({ status, statusRetryable: false, softFailureReason: '' });
        this.completed = true;
        this.attempt = null;
        this.attemptListeners = null;

        const facade = createResponseFacade(res);
        const onResError = (error) => {
            try { facade.destroy(error); } catch { /* ignore */ }
        };
        const onResAborted = () => {
            try { facade.destroy(createPrematureCloseError('aborted')); } catch { /* ignore */ }
        };
        res.on('error', onResError);
        res.on('aborted', onResAborted);
        facade.on('close', () => {
            try {
                res.removeListener('error', onResError);
                res.removeListener('aborted', onResAborted);
            } catch { /* ignore */ }
            if (!res.destroyed && !res.readableEnded) {
                try { res.destroy(); } catch { /* ignore */ }
            }
        });

        if (chunks.length > 0) {
            facade.write(chunks.length === 1 ? chunks[0] : Buffer.concat(chunks));
        }
        this._bindTransportClose(facade);
        this._emitResponse(facade);
        try {
            res.pipe(facade);
        } catch (error) {
            try { facade.destroy(error); } catch { /* ignore */ }
        }
    }

    /**
     * Deliver the fully-buffered response (valid, or exhausted soft failure).
     */
    _deliverBufferedResponse(insp, { softFailureReason = '' } = {}) {
        if (insp.cleanedUp) return;
        const res = insp.res;
        const chunks = insp.rawChunks;
        const status = Number(res.statusCode) || 0;
        insp.finished = true;
        insp.released = true;
        this.inspection = null;
        this._cleanupInspection(insp, { destroyRes: false });

        this._finishAccounting({ status, statusRetryable: false, softFailureReason });
        this.completed = true;
        this.attempt = null;
        this.attemptListeners = null;

        const facade = createResponseFacade(res);
        if (chunks.length > 0) {
            facade.write(chunks.length === 1 ? chunks[0] : Buffer.concat(chunks));
        }
        facade.end();
        this._bindTransportClose(facade);
        this._emitResponse(facade);
    }

    // ---------------------------- error paths ------------------------------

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
        if (this.inspection) {
            const insp = this.inspection;
            this.inspection = null;
            this._cleanupInspection(insp, { destroyRes: true });
            if (insp.attempt) this._discardAttempt(insp.attempt);
        }
        if (this.attempt) this._discardAttempt(this.attempt);
        callback(error);
    }

    abort() {
        if (!this.aborted && !this.completed) {
            this.aborted = true;
            stats.requestsAborted += 1;
        }
        this._clearRetryTimer();
        if (this.inspection) {
            const insp = this.inspection;
            this.inspection = null;
            this._cleanupInspection(insp, { destroyRes: true });
            if (insp.attempt) this._discardAttempt(insp.attempt);
        }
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
