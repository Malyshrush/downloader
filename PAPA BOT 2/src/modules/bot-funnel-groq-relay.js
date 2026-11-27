'use strict';
const crypto = require('node:crypto');
const https = require('node:https');
const { requestGroq, providerFailure } = require('./bot-funnel-groq-transport');
const HOST = 'vk-uploader.onrender.com', PATH = '/internal/papa-bot/groq';
const PURPOSE = 'PAPA_BOT_GROQ_RELAY_V1', MAX_BYTES = 262144, DEADLINE_MS = 135000;
const reasons = new Set(['credentials_rejected', 'region_restricted', 'server_access_denied', 'provider_limit', 'structured_output_rejected', 'request_rejected', 'provider_unavailable']);
const fail = (message, statusCode = 503) => Object.assign(new Error(message), { statusCode });
function sign(secret, at, nonce, body) {
    return crypto.createHmac('sha256', secret).update(PURPOSE + '\0' + at + '\0' + nonce + '\0' + crypto.createHash('sha256').update(body).digest('hex')).digest('hex');
}
function payloadAllowed(value) {
    return value && Object.keys(value).every(key => ['model', 'temperature', 'max_completion_tokens', 'response_format', 'messages'].includes(key)) &&
        ['openai/gpt-oss-120b', 'openai/gpt-oss-20b'].includes(value.model) &&
        Number.isInteger(value.max_completion_tokens) && value.max_completion_tokens > 0 && value.max_completion_tokens <= 12000 &&
        (value.temperature === undefined || value.temperature === .2) &&
        Array.isArray(value.messages) && value.messages.length === 2 && value.messages.every((item, i) => item && Object.keys(item).sort().join(',') === 'content,role' && item.role === (i ? 'user' : 'system') && typeof item.content === 'string' && item.content.length <= 180000) &&
        (value.response_format?.type === 'json_object' || (value.response_format?.type === 'json_schema' && value.response_format.json_schema?.name === 'papa_bot_funnel_v1' && value.response_format.json_schema.strict === true));
}
function relayError(status, value) {
    if (Number.isInteger(value?.providerStatus) && value.providerStatus >= 400 && value.providerStatus <= 599 && reasons.has(value.reason)) {
        return providerFailure(value.providerStatus, value.reason === 'region_restricted' ? '{"error":{"message":"region"}}' : value.reason === 'structured_output_rejected' ? '{"error":{"message":"schema"}}' : '');
    }
    return fail(status === 403 ? 'Сервер генератора отклонил подпись подключения. Администратору нужно проверить настройки Groq.' : status === 429 ? 'Сервер генератора занят. Повторите позже; лимит будет восстановлен.' : 'Сервер генератора временно недоступен. Повторите позже; лимит будет восстановлен.', status === 429 ? 429 : 503);
}
function requestRelay(payload, env, overrides = {}) {
    const secret = String(env.GROQ_RELAY_SECRET || '').trim();
    if (secret.length < 32) return Promise.reject(fail('Не настроен защищённый сервер генератора Groq.'));
    const body = Buffer.from(JSON.stringify(payload));
    if (body.length > MAX_BYTES || !payloadAllowed(payload)) return Promise.reject(fail('Запрос генератора не прошёл проверку.', 422));
    const at = String((overrides.now || Date.now)()), nonce = (overrides.nonce || (() => crypto.randomBytes(16).toString('hex')))();
    return new Promise((resolve, reject) => {
        let settled = false, req, response;
        const complete = (error, value) => { if (settled) return; settled = true; clearTimeout(timer); if (error) { response?.destroy?.(); req?.destroy?.(); reject(error); } else resolve(value); };
        const timer = setTimeout(() => complete(fail('Сервер генератора не ответил вовремя. Лимит будет восстановлен.')), DEADLINE_MS);
        try {
            req = (overrides.request || https.request)({ protocol: 'https:', hostname: HOST, port: 443, path: PATH, method: 'POST', family: 4, agent: false, rejectUnauthorized: true,
                headers: { 'Content-Type': 'application/json', 'Content-Length': body.length, Accept: 'application/json', 'Accept-Encoding': 'identity', 'User-Agent': 'PAPA-BOT-Groq/1.0',
                    'X-Papa-Groq-At': at, 'X-Papa-Groq-Nonce': nonce, 'X-Papa-Groq-Signature': sign(secret, at, nonce, body) } }, res => {
                response = res;
                if (!/^application\/json(?:;|$)/i.test(String(res.headers['content-type'] || ''))) return complete(relayError(res.statusCode));
                let bytes = 0; const parts = [];
                res.on('data', part => { bytes += part.length; if (bytes > MAX_BYTES) complete(fail('Сервер генератора вернул слишком большой ответ.', 502)); else parts.push(Buffer.from(part)); });
                res.on('error', () => complete(relayError(res.statusCode))); res.on('aborted', () => complete(relayError(res.statusCode)));
                res.on('end', () => {
                    let value; try { value = JSON.parse(Buffer.concat(parts).toString('utf8')); } catch { return complete(relayError(res.statusCode)); }
                    if (res.statusCode !== 200 || value?.ok !== true) return complete(relayError(res.statusCode, value));
                    if (typeof value.content !== 'string' || Buffer.byteLength(value.content) > 120000) return complete(fail('Сервер генератора вернул некорректную схему.', 502));
                    complete(null, value.content);
                });
            });
            req.on('error', () => complete(fail('Не удалось соединиться с сервером генератора. Повторите позже.'))); req.end(body);
        } catch { complete(fail('Не удалось отправить запрос серверу генератора.')); }
    });
}
function requestConfiguredGroq(payload, key, env = process.env) {
    const mode = String(env.GROQ_TRANSPORT || 'direct');
    if (mode === 'render') return requestRelay(payload, env);
    if (mode !== 'direct' || env.GROQ_RELAY_SECRET) return Promise.reject(fail('Настройки серверного подключения Groq неполны.'));
    return requestGroq(payload, key);
}
function mountGroqRelay(app, express, overrides = {}) {
    const env = overrides.env || process.env, nonces = new Map(); let active = 0;
    const raw = express.raw({ type: () => true, limit: MAX_BYTES, inflate: false });
    app.post(PATH, (req, res) => raw(req, res, async error => {
        res.set('Cache-Control', 'no-store');
        if (error || !Buffer.isBuffer(req.body)) return res.status(413).json({ ok: false, reason: 'invalid_body' });
        const now = (overrides.now || Date.now)(), secret = String(env.GROQ_RELAY_SECRET || '').trim();
        const at = req.get('X-Papa-Groq-At') || '', nonce = req.get('X-Papa-Groq-Nonce') || '', signature = req.get('X-Papa-Groq-Signature') || '';
        if (secret.length < 32 || !/^\d{13}$/.test(at) || Number(at) < now - 120000 || Number(at) > now + 30000 || !/^[a-f0-9]{32}$/.test(nonce) || !/^[a-f0-9]{64}$/.test(signature) ||
            !crypto.timingSafeEqual(Buffer.from(signature, 'hex'), Buffer.from(sign(secret, at, nonce, req.body), 'hex'))) return res.status(403).json({ ok: false, reason: 'relay_denied' });
        for (const [key, expiry] of nonces) if (expiry < now) nonces.delete(key);
        if (nonces.has(nonce)) return res.status(409).json({ ok: false, reason: 'replayed' });
        if (nonces.size >= 1024 || active >= 3) return res.status(429).json({ ok: false, reason: 'busy' });
        let payload; try { payload = JSON.parse(req.body.toString('utf8')); } catch { return res.status(422).json({ ok: false, reason: 'invalid_payload' }); }
        if (!payloadAllowed(payload)) return res.status(422).json({ ok: false, reason: 'invalid_payload' });
        const key = String(env.GROQ_API_KEY || '').trim();
        if (!key) return res.status(503).json({ ok: false, reason: 'provider_configuration' });
        nonces.set(nonce, now + 180000); active++;
        try {
            const content = await (overrides.requestGroq || requestGroq)(payload, key);
            if (typeof content !== 'string' || Buffer.byteLength(content) > 120000) return res.status(502).json({ ok: false, reason: 'invalid_result' });
            res.json({ ok: true, content });
        } catch (failure) {
            res.status(failure?.statusCode === 429 ? 429 : 503).json({ ok: false, reason: reasons.has(failure?.providerReason) ? failure.providerReason : 'provider_unavailable',
                ...(Number.isInteger(failure?.providerStatus) && failure.providerStatus >= 400 && failure.providerStatus <= 599 ? { providerStatus: failure.providerStatus } : {}) });
        } finally { active--; }
    }));
}
module.exports = { HOST, PATH, DEADLINE_MS, MAX_BYTES, sign, payloadAllowed, requestRelay, requestConfiguredGroq, mountGroqRelay };
