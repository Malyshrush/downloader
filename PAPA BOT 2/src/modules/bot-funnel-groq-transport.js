'use strict';
const https = require('node:https');
const failure = (message, statusCode = 503) => Object.assign(new Error(message), { statusCode });

function providerFailure(status, raw) {
    let reported = '';
    try { const value = JSON.parse(raw || '{}'); reported = String(value?.error?.message || '').slice(0, 8192); } catch { /* Never expose a provider body. */ }
    let message, reason;
    if (status === 401) { reason = 'credentials_rejected'; message = 'Groq отклонил серверный ключ (HTTP 401). Администратору нужно проверить ключ в настройках сервера.'; }
    else if (status === 403) {
        reason = /country|region|territor|geograph/i.test(reported) ? 'region_restricted' : 'server_access_denied';
        message = reason === 'region_restricted' ? 'Groq сообщил об ограничении региона облачного сервера (HTTP 403). Текст запроса здесь ни при чём; администратору нужно настроить поддерживаемое серверное подключение.' : 'Groq запретил запрос с облачного сервера (HTTP 403). Администратору нужно проверить доступ сервера к Groq. Изменение текста запроса не устранит этот отказ.';
    } else if (status === 429) { reason = 'provider_limit'; message = 'Общая квота Groq временно исчерпана. Повторите позже; ваш лимит будет восстановлен.'; }
    else if ([400, 422].includes(status)) { reason = /json|schema|generation/i.test(reported) ? 'structured_output_rejected' : 'request_rejected'; message = reason === 'structured_output_rejected' ? 'Groq не смог сформировать схему (HTTP ' + status + '). Повторите запрос или опишите более короткую воронку. Лимит будет восстановлен.' : 'Groq отклонил параметры генерации (HTTP ' + status + '). Сообщите администратору; лимит будет восстановлен.'; }
    else { reason = 'provider_unavailable'; message = 'Временный сбой Groq (HTTP ' + status + '). Повторите позже; лимит будет восстановлен.'; }
    return Object.assign(failure(message, status === 429 ? 429 : [400, 422].includes(status) ? 422 : 503), { providerStatus: status, providerReason: reason });
}

function requestGroq(payload, apiKey, overrides = {}) {
    const request = overrides.request || https.request;
    const body = Buffer.from(JSON.stringify(payload));
    return new Promise((resolve, reject) => {
        let settled = false, req, response;
        const complete = (error, value) => {
            if (settled) return; settled = true; clearTimeout(timer);
            if (error) { response?.destroy?.(); req?.destroy?.(); reject(error); } else resolve(value);
        };
        const timer = setTimeout(() => complete(failure('Groq не ответил вовремя. Лимит генераций будет восстановлен.')), 45000);
        try {
            req = request({ protocol: 'https:', hostname: 'api.groq.com', port: 443, path: '/openai/v1/chat/completions', method: 'POST',
                family: 4, rejectUnauthorized: true, headers: { Authorization: 'Bearer ' + apiKey, 'Content-Type': 'application/json', 'Content-Length': body.length, Accept: 'application/json', 'Accept-Encoding': 'identity', 'User-Agent': 'PAPA-BOT-Groq/1.0' } }, res => {
                response = res;
                if (res.statusCode !== 200) {
                    const chunks = []; let bytes = 0;
                    res.on('data', part => { const chunk = Buffer.from(part); bytes += chunk.length; if (bytes > 8192) return complete(providerFailure(res.statusCode)); chunks.push(chunk); });
                    res.on('end', () => complete(providerFailure(res.statusCode, /^application\/json(?:;|$)/i.test(String(res.headers['content-type'] || '')) ? Buffer.concat(chunks).toString('utf8') : '')));
                    res.on('error', () => complete(providerFailure(res.statusCode)));
                    res.on('aborted', () => complete(providerFailure(res.statusCode)));
                    return;
                }
                if (!/^application\/json(?:;|$)/i.test(String(res.headers['content-type'] || ''))) return complete(failure('Groq вернул неожиданный формат ответа. Повторите позже; лимит будет восстановлен.', 502));
                const chunks = []; let bytes = 0;
                res.on('data', part => { const chunk = Buffer.from(part); bytes += chunk.length; if (bytes > 262144) return complete(failure('Groq вернул слишком большой ответ.', 502)); chunks.push(chunk); });
                res.on('error', () => complete(failure('Ответ Groq не получен полностью.')));
                res.on('aborted', () => complete(failure('Ответ Groq прерван.')));
                res.on('end', () => {
                    try {
                        const data = JSON.parse(Buffer.concat(chunks).toString('utf8')), choice = data.choices?.[0];
                        if (choice?.finish_reason !== 'stop' || choice.message?.refusal || typeof choice.message?.content !== 'string') throw new Error();
                        complete(null, choice.message.content);
                    } catch { complete(failure('Groq не сформировал полный ответ. Попробуйте более короткую задачу.', 502)); }
                });
            });
            req.on('error', () => complete(failure('Не удалось соединиться с Groq. Повторите позже.')));
            req.end(body);
        } catch { complete(failure('Не удалось отправить запрос в Groq.')); }
    });
}

module.exports = { providerFailure, requestGroq };
