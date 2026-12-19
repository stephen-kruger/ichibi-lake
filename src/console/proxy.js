/**
 * Reverse-proxy helpers for the admin console. Express is not configured with
 * `trust proxy` on the gateway app (src/index.js), so req.secure and req.ip
 * ignore X-Forwarded-* unless the console reads them itself when TRUST_PROXY
 * is enabled.
 */

export function trustProxyEnabled(env = process.env) {
    const v = String(env.TRUST_PROXY || '').trim().toLowerCase();
    return v === '1' || v === 'true' || v === 'yes' || v === 'on';
}

function header(req, name) {
    if (typeof req.get === 'function') return req.get(name) || '';
    const headers = req.headers || {};
    return headers[name.toLowerCase()] || headers[name] || '';
}

function firstHop(value) {
    return String(value || '').split(',')[0].trim();
}

/** True when the client connection is HTTPS, including TLS terminated at a trusted proxy. */
export function requestIsSecure(req, env = process.env) {
    if (req.secure) return true;
    if (!trustProxyEnabled(env)) return false;
    return firstHop(header(req, 'X-Forwarded-Proto')).toLowerCase() === 'https';
}

/**
 * Client address used for login/setup throttling and the audit log.
 * When TRUST_PROXY is set, the left-most X-Forwarded-For hop is preferred.
 */
export function clientIpFromRequest(req, env = process.env) {
    if (trustProxyEnabled(env)) {
        const forwarded = firstHop(header(req, 'X-Forwarded-For'));
        if (forwarded) return forwarded;
    }
    return req.ip || req.socket?.remoteAddress || '';
}
