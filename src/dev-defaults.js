/**
 * Guard well-known development credentials.
 *
 * Existing deployments and `docker run` of the published image keep the
 * published test API key and/or the default Postgres password, and the
 * bundled entrypoint starts loopback Postgres with password "postgres"
 * without setting ICHIBI_ALLOW_DEV_DEFAULTS. Refusing those defaults at
 * startup put every such container into a restart loop.
 *
 * By default the gateway logs a [Security] WARNING and continues booting.
 * Set ICHIBI_STRICT_CREDENTIALS=1 to refuse the defaults instead.
 * ICHIBI_ALLOW_DEV_DEFAULTS=1 silences the warning (local Compose).
 * Loopback / embedded Postgres from docker/entrypoint.sh is never treated
 * as a credential problem.
 */

export const DEV_TEST_API_KEY = 'ICHIBI_LAKE_TEST_7a96c3e2-b1fe-4705-9064-fc1882674b13';
export const DEV_POSTGRES_PASSWORD = 'postgres';

function flagEnabled(value) {
    return /^(1|true|yes|on)$/i.test(String(value || '').trim());
}

export function allowDevDefaults(env = process.env) {
    return flagEnabled(env.ICHIBI_ALLOW_DEV_DEFAULTS);
}

export function strictCredentials(env = process.env) {
    return flagEnabled(env.ICHIBI_STRICT_CREDENTIALS);
}

function isLoopbackHost(host) {
    const value = String(host || '').trim().toLowerCase();
    return value === '' || value === 'localhost' || value === '127.0.0.1' || value === '::1' || value === '0.0.0.0';
}

/**
 * True when the gateway is talking to Postgres on loopback, including the
 * bundled server started by docker/entrypoint.sh (EMBEDDED_POSTGRES=auto).
 */
export function usesEmbeddedLoopbackPostgres(env = process.env) {
    const embedded = String(env.EMBEDDED_POSTGRES || '').trim().toLowerCase();
    if (/^(1|true|yes|on)$/.test(embedded)) return true;
    if (/^(0|false|no|off)$/.test(embedded)) return isLoopbackHost(env.DUCKLAKE_PG_HOST);
    return isLoopbackHost(env.DUCKLAKE_PG_HOST);
}

function apiKeys(env) {
    return String(env.API_KEYS || env.API_KEY || '')
        .split(',')
        .map(s => s.trim())
        .filter(Boolean);
}

/**
 * Returns a list of human-readable problems. Empty when there is nothing to
 * warn about (or when ICHIBI_ALLOW_DEV_DEFAULTS is set).
 */
export function devDefaultProblems(env = process.env) {
    if (allowDevDefaults(env)) return [];
    const problems = [];
    if (apiKeys(env).includes(DEV_TEST_API_KEY)) {
        problems.push('API_KEYS still contains the published development test key');
    }
    const pgPass = env.DUCKLAKE_PG_PASSWORD ?? env.POSTGRES_PASSWORD;
    if (pgPass === DEV_POSTGRES_PASSWORD && !usesEmbeddedLoopbackPostgres(env)) {
        problems.push('Postgres password is still the default "postgres"');
    }
    return problems;
}

function warningMessage(problems) {
    return `${problems.join('; ')}. Replace these credentials before any shared deployment. Set ICHIBI_STRICT_CREDENTIALS=1 to refuse startup.`;
}

/**
 * Log a startup warning when well-known development credentials are in use.
 * Returns the problem list (empty when there is nothing to warn about).
 */
export function warnDevDefaults(env = process.env, log = console.warn) {
    const problems = devDefaultProblems(env);
    if (!problems.length) return problems;
    log(`[Security] WARNING: ${warningMessage(problems)}`);
    return problems;
}

/**
 * Warn about development defaults, or throw when ICHIBI_STRICT_CREDENTIALS is
 * set. Never throws for the bundled loopback Postgres password alone.
 */
export function assertDevDefaultsAllowed(env = process.env) {
    const problems = devDefaultProblems(env);
    if (!problems.length) return;
    if (!strictCredentials(env)) {
        warnDevDefaults(env);
        return;
    }
    const err = new Error(
        `${problems.join('; ')}. Set unique credentials, or unset ICHIBI_STRICT_CREDENTIALS.`
    );
    err.code = 'DEV_DEFAULTS';
    throw err;
}
