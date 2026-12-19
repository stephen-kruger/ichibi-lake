/**
 * Guard well-known development credentials.
 *
 * Local Compose / native quick-starts keep working when
 * ICHIBI_ALLOW_DEV_DEFAULTS is set (docker/.env.example does this). Any other
 * process that still has the published test API key or the default Postgres
 * password refuses to start.
 */

export const DEV_TEST_API_KEY = 'ICHIBI_LAKE_TEST_7a96c3e2-b1fe-4705-9064-fc1882674b13';
export const DEV_POSTGRES_PASSWORD = 'postgres';

export function allowDevDefaults(env = process.env) {
    return /^(1|true|yes|on)$/i.test(String(env.ICHIBI_ALLOW_DEV_DEFAULTS || '').trim());
}

function apiKeys(env) {
    return String(env.API_KEYS || env.API_KEY || '')
        .split(',')
        .map(s => s.trim())
        .filter(Boolean);
}

/**
 * Returns a list of human-readable problems. Empty when the process may start.
 */
export function devDefaultProblems(env = process.env) {
    if (allowDevDefaults(env)) return [];
    const problems = [];
    if (apiKeys(env).includes(DEV_TEST_API_KEY)) {
        problems.push('API_KEYS still contains the published development test key');
    }
    const pgPass = env.DUCKLAKE_PG_PASSWORD ?? env.POSTGRES_PASSWORD;
    if (pgPass === DEV_POSTGRES_PASSWORD) {
        problems.push('Postgres password is still the default "postgres"');
    }
    return problems;
}

export function assertDevDefaultsAllowed(env = process.env) {
    const problems = devDefaultProblems(env);
    if (!problems.length) return;
    const err = new Error(
        `${problems.join('; ')}. Set unique credentials, or set ICHIBI_ALLOW_DEV_DEFAULTS=1 for local development.`
    );
    err.code = 'DEV_DEFAULTS';
    throw err;
}
