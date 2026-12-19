/** Normalise audit-log list query parameters from the console API. */

export function normaliseAuditQuery(query = {}) {
    const src = query && typeof query === 'object' ? query : { limit: query };
    const limit = Math.max(1, Math.min(1000, Number(src.limit) || 50));
    const offset = Math.max(0, Math.min(100000, Number(src.offset) || 0));
    const q = String(src.q || '').trim().slice(0, 200);
    const username = String(src.username || '').trim().slice(0, 64);
    const action = String(src.action || '').trim().slice(0, 80);
    return { limit, offset, q, username, action };
}
