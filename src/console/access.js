/**
 * Console helpers for per-table ACLs (_table_acls) and per-table RBAC
 * overrides (_rbac_table_permissions). Reuses src/acl.js and src/rbac.js.
 */
import { createHash } from 'crypto';
import { execute, executeWithParams, VARCHAR } from '../db.js';
import { getTableAcl, updateTableAcl, ensureTableAcl } from '../acl.js';
import {
    listUsers, getUserRoles, listTablePermissions, setTablePermission, invalidateRbacCache,
} from '../rbac.js';
import { isSystemTable, httpError, SAFE_IDENTIFIER_RE } from './data.js';
import { maskSecret } from './registry.js';

const PERMISSIONS = new Set(['allow_read', 'allow_write', 'deny']);

export function keyId(apiKey) {
    return createHash('sha256').update(String(apiKey)).digest('hex').slice(0, 16);
}

export function normaliseKeyList(raw) {
    if (!Array.isArray(raw)) throw httpError(400, 'Keys must be an array of strings');
    const out = [];
    for (const item of raw) {
        const key = String(item ?? '').trim();
        if (!key) continue;
        if (key.length > 256) throw httpError(400, 'A key is too long');
        if (!out.includes(key)) out.push(key);
    }
    if (out.length > 200) throw httpError(400, 'At most 200 keys are allowed');
    return out;
}

export function normalisePermission(value) {
    const permission = String(value || '').trim();
    if (!PERMISSIONS.has(permission)) throw httpError(400, 'Permission must be allow_read, allow_write or deny');
    return permission;
}

function assertUserTable(table) {
    if (!SAFE_IDENTIFIER_RE.test(table) || isSystemTable(table)) throw httpError(400, 'Invalid table name');
}

async function requireUserTable(table) {
    assertUserTable(table);
    const rows = await executeWithParams(
        `SELECT count(*) AS n FROM information_schema.tables
         WHERE table_schema = 'main' AND table_type = 'BASE TABLE' AND table_name = ?`,
        [table], [VARCHAR]);
    if (Number(rows[0]?.n || 0) === 0) throw httpError(404, `Table "${table}" not found`);
}

function presentKeys(keys, reveal) {
    return (keys || []).map(k => ({
        id: keyId(k),
        masked: maskSecret(k),
        ...(reveal ? { key: k } : {}),
    }));
}

async function userTables() {
    const rows = await execute(
        `SELECT table_name FROM information_schema.tables
         WHERE table_schema = 'main' AND table_type = 'BASE TABLE' ORDER BY table_name`);
    return rows.map(r => r.table_name).filter(name => !isSystemTable(name));
}

export async function listAccessOverview({ revealKeys = false } = {}) {
    const tables = await userTables();
    const aclRows = await execute(`SELECT table_name, owner_keys, reader_keys FROM _table_acls`);
    const aclByTable = new Map(aclRows.map(r => [r.table_name, r]));
    const permRows = await execute(
        `SELECT table_name, count(*) AS n FROM _rbac_table_permissions GROUP BY table_name`);
    const permCount = new Map(permRows.map(r => [r.table_name, Number(r.n)]));
    return {
        tables: tables.map(name => {
            const acl = aclByTable.get(name);
            let ownerKeys = [];
            let readerKeys = [];
            try { ownerKeys = JSON.parse(acl?.owner_keys || '[]'); } catch { ownerKeys = []; }
            try { readerKeys = JSON.parse(acl?.reader_keys || '[]'); } catch { readerKeys = []; }
            return {
                name,
                ownerCount: ownerKeys.length,
                readerCount: readerKeys.length,
                permissionCount: permCount.get(name) || 0,
                owners: presentKeys(ownerKeys, revealKeys),
                readers: presentKeys(readerKeys, revealKeys),
            };
        }),
    };
}

async function resolveUserKey(id) {
    const users = await listUsers();
    const user = users.find(u => keyId(u.api_key) === id);
    if (!user) throw httpError(404, 'RBAC user not found');
    return user;
}

export async function getTableAccess(table, { revealKeys = false } = {}) {
    await requireUserTable(table);
    const acl = (await getTableAcl(table)) || { owner_keys: [], reader_keys: [] };
    const permissions = await listTablePermissions(table);
    const users = [];
    for (const u of await listUsers()) {
        users.push({
            id: keyId(u.api_key),
            name: u.name || '',
            masked: maskSecret(u.api_key),
            active: u.is_active === true || u.is_active === 'true',
            roles: await getUserRoles(u.api_key),
        });
    }
    return {
        table,
        owners: presentKeys(acl.owner_keys, revealKeys),
        readers: presentKeys(acl.reader_keys, revealKeys),
        ownerKeys: revealKeys ? acl.owner_keys : undefined,
        readerKeys: revealKeys ? acl.reader_keys : undefined,
        permissions: permissions.map(p => ({
            userId: keyId(p.api_key),
            userName: p.user_name || '',
            masked: maskSecret(p.api_key),
            permission: p.permission,
            grantedAt: p.granted_at ? String(p.granted_at) : null,
        })),
        users,
    };
}

export async function saveTableAcl(table, ownerKeys, readerKeys) {
    await requireUserTable(table);
    const owners = normaliseKeyList(ownerKeys);
    const readers = normaliseKeyList(readerKeys);
    if (owners.length === 0) throw httpError(400, 'At least one owner key is required');
    await ensureTableAcl(table, owners[0]);
    await updateTableAcl(table, owners, readers);
    return getTableAccess(table, { revealKeys: true });
}

export async function saveTablePermission(table, userId, permission, grantedBy) {
    await requireUserTable(table);
    const user = await resolveUserKey(userId);
    await setTablePermission(user.api_key, table, normalisePermission(permission), grantedBy);
    return getTableAccess(table, { revealKeys: true });
}

export async function clearTablePermission(table, userId) {
    await requireUserTable(table);
    const user = await resolveUserKey(userId);
    await executeWithParams(
        `DELETE FROM _rbac_table_permissions WHERE api_key = ? AND table_name = ?`,
        [user.api_key, table], [VARCHAR, VARCHAR]);
    invalidateRbacCache(user.api_key);
    return getTableAccess(table, { revealKeys: true });
}
