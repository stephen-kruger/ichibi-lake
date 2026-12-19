/**
 * Table visibility for non-superuser callers.
 *
 * Missing tables, `_`-prefixed system tables, views (for table-scoped SQL) and
 * tables the caller cannot read all surface as the same 404
 * (`Table "<name>" not found`). Distinguishing "exists but forbidden" (403)
 * from "does not exist" (404) would let a caller probe guessed names.
 *
 * The real denial is logged server-side so operators can still debug grants.
 * Write denials stay 403 when the caller can already read the table.
 */
import { serializeSql, findLakeTable } from './db.js';
import { checkReadAccess } from './acl.js';
import { isSuperuserKey } from './rbac.js';
import { analyzeUserSql } from './sql-tables.js';

export function tableNotFoundMessage(tableName) {
    return `Table "${tableName}" not found`;
}

export function tableNotFoundError(tableName) {
    return Object.assign(new Error(tableNotFoundMessage(tableName)), { statusCode: 404 });
}

export function isSystemTableName(name) {
    return typeof name === 'string' && name.startsWith('_');
}

export function assertNotSystemTable(tableName) {
    if (isSystemTableName(tableName)) throw tableNotFoundError(tableName);
}

function keyHint(apiKey) {
    if (!apiKey) return '(none)';
    const s = String(apiKey);
    return s.length <= 20 ? s : `${s.slice(0, 20)}...`;
}

export function logHiddenTable(tableName, apiKey, reason) {
    console.error(`[Auth] Hiding table "${tableName}" from key ${keyHint(apiKey)}: ${reason}`);
}

const defaultSqlDeps = {
    isSuperuserKey,
    serializeSql,
    analyzeUserSql,
    findLakeTable,
    checkReadAccess,
};

/**
 * Authorize user-supplied SQL for the caller. Superusers may run any
 * read-only SQL. Everyone else may run a single SELECT that reads only lake
 * tables they have read access to: no table functions, no other catalogs or
 * schemas, no system tables, no views. Throws a 400/403/404-tagged Error.
 *
 * `deps` is injectable so unit tests can stub catalog lookups without Postgres.
 */
export async function authorizeUserSql(sql, apiKey, deps = defaultSqlDeps) {
    const {
        isSuperuserKey: superuser = isSuperuserKey,
        serializeSql: serialize = serializeSql,
        analyzeUserSql: analyze = analyzeUserSql,
        findLakeTable: findTable = findLakeTable,
        checkReadAccess: canRead = checkReadAccess,
    } = deps;

    if (await superuser(apiKey)) return;
    const tables = analyze(await serialize(sql));
    for (const requested of tables) {
        const table = await findTable(requested);
        // Also rejects replacement scans ('file.parquet') and catalog views
        // (duckdb_tables, ...), which are not tables of ducklake.main.
        if (!table) throw tableNotFoundError(requested);
        if (table.name.startsWith('_')) throw tableNotFoundError(requested);
        if (table.type !== 'BASE TABLE') {
            logHiddenTable(requested, apiKey, `"${table.name}" is a view; only tables can be queried with table-scoped SQL`);
            throw tableNotFoundError(requested);
        }
        if (!(await canRead(table.name, apiKey))) {
            logHiddenTable(requested, apiKey, `no read permission for table "${table.name}"`);
            throw tableNotFoundError(requested);
        }
    }
}

/**
 * Throw 404 if the requesting API key cannot read the table. System tables
 * are never reachable. The 404 matches a missing table so existence cannot
 * be probed; the denial reason is logged.
 */
export async function requireReadAccess(tableName, apiKey, deps = { checkReadAccess }) {
    assertNotSystemTable(tableName);
    const canRead = deps.checkReadAccess || checkReadAccess;
    if (!(await canRead(tableName, apiKey))) {
        logHiddenTable(tableName, apiKey, 'no read permission');
        throw tableNotFoundError(tableName);
    }
}

/**
 * If the caller cannot read the table, hide it as 404. Used on write/admin
 * endpoints that otherwise check existence first (missing → 404, exists but
 * no write → 403), which would leak whether a guessed name exists.
 * Callers who can read but not write still get 403 from requireWriteAccess.
 */
export async function hideUnreadableTable(tableName, apiKey, deps = { checkReadAccess }) {
    assertNotSystemTable(tableName);
    const canRead = deps.checkReadAccess || checkReadAccess;
    if (!(await canRead(tableName, apiKey))) {
        logHiddenTable(tableName, apiKey, 'no read permission');
        throw tableNotFoundError(tableName);
    }
}
