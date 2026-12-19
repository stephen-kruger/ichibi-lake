/**
 * Unit tests for src/table-auth.js: non-superuser callers must not be able to
 * tell a missing table from one they cannot read. Both cases return 404 with
 * the same message. Superusers still skip table-scoped SQL checks.
 */
import assert from 'node:assert/strict';
import { DuckDBInstance } from '@duckdb/node-api';
import { analyzeUserSql } from '../src/sql-tables.js';
import {
    authorizeUserSql,
    requireReadAccess,
    hideUnreadableTable,
    tableNotFoundMessage,
    tableNotFoundError,
} from '../src/table-auth.js';

let passed = 0, failed = 0;
async function test(name, fn) {
    try { await fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.message}`); }
}

const instance = await DuckDBInstance.create(':memory:');
const conn = await instance.connect();

async function serializeSql(sql) {
    const reader = await conn.runAndReadAll('SELECT json_serialize_sql(?::VARCHAR) AS ast', [sql]);
    return JSON.parse(reader.getRows()[0][0]);
}

const CATALOG = {
    events: { name: 'events', type: 'BASE TABLE' },
    secret: { name: 'secret', type: 'BASE TABLE' },
    secret_view: { name: 'secret_view', type: 'VIEW' },
    _rbac_users: { name: '_rbac_users', type: 'BASE TABLE' },
};

function deps({ superuser = false, readable = new Set(['events']) } = {}) {
    return {
        isSuperuserKey: async () => superuser,
        serializeSql,
        analyzeUserSql,
        findLakeTable: async (name) => CATALOG[String(name).toLowerCase()] || CATALOG[name] || null,
        checkReadAccess: async (name) => readable.has(name),
    };
}

async function catchAuth(fn) {
    try { await fn(); return null; }
    catch (err) { return err; }
}

function assertNotFound(err, tableName) {
    assert.ok(err, 'expected a not-found error');
    assert.equal(err.statusCode, 404, err.message);
    assert.equal(err.message, tableNotFoundMessage(tableName));
}

async function run() {
    console.log('\n▸ table-auth: hide unauthorized tables as 404');

    await test('tableNotFoundError is a 404 with the missing-table message', async () => {
        const err = tableNotFoundError('secret');
        assert.equal(err.statusCode, 404);
        assert.equal(err.message, 'Table "secret" not found');
    });

    await test('SQL: missing and unauthorized tables return indistinguishable 404s', async () => {
        const d = deps();
        const missing = await catchAuth(() => authorizeUserSql('SELECT * FROM no_such_table', 'reader', d));
        const denied = await catchAuth(() => authorizeUserSql('SELECT * FROM secret', 'reader', d));
        assertNotFound(missing, 'no_such_table');
        assertNotFound(denied, 'secret');
        assert.equal(missing.statusCode, denied.statusCode);
        assert.equal(
            missing.message.replace('no_such_table', 'X'),
            denied.message.replace('secret', 'X'),
        );
    });

    await test('SQL: unauthorized table stays 404 however it is referenced', async () => {
        const d = deps();
        for (const sql of [
            'SELECT * FROM secret',
            'SELECT * FROM SECRET',
            'SELECT * FROM events JOIN secret USING (id)',
            'SELECT * FROM events WHERE id IN (SELECT id FROM secret)',
            'WITH x AS (SELECT * FROM secret) SELECT * FROM x',
            'DESCRIBE secret',
        ]) {
            const err = await catchAuth(() => authorizeUserSql(sql, 'reader', d));
            assert.equal(err?.statusCode, 404, `${sql}: ${err?.message}`);
            assert.match(err.message, /not found/);
            assert.doesNotMatch(err.message, /permission|denied|Access/i);
        }
    });

    await test('SQL: views are hidden as not found for non-superusers', async () => {
        const err = await catchAuth(() => authorizeUserSql('SELECT * FROM secret_view', 'reader', deps()));
        assertNotFound(err, 'secret_view');
    });

    await test('SQL: system tables stay 404', async () => {
        const err = await catchAuth(() => authorizeUserSql('SELECT * FROM _rbac_users', 'reader', deps()));
        assert.equal(err?.statusCode, 404);
        assert.match(err.message, /not found/);
    });

    await test('SQL: readable tables are allowed', async () => {
        await authorizeUserSql('SELECT * FROM events', 'reader', deps());
        await authorizeUserSql('SELECT * FROM events JOIN events e2 USING (id)', 'reader', deps());
    });

    await test('SQL: superusers skip table-scoped checks, including missing names', async () => {
        const d = deps({ superuser: true, readable: new Set() });
        await authorizeUserSql('SELECT * FROM secret', 'root', d);
        await authorizeUserSql('SELECT * FROM no_such_table', 'root', d);
        await authorizeUserSql('SELECT * FROM secret_view', 'root', d);
    });

    await test('REST read: missing-style 404 when the caller cannot read the table', async () => {
        const canRead = async (name) => name === 'events';
        await requireReadAccess('events', 'reader', { checkReadAccess: canRead });
        const denied = await catchAuth(() => requireReadAccess('secret', 'reader', { checkReadAccess: canRead }));
        const missing = await catchAuth(() => requireReadAccess('no_such_table', 'acl-only', { checkReadAccess: async () => false }));
        assertNotFound(denied, 'secret');
        assertNotFound(missing, 'no_such_table');
        assert.equal(denied.statusCode, missing.statusCode);
    });

    await test('REST read: system tables stay 404 even if checkReadAccess would allow them', async () => {
        const err = await catchAuth(() => requireReadAccess('_rbac_users', 'root', { checkReadAccess: async () => true }));
        assertNotFound(err, '_rbac_users');
    });

    await test('write/admin hide: unreadable tables 404; readable tables pass through', async () => {
        const canRead = async (name) => name === 'events';
        await hideUnreadableTable('events', 'reader', { checkReadAccess: canRead });
        const denied = await catchAuth(() => hideUnreadableTable('secret', 'acl-only', { checkReadAccess: canRead }));
        assertNotFound(denied, 'secret');
    });

    console.log(`\ntable-auth: ${passed} passed, ${failed} failed`);
    if (failed > 0) process.exit(1);
}

run().catch(err => { console.error(err); process.exit(1); });
