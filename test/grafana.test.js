/**
 * Unit tests for src/grafana.js: macro expansion, result shaping and the
 * /grafana router itself. The router runs over HTTP on an ephemeral port with
 * a local in-memory DuckDB standing in for the user-query instance and a stub
 * key/ACL policy, so no gateway stack is needed.
 */
import assert from 'node:assert/strict';
import express from 'express';
import { DuckDBInstance } from '@duckdb/node-api';
import {
    createGrafanaRouter, expandMacros, parseIntervalMs, extractApiKey,
    toTimeSeries, toTable, buildTableSql, normalizeValue, parsePayload,
} from '../src/grafana.js';

let passed = 0, failed = 0;
async function test(name, fn) {
    try { await fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.stack || err.message}`); }
}

const FROM = new Date('2024-01-01T00:00:00.000Z');
const TO = new Date('2024-01-01T01:00:00.000Z');
const CTX = { from: FROM, to: TO, intervalMs: 60000 };

async function unit() {
    console.log('\n▸ grafana: helpers');

    await test('parseIntervalMs', () => {
        assert.equal(parseIntervalMs('500ms'), 500);
        assert.equal(parseIntervalMs('30s'), 30000);
        assert.equal(parseIntervalMs('5m'), 300000);
        assert.equal(parseIntervalMs('1h'), 3600000);
        assert.equal(parseIntervalMs('2d'), 172800000);
        assert.equal(parseIntervalMs('15'), 15000);
        assert.throws(() => parseIntervalMs('soon'), /Invalid interval/);
    });

    await test('extractApiKey: header, bearer, basic password, basic user', () => {
        assert.equal(extractApiKey({ 'x-api-key': 'k1' }), 'k1');
        assert.equal(extractApiKey({ authorization: 'Bearer k2' }), 'k2');
        const b = (s) => `Basic ${Buffer.from(s).toString('base64')}`;
        assert.equal(extractApiKey({ authorization: b('grafana:k3') }), 'k3');
        assert.equal(extractApiKey({ authorization: b('k4:') }), 'k4');
        assert.equal(extractApiKey({}), null);
    });

    await test('expandMacros: time filter, bounds, epoch, interval', () => {
        assert.equal(expandMacros('WHERE $__timeFilter(ts)', CTX),
            "WHERE ts BETWEEN TIMESTAMP '2024-01-01 00:00:00.000' AND TIMESTAMP '2024-01-01 01:00:00.000'");
        assert.equal(expandMacros('$__timeFrom() $__timeTo()', CTX),
            "TIMESTAMP '2024-01-01 00:00:00.000' TIMESTAMP '2024-01-01 01:00:00.000'");
        assert.equal(expandMacros('$__unixEpochFilter(e)', CTX), 'e BETWEEN 1704067200 AND 1704070800');
        assert.equal(expandMacros('$__interval_ms / $__interval', CTX), '60000 / 60000ms');
    });

    await test('expandMacros: time grouping with nested args', () => {
        assert.equal(expandMacros('$__timeGroup(ts, 5m)', CTX), "time_bucket(INTERVAL '300000 milliseconds', ts)");
        assert.equal(expandMacros("$__timeGroupAlias(coalesce(a, b), '1h')", CTX),
            `time_bucket(INTERVAL '3600000 milliseconds', coalesce(a, b)) AS "time"`);
        assert.equal(expandMacros('$__timeGroup(ts, $__interval)', CTX), "time_bucket(INTERVAL '60000 milliseconds', ts)");
        assert.equal(expandMacros('$__timeGroup(ts)', CTX), "time_bucket(INTERVAL '60000 milliseconds', ts)");
    });

    await test('expandMacros: unknown macro and wrong arity are 400s', () => {
        assert.throws(() => expandMacros('$__nope(x)', CTX), e => e.statusCode === 400 && /Unknown macro/.test(e.message));
        assert.throws(() => expandMacros('$__timeFilter()', CTX), e => e.statusCode === 400);
        assert.throws(() => expandMacros('$__timeFilter(ts', CTX), /Unclosed/);
    });

    await test('expandMacros: rejects comment and statement injection in column args', () => {
        assert.throws(() => expandMacros('$__timeFilter(ts; DROP TABLE t)', CTX), e => e.statusCode === 400);
        assert.throws(() => expandMacros('$__timeFilter(ts -- hide)', CTX), e => e.statusCode === 400);
        assert.throws(() => expandMacros('$__unixEpochFilter(e;select 1)', CTX), e => e.statusCode === 400);
    });

    await test('parsePayload: object, JSON string, bare SQL', () => {
        assert.deepEqual(parsePayload({ sql: 'x' }), { sql: 'x' });
        assert.deepEqual(parsePayload('{"format":"table"}'), { format: 'table' });
        assert.deepEqual(parsePayload('SELECT 1'), { sql: 'SELECT 1' });
        assert.deepEqual(parsePayload(''), {});
    });

    await test('normalizeValue: DuckDB values', () => {
        assert.equal(normalizeValue({ micros: 1704067200000000n }), 1704067200000);
        assert.equal(normalizeValue({ days: 1 }), 86400000);
        assert.equal(normalizeValue({ width: 10, scale: 2, value: 150n }), 1.5);
        assert.equal(normalizeValue(5n), 5);
        assert.deepEqual(normalizeValue({ items: ['a', 'b'] }), ['a', 'b']);
    });

    await test('toTimeSeries: split by metric column, sorted', () => {
        const out = toTimeSeries({
            columns: ['time', 'metric', 'v'],
            columnTypes: ['TIMESTAMP', 'VARCHAR', 'DOUBLE'],
            rows: [
                { time: { micros: 2000000n }, metric: 'a', v: 2 },
                { time: { micros: 1000000n }, metric: 'a', v: 1 },
                { time: { micros: 1000000n }, metric: 'b', v: 3 },
            ],
        });
        assert.deepEqual(out, [
            { target: 'a', datapoints: [[1, 1000], [2, 2000]] },
            { target: 'b', datapoints: [[3, 1000]] },
        ]);
    });

    await test('toTimeSeries: one series per numeric column, epoch-second time', () => {
        const out = toTimeSeries({
            columns: ['ts', 'x', 'y', 'label'],
            columnTypes: ['BIGINT', 'INTEGER', 'DOUBLE', 'VARCHAR'],
            rows: [{ ts: 1700000000, x: 1, y: 2.5, label: 'z' }],
        }, { timeColumn: 'ts' });
        assert.deepEqual(out.map(s => s.target), ['x', 'y']);
        assert.deepEqual(out[0].datapoints, [[1, 1700000000000]]);
    });

    await test('toTimeSeries: missing time column is a 400', () => {
        assert.throws(() => toTimeSeries({ columns: ['v'], columnTypes: ['DOUBLE'], rows: [] }), e => e.statusCode === 400);
    });

    await test('toTable: column kinds and epoch-ms times', () => {
        const out = toTable({ columns: ['t', 'n', 's'], columnTypes: ['TIMESTAMP WITH TIME ZONE', 'DECIMAL(5,1)', 'VARCHAR'],
            rows: [{ t: { micros: 5000n }, n: { width: 5, scale: 1, value: 25n }, s: 'x' }] });
        assert.deepEqual(out, { type: 'table', columns: [{ text: 't', type: 'time' }, { text: 'n', type: 'number' }, { text: 's', type: 'string' }], rows: [[5, 2.5, 'x']] });
    });

    await test('buildTableSql: identifiers are validated', () => {
        assert.throws(() => buildTableSql('t; DROP', {}), e => e.statusCode === 400);
        assert.throws(() => buildTableSql('t', { timeColumn: 'a"b' }), e => e.statusCode === 400);
        assert.throws(() => buildTableSql('t', {}), /Pick a time column/);
        assert.match(buildTableSql('t', { format: 'table' }), /^SELECT \* FROM "t" LIMIT 1000$/);
    });
}

// ---------------------------------------------------------------------------
// Router over HTTP
// ---------------------------------------------------------------------------

const instance = await DuckDBInstance.create(':memory:');
const conn = await instance.connect();
await conn.run(`SET TimeZone = 'UTC'`);
await conn.run(`CREATE TABLE sensors AS SELECT
    TIMESTAMP '2024-01-01 00:00:00' + INTERVAL (i) MINUTE AS ts,
    CASE WHEN i % 2 = 0 THEN 'north' ELSE 'south' END AS site,
    i::DOUBLE AS temp,
    (i * 10)::BIGINT AS hum
  FROM range(0, 120) t(i)`);
await conn.run(`CREATE TABLE secret AS SELECT 1 AS x`);

const GOOD = 'good-key';
const READS = new Set(['sensors']);
const queriesRun = [];

const deps = {
    authenticate: async (key) => key === GOOD,
    authorizeSql: async (sql) => {
        if (/\bsecret\b/i.test(sql)) throw Object.assign(new Error('Table "secret" not found'), { statusCode: 404 });
        if (/\bDROP\b/i.test(sql)) throw Object.assign(new Error('Read-only enforcement'), { statusCode: 403 });
    },
    listTables: async () => [...READS],
    tableColumns: async (table) => {
        if (!READS.has(table)) throw Object.assign(new Error(`Table "${table}" not found`), { statusCode: 404 });
        const r = await conn.runAndReadAll(`SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '${table}' ORDER BY ordinal_position`);
        return r.getRowObjects();
    },
    runSql: async (sql, { maxRows }) => {
        queriesRun.push(sql);
        const r = await conn.runAndReadAll(sql);
        const columns = r.columnNames();
        const columnTypes = r.columnTypes().map(t => t.toString());
        const rows = r.getRows().slice(0, maxRows).map(row => Object.fromEntries(columns.map((c, i) => [c, row[i]])));
        return { columns, columnTypes, rows, truncated: false };
    },
    maxRows: () => 100000,
};

const app = express();
app.use(express.json());
app.use('/grafana', createGrafanaRouter(deps));
const server = await new Promise(resolve => { const s = app.listen(0, () => resolve(s)); });
const BASE = `http://127.0.0.1:${server.address().port}/grafana`;

async function call(path, body, headers = { 'x-api-key': GOOD }) {
    const res = await fetch(BASE + path, {
        method: body === undefined ? 'GET' : 'POST',
        headers: { 'Content-Type': 'application/json', ...headers },
        body: body === undefined ? undefined : JSON.stringify(body),
    });
    return { status: res.status, json: await res.json() };
}

const RANGE = { from: '2024-01-01T00:30:00.000Z', to: '2024-01-01T00:59:59.000Z' };

async function http() {
    console.log('\n▸ grafana: router');

    await test('GET / needs a valid key (bearer and basic accepted)', async () => {
        assert.equal((await call('/', undefined, {})).status, 401);
        assert.equal((await call('/', undefined, { 'x-api-key': 'bad' })).status, 401);
        assert.equal((await call('/', undefined, { authorization: `Bearer ${GOOD}` })).status, 200);
        const basic = `Basic ${Buffer.from(`grafana:${GOOD}`).toString('base64')}`;
        const ok = await call('/', undefined, { authorization: basic });
        assert.equal(ok.status, 200);
        assert.equal(ok.json.status, 'ok');
    });

    await test('POST /metrics lists Raw SQL and readable tables only', async () => {
        const { status, json } = await call('/metrics', {});
        assert.equal(status, 200);
        assert.deepEqual(json.map(m => m.value), ['__sql__', 'sensors']);
        assert.ok(json[1].payloads.some(p => p.name === 'timeColumn'));
    });

    await test('POST /metric-payload-options returns typed column choices', async () => {
        const time = await call('/metric-payload-options', { metric: 'sensors', name: 'timeColumn' });
        assert.ok(time.json.some(o => o.value === 'ts'));
        const values = await call('/metric-payload-options', { metric: 'sensors', name: 'valueColumns' });
        assert.deepEqual(values.json.map(o => o.value), ['temp', 'hum']);
        const series = await call('/metric-payload-options', { metric: 'sensors', name: 'metricColumn' });
        assert.deepEqual(series.json.map(o => o.value), ['site']);
        assert.equal((await call('/metric-payload-options', { metric: 'secret', name: 'timeColumn' })).status, 404);
    });

    await test('POST /query: raw SQL time series with macros', async () => {
        const { status, json } = await call('/query', {
            range: RANGE, intervalMs: 600000, maxDataPoints: 500,
            targets: [{ refId: 'A', target: '__sql__', payload: {
                sql: 'SELECT $__timeGroupAlias(ts, $__interval), site AS metric, avg(temp) AS temp FROM sensors WHERE $__timeFilter(ts) GROUP BY ALL ORDER BY 1',
            } }],
        });
        assert.equal(status, 200, JSON.stringify(json));
        assert.deepEqual(json.map(s => s.target).sort(), ['north', 'south']);
        const north = json.find(s => s.target === 'north');
        assert.equal(north.refId, 'A');
        assert.equal(north.datapoints.length, 3); // 00:30, 00:40, 00:50 buckets
        assert.deepEqual(north.datapoints[0], [34, Date.parse('2024-01-01T00:30:00Z')]); // avg(30,32,34,36,38)
    });

    await test('POST /query: table target with aggregate and series-by', async () => {
        const { status, json } = await call('/query', {
            range: RANGE, intervalMs: 1800000,
            targets: [{ refId: 'B', target: 'sensors', payload: { timeColumn: 'ts', valueColumns: ['hum'], metricColumn: 'site', aggregate: 'max' } }],
        });
        assert.equal(status, 200, JSON.stringify(json));
        assert.deepEqual(json.map(s => s.target).sort(), ['north', 'south']);
        assert.deepEqual(json.find(s => s.target === 'south').datapoints, [[590, Date.parse('2024-01-01T00:30:00Z')]]);
    });

    await test('POST /query: table target raw rows and table format; hidden targets skipped', async () => {
        const { status, json } = await call('/query', {
            range: RANGE, maxDataPoints: 5,
            targets: [
                { refId: 'C', target: 'sensors', payload: { timeColumn: 'ts', valueColumns: ['temp'] } },
                { refId: 'D', target: 'sensors', payload: { timeColumn: 'ts', format: 'table' } },
                { refId: 'E', target: 'sensors', hide: true, payload: { timeColumn: 'ts' } },
            ],
        });
        assert.equal(status, 200, JSON.stringify(json));
        assert.equal(json.length, 2);
        assert.equal(json[0].target, 'temp');
        assert.equal(json[0].datapoints.length, 5);
        assert.equal(json[1].type, 'table');
        assert.deepEqual(json[1].columns.map(c => c.type), ['time', 'string', 'number', 'number']);
        assert.equal(json[1].rows[0][0], Date.parse('2024-01-01T00:59:00Z')); // newest first
    });

    await test('POST /query: ACL and read-only errors surface as JSON with a message', async () => {
        const denied = await call('/query', { range: RANGE, targets: [{ refId: 'A', target: '__sql__', payload: { sql: 'SELECT * FROM secret', format: 'table' } }] });
        assert.equal(denied.status, 404);
        assert.match(denied.json.message, /not found/);
        const bad = await call('/query', { range: RANGE, targets: [{ refId: 'A', target: '__sql__', payload: { sql: 'SELECT 1 AS v' } }] });
        assert.equal(bad.status, 400);
        assert.match(bad.json.message, /time column/);
    });

    await test('POST /variable: SQL values, or the table list', async () => {
        const v = await call('/variable', { payload: { target: 'SELECT DISTINCT site FROM sensors ORDER BY 1' }, range: RANGE });
        assert.deepEqual(v.json, [{ __text: 'north', __value: 'north' }, { __text: 'south', __value: 'south' }]);
        const t = await call('/variable', { payload: {} });
        assert.deepEqual(t.json, [{ __text: 'sensors', __value: 'sensors' }]);
    });

    await test('SimpleJSON /search and /annotations', async () => {
        assert.deepEqual((await call('/search', { target: '' })).json, ['sensors']);
        assert.deepEqual((await call('/search', { target: 'SELECT DISTINCT site FROM sensors ORDER BY 1' })).json, ['north', 'south']);
        const a = await call('/annotations', { range: RANGE, annotation: { name: 'hot', query:
            "SELECT ts AS time, 'hot ' || site AS text, 'temp,' || site AS tags FROM sensors WHERE $__timeFilter(ts) AND temp >= 58" } });
        assert.equal(a.status, 200, JSON.stringify(a.json));
        assert.equal(a.json.length, 2);
        assert.equal(a.json[0].time, Date.parse('2024-01-01T00:58:00Z'));
        assert.deepEqual(a.json[0].tags, ['temp', 'north']);
    });

    await test('tag endpoints answer empty lists', async () => {
        assert.deepEqual((await call('/tag-keys', {})).json, []);
        assert.deepEqual((await call('/tag-values', { key: 'x' })).json, []);
    });
}

try {
    await unit();
    await http();
} finally {
    server.close();
}
console.log(`\ngrafana: ${passed} passed, ${failed} failed`);
if (failed) process.exit(1);
