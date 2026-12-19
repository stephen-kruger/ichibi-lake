/**
 * Grafana connector (mounted at /grafana).
 *
 * Speaks the HTTP API of Grafana's "JSON" datasource plugin
 * (simpod-json-datasource), plus the two extra endpoints of the older
 * SimpleJSON plugin (/search, /annotations), so Grafana can chart lake tables:
 *
 *   GET  /                        connection test ("Save & test")
 *   POST /metrics                 the query editor's metric list (tables + "Raw SQL")
 *   POST /metric-payload-options  column choices for the editor's payload fields
 *   POST /query                   time series / table results, one per target
 *   POST /variable                dashboard variable values from SQL
 *   POST /tag-keys, /tag-values   ad hoc filters (not supported: empty lists)
 *   POST /search                  SimpleJSON: table names, or a SQL variable query
 *   POST /annotations             SimpleJSON: annotation events from SQL
 *
 * Authentication: the same API keys as the REST API, sent as the x-api-key
 * header, an "Authorization: Bearer <key>" header, or HTTP basic auth with the
 * key as the password (any user name). Every query goes through the same
 * read-only guard and per-table RBAC/ACL check as POST /query and runs on the
 * isolated user-query instance, so a Grafana key can only read tables it is
 * allowed to read.
 *
 * SQL may use Grafana-style macros (expandMacros below); time literals are
 * UTC, and timestamps without a time zone are taken to be UTC.
 */
import express from 'express';

const SAFE_IDENTIFIER_RE = /^[A-Za-z_][A-Za-z0-9_]{0,62}$/;
const RAW_SQL_METRIC = '__sql__';

function httpError(message, statusCode = 400) {
    return Object.assign(new Error(message), { statusCode });
}

function quoteIdent(name, kind = 'column') {
    if (typeof name !== 'string' || !SAFE_IDENTIFIER_RE.test(name)) {
        throw httpError(`Invalid ${kind}: ${JSON.stringify(name)}`);
    }
    return `"${name}"`;
}

/**
 * Macro column arguments are spliced into SQL. Allow identifiers, quoted
 * identifiers, dotted names and simple expressions such as coalesce(a, b),
 * but reject statement terminators and comment sequences.
 */
export function assertSafeMacroArg(arg, kind = 'macro argument') {
    const value = String(arg ?? '').trim();
    if (!value) throw httpError(`Empty ${kind}`);
    if (/;|--|\/\*|\*\//.test(value)) {
        throw httpError(`Invalid ${kind}: statement terminators and SQL comments are not allowed`);
    }
    if (!/^[A-Za-z0-9_."'(),\s]+$/.test(value)) {
        throw httpError(`Invalid ${kind}: ${JSON.stringify(value)}`);
    }
    return value;
}

// ---------------------------------------------------------------------------
// Request parsing
// ---------------------------------------------------------------------------

/** API key from x-api-key, "Authorization: Bearer", or basic auth (password, else user name). */
export function extractApiKey(headers = {}) {
    if (headers['x-api-key']) return String(headers['x-api-key']).trim();
    const auth = String(headers.authorization || '');
    const bearer = auth.match(/^Bearer\s+(.+)$/i);
    if (bearer) return bearer[1].trim();
    const basic = auth.match(/^Basic\s+(.+)$/i);
    if (basic) {
        const decoded = Buffer.from(basic[1].trim(), 'base64').toString('utf8');
        const sep = decoded.indexOf(':');
        const user = sep >= 0 ? decoded.slice(0, sep) : decoded;
        const pass = sep >= 0 ? decoded.slice(sep + 1) : '';
        return (pass || user).trim() || null;
    }
    return null;
}

/** Grafana interval strings ("500ms", "30s", "5m", "1h", "1d", "1w", "1y") in milliseconds. */
export function parseIntervalMs(text) {
    if (typeof text === 'number' && Number.isFinite(text)) return text;
    const m = String(text ?? '').trim().match(/^(\d+(?:\.\d+)?)\s*(ms|s|m|h|d|w|y)?$/i);
    if (!m) throw httpError(`Invalid interval: ${JSON.stringify(text)}`);
    const unit = { ms: 1, s: 1e3, m: 60e3, h: 3600e3, d: 86400e3, w: 604800e3, y: 31536000e3 }[(m[2] || 's').toLowerCase()];
    return Number(m[1]) * unit;
}

function parseTime(value, fallback) {
    if (value === undefined || value === null || value === '') return fallback;
    const d = typeof value === 'number' ? new Date(value) : new Date(String(value));
    if (Number.isNaN(d.getTime())) throw httpError(`Invalid time: ${JSON.stringify(value)}`);
    return d;
}

/** {from, to} Dates from a Grafana request's range (defaults: the last 6 hours). */
export function parseRange(range = {}) {
    const to = parseTime(range.to, new Date());
    const from = parseTime(range.from, new Date(to.getTime() - 6 * 3600e3));
    return { from, to };
}

/** The payload as an object: the JSON plugin sends an object, but a JSON or SQL string is accepted too. */
export function parsePayload(payload) {
    if (payload === undefined || payload === null || payload === '') return {};
    if (typeof payload === 'object') return payload;
    const text = String(payload).trim();
    if (text.startsWith('{')) {
        try { return JSON.parse(text); } catch (_) { throw httpError('Payload is not valid JSON'); }
    }
    return { sql: text };
}

// ---------------------------------------------------------------------------
// Macros
// ---------------------------------------------------------------------------

function sqlTimestamp(date) {
    // Naive UTC literal, e.g. TIMESTAMP '2024-01-02 03:04:05.678'.
    return `TIMESTAMP '${date.toISOString().replace('T', ' ').replace('Z', '')}'`;
}

// Split a macro's argument list on top-level commas.
function splitArgs(text) {
    const args = [];
    let depth = 0, current = '', quote = null;
    for (const ch of text) {
        if (quote) { current += ch; if (ch === quote) quote = null; continue; }
        if (ch === '\'' || ch === '"') { quote = ch; current += ch; continue; }
        if (ch === '(') depth++;
        if (ch === ')') depth--;
        if (ch === ',' && depth === 0) { args.push(current.trim()); current = ''; continue; }
        current += ch;
    }
    if (current.trim() !== '') args.push(current.trim());
    return args;
}

// Find "$__name(" ... matching ")" occurrences and replace them.
function replaceMacroCalls(sql, name, fn) {
    const token = `$__${name}(`;
    let out = '';
    let i = 0;
    for (;;) {
        const start = sql.indexOf(token, i);
        if (start < 0) return out + sql.slice(i);
        let depth = 1, j = start + token.length, quote = null;
        for (; j < sql.length && depth > 0; j++) {
            const ch = sql[j];
            if (quote) { if (ch === quote) quote = null; continue; }
            if (ch === '\'' || ch === '"') quote = ch;
            else if (ch === '(') depth++;
            else if (ch === ')') depth--;
        }
        if (depth !== 0) throw httpError(`Unclosed macro $__${name}(`);
        out += sql.slice(i, start) + fn(splitArgs(sql.slice(start + token.length, j - 1)));
        i = j;
    }
}

function requireArgs(name, args, min, max = min) {
    if (args.length < min || args.length > max) {
        throw httpError(`$__${name}() expects ${min === max ? min : `${min}-${max}`} argument(s), got ${args.length}`);
    }
}

/**
 * Expand Grafana-style macros:
 *   $__timeFilter(col)           col BETWEEN <from> AND <to>
 *   $__timeFrom(), $__timeTo()   TIMESTAMP literals (UTC)
 *   $__unixEpochFilter(col)      col BETWEEN <from s> AND <to s>   (epoch-seconds column)
 *   $__unixEpochFrom(), $__unixEpochTo()
 *   $__timeGroup(col, interval)  time_bucket(INTERVAL ..., col); interval may be $__interval or "auto"
 *   $__timeGroupAlias(col, interval)   the same, AS "time"
 *   $__interval, $__interval_ms  the panel's interval
 * `ctx` is { from: Date, to: Date, intervalMs: number }.
 */
export function expandMacros(sql, ctx) {
    const intervalMs = Math.max(1, Math.round(ctx.intervalMs || 60000));
    const fromMs = ctx.from.getTime();
    const toMs = ctx.to.getTime();
    const bucket = (args, name) => {
        requireArgs(name, args, 1, 2);
        const raw = args[1] === undefined ? 'auto' : args[1].replace(/^['"]|['"]$/g, '');
        const ms = raw === 'auto' || raw === '$__interval' ? intervalMs : Math.max(1, Math.round(parseIntervalMs(raw)));
        return `time_bucket(INTERVAL '${ms} milliseconds', ${assertSafeMacroArg(args[0], 'column')})`;
    };

    let out = String(sql);
    out = replaceMacroCalls(out, 'timeGroupAlias', args => `${bucket(args, 'timeGroupAlias')} AS "time"`);
    out = replaceMacroCalls(out, 'timeGroup', args => bucket(args, 'timeGroup'));
    out = replaceMacroCalls(out, 'timeFilter', args => {
        requireArgs('timeFilter', args, 1);
        return `${assertSafeMacroArg(args[0], 'column')} BETWEEN ${sqlTimestamp(ctx.from)} AND ${sqlTimestamp(ctx.to)}`;
    });
    out = replaceMacroCalls(out, 'unixEpochFilter', args => {
        requireArgs('unixEpochFilter', args, 1);
        return `${assertSafeMacroArg(args[0], 'column')} BETWEEN ${Math.floor(fromMs / 1000)} AND ${Math.floor(toMs / 1000)}`;
    });
    out = replaceMacroCalls(out, 'timeFrom', args => { requireArgs('timeFrom', args, 0); return sqlTimestamp(ctx.from); });
    out = replaceMacroCalls(out, 'timeTo', args => { requireArgs('timeTo', args, 0); return sqlTimestamp(ctx.to); });
    out = replaceMacroCalls(out, 'unixEpochFrom', args => { requireArgs('unixEpochFrom', args, 0); return String(Math.floor(fromMs / 1000)); });
    out = replaceMacroCalls(out, 'unixEpochTo', args => { requireArgs('unixEpochTo', args, 0); return String(Math.floor(toMs / 1000)); });
    out = out.replace(/\$__interval_ms\b/g, String(intervalMs));
    out = out.replace(/\$__interval\b/g, `${intervalMs}ms`);
    const leftover = out.match(/\$__[A-Za-z_]+/);
    if (leftover) throw httpError(`Unknown macro ${leftover[0]}`);
    return out;
}

// ---------------------------------------------------------------------------
// Result shaping
// ---------------------------------------------------------------------------

const TIME_TYPE_RE = /^(TIMESTAMP|DATE)/i;
const NUMBER_TYPE_RE = /^(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|UHUGEINT|FLOAT|DOUBLE|DECIMAL|REAL)/i;

function columnKind(type) {
    if (TIME_TYPE_RE.test(type || '')) return 'time';
    if (NUMBER_TYPE_RE.test(type || '')) return 'number';
    return 'string';
}

/** A DuckDB value as a JSON-friendly scalar: timestamps/dates to epoch ms, decimals/bigints to numbers. */
export function normalizeValue(v) {
    if (v === null || v === undefined) return null;
    if (typeof v === 'bigint') return Number(v);
    if (typeof v !== 'object') return v;
    if (Array.isArray(v)) return v.map(normalizeValue);
    if (Array.isArray(v.items)) return v.items.map(normalizeValue);  // LIST / ARRAY
    if ('micros' in v) return Number(v.micros) / 1000;              // TIMESTAMP / TIMESTAMPTZ
    if ('millis' in v) return Number(v.millis);                     // TIMESTAMP_MS
    if ('seconds' in v) return Number(v.seconds) * 1000;            // TIMESTAMP_S
    if ('nanos' in v) return Number(v.nanos) / 1e6;                 // TIMESTAMP_NS
    if ('days' in v && Object.keys(v).length === 1) return Number(v.days) * 86400000; // DATE
    if ('scale' in v && 'value' in v) return Number(v.value) / 10 ** v.scale;        // DECIMAL
    if (typeof v.toString === 'function' && v.toString !== Object.prototype.toString) return v.toString();
    return JSON.stringify(v);
}

// Epoch milliseconds from a time-column value. TIMESTAMP/DATE values convert
// exactly; plain numbers below 1e11 are taken as epoch seconds, others as ms.
function toEpochMs(v) {
    const n = normalizeValue(v);
    const isDuckTime = v !== null && typeof v === 'object';
    if (typeof n === 'number') return !isDuckTime && Math.abs(n) < 1e11 ? n * 1000 : n;
    if (typeof n === 'string') {
        const t = Date.parse(/[zZ]|[+-]\d\d:?\d\d$/.test(n) ? n : `${n.replace(' ', 'T')}Z`);
        return Number.isNaN(t) ? null : t;
    }
    return null;
}

function findColumn(columns, wanted) {
    if (!wanted) return -1;
    const lower = String(wanted).toLowerCase();
    return columns.findIndex(c => c.toLowerCase() === lower);
}

/**
 * Rows to Grafana time series ([{target, datapoints: [[value, epochMs], ...]}]).
 * Time column: payload `timeColumn`, else one named "time", else the first
 * timestamp/date column. Optional series-name column: payload `metricColumn`,
 * else a text column named "metric". Every other numeric column is a value.
 */
export function toTimeSeries({ columns, columnTypes, rows }, opts = {}) {
    const kinds = columnTypes.map(columnKind);
    let timeIdx = findColumn(columns, opts.timeColumn);
    if (timeIdx < 0) timeIdx = findColumn(columns, 'time');
    if (timeIdx < 0) timeIdx = kinds.indexOf('time');
    if (timeIdx < 0) {
        throw httpError('A time series query needs a time column: name it "time" or return a TIMESTAMP/DATE column (or use the table format).');
    }
    let metricIdx = findColumn(columns, opts.metricColumn);
    if (metricIdx < 0) {
        const m = findColumn(columns, 'metric');
        if (m >= 0 && kinds[m] === 'string') metricIdx = m;
    }
    const valueIdxs = columns
        .map((_, i) => i)
        .filter(i => i !== timeIdx && i !== metricIdx && kinds[i] === 'number');
    if (valueIdxs.length === 0) throw httpError('A time series query needs at least one numeric value column.');

    const series = new Map();
    const add = (name, point) => {
        if (!series.has(name)) series.set(name, []);
        series.get(name).push(point);
    };
    for (const row of rows) {
        const t = toEpochMs(row[columns[timeIdx]]);
        if (t === null) continue;
        const metric = metricIdx >= 0 ? String(row[columns[metricIdx]] ?? '') : null;
        for (const i of valueIdxs) {
            const name = metric === null ? columns[i]
                : valueIdxs.length === 1 ? metric : `${metric} ${columns[i]}`;
            const value = normalizeValue(row[columns[i]]);
            add(name, [value === null ? null : Number(value), t]);
        }
    }
    return [...series.entries()].map(([target, datapoints]) => ({
        target,
        datapoints: datapoints.sort((a, b) => a[1] - b[1]),
    }));
}

/** Rows to a Grafana table ({type: 'table', columns: [{text, type}], rows: [[...]]}). */
export function toTable({ columns, columnTypes, rows }) {
    const kinds = columnTypes.map(columnKind);
    return {
        type: 'table',
        columns: columns.map((text, i) => ({ text, type: kinds[i] })),
        rows: rows.map(row => columns.map((c, i) => (kinds[i] === 'time' ? toEpochMs(row[c]) : normalizeValue(row[c])))),
    };
}

/** SQL for a table target picked in the editor (no raw SQL). */
export function buildTableSql(table, payload, { maxDataPoints } = {}) {
    const from = quoteIdent(table, 'table');
    const timeColumn = payload.timeColumn ? quoteIdent(payload.timeColumn) : null;
    const metricColumn = payload.metricColumn ? quoteIdent(payload.metricColumn) : null;
    const valueColumns = [].concat(payload.valueColumns ?? payload.valueColumn ?? [])
        .filter(Boolean).map(c => quoteIdent(c));
    const format = payload.format === 'table' ? 'table' : 'time_series';
    const limit = Math.max(1, Math.min(Number(payload.limit) || Number(maxDataPoints) || 1000, 1_000_000));

    if (format === 'time_series') {
        if (!timeColumn) throw httpError(`Pick a time column for table "${table}" (or switch the format to table).`);
        const agg = ['avg', 'sum', 'min', 'max', 'count'].includes(payload.aggregate) ? payload.aggregate : null;
        if (agg) {
            const values = valueColumns.length ? valueColumns : ['*'];
            const select = [`$__timeGroupAlias(${timeColumn}, $__interval)`];
            if (metricColumn) select.push(`${metricColumn}::VARCHAR AS "metric"`);
            for (const v of values) select.push(`${agg}(${v}) AS ${v === '*' ? '"count"' : v}`);
            const group = metricColumn ? '1, 2' : '1';
            return `SELECT ${select.join(', ')} FROM ${from} WHERE $__timeFilter(${timeColumn}) GROUP BY ${group} ORDER BY 1`;
        }
        const select = [`${timeColumn} AS "time"`];
        if (metricColumn) select.push(`${metricColumn}::VARCHAR AS "metric"`);
        select.push(...(valueColumns.length ? valueColumns : [`* EXCLUDE (${timeColumn}${metricColumn ? `, ${metricColumn}` : ''})`]));
        return `SELECT ${select.join(', ')} FROM ${from} WHERE $__timeFilter(${timeColumn}) ORDER BY 1 LIMIT ${limit}`;
    }
    const where = timeColumn ? ` WHERE $__timeFilter(${timeColumn})` : '';
    const order = timeColumn ? ` ORDER BY ${timeColumn} DESC` : '';
    const select = valueColumns.length
        ? [...(timeColumn ? [timeColumn] : []), ...(metricColumn ? [metricColumn] : []), ...valueColumns].join(', ')
        : '*';
    return `SELECT ${select} FROM ${from}${where}${order} LIMIT ${limit}`;
}

// ---------------------------------------------------------------------------
// Router
// ---------------------------------------------------------------------------

/**
 * deps:
 *   authenticate(key)        -> Promise<boolean>   is this a valid, active API key
 *   authorizeSql(sql, key)   -> Promise            throws a status-tagged Error unless the key may run it
 *   listTables(key)          -> Promise<string[]>  tables the key may read
 *   tableColumns(table, key) -> Promise<[{column_name, data_type}]>  (throws if not readable)
 *   runSql(sql, {maxRows, signal}) -> Promise<{columns, columnTypes, rows, truncated}>
 */
export function createGrafanaRouter(deps) {
    const router = express.Router();

    router.use(async (req, res, next) => {
        const key = extractApiKey(req.headers);
        if (!key) {
            return res.status(401).set('WWW-Authenticate', 'Basic realm="ichibi-lake"')
                .json({ error: 'Unauthorized: send the API key as x-api-key, a Bearer token, or the basic-auth password', message: 'Unauthorized: missing API key' });
        }
        try {
            if (!(await deps.authenticate(key))) {
                return res.status(401).json({ error: 'Unauthorized: invalid API key', message: 'Unauthorized: invalid API key' });
            }
        } catch (err) {
            return res.status(503).json({ error: err.message, message: err.message });
        }
        req.apiKey = key;
        next();
    });

    const handle = fn => async (req, res) => {
        const abort = new AbortController();
        res.on('close', () => { if (!res.writableFinished) abort.abort(); });
        try {
            res.json(await fn(req, abort.signal));
        } catch (err) {
            if (res.headersSent || res.destroyed) return;
            // Grafana shows `message`; `error` matches the rest of the API.
            res.status(err.statusCode || 500).json({ error: err.message, message: err.message });
        }
    };

    async function run(sql, req, signal, maxRows) {
        await deps.authorizeSql(sql, req.apiKey);
        return deps.runSql(sql, { maxRows, signal });
    }

    // Connection test.
    router.get('/', (req, res) => res.json({ status: 'ok', message: 'ichibi-lake Grafana connector is working' }));

    const formatOption = {
        label: 'Format', name: 'format', type: 'select', width: 20,
        options: [{ label: 'Time series', value: 'time_series' }, { label: 'Table', value: 'table' }],
    };

    router.post('/metrics', handle(async (req) => {
        const tables = await deps.listTables(req.apiKey);
        const sqlMetric = {
            label: 'Raw SQL', value: RAW_SQL_METRIC,
            payloads: [
                { label: 'SQL', name: 'sql', type: 'textarea', width: 80,
                  placeholder: 'SELECT $__timeGroupAlias(ts, $__interval), avg(value) AS value FROM my_table WHERE $__timeFilter(ts) GROUP BY 1 ORDER BY 1' },
                formatOption,
            ],
        };
        const tableMetrics = tables.map(t => ({
            label: t, value: t,
            payloads: [
                { label: 'Time column', name: 'timeColumn', type: 'select', width: 30 },
                { label: 'Value columns', name: 'valueColumns', type: 'multi-select', width: 40 },
                { label: 'Series by', name: 'metricColumn', type: 'select', width: 30 },
                { label: 'Aggregate', name: 'aggregate', type: 'select', width: 20,
                  options: [{ label: 'None (raw rows)', value: 'none' }, ...['avg', 'sum', 'min', 'max', 'count'].map(a => ({ label: a, value: a }))] },
                formatOption,
            ],
        }));
        const wanted = String(req.body?.metric || '').toLowerCase();
        const all = [sqlMetric, ...tableMetrics];
        return wanted ? all.filter(m => m.label.toLowerCase().includes(wanted) || m.value === req.body.metric) : all;
    }));

    router.post('/metric-payload-options', handle(async (req) => {
        const { metric, name } = req.body || {};
        if (!metric || metric === RAW_SQL_METRIC) return [];
        const columns = await deps.tableColumns(String(metric), req.apiKey);
        const pick = name === 'timeColumn' ? c => columnKind(c.data_type) === 'time' || /int|double|float|decimal/i.test(c.data_type)
            : name === 'valueColumns' ? c => columnKind(c.data_type) === 'number'
            : name === 'metricColumn' ? c => columnKind(c.data_type) === 'string'
            : () => true;
        return columns.filter(pick).map(c => ({ label: `${c.column_name} (${c.data_type})`, value: c.column_name }));
    }));

    async function runTarget(target, body, req, signal) {
        const payload = parsePayload(target.payload);
        const { from, to } = parseRange(body.range);
        const ctx = { from, to, intervalMs: Number(body.intervalMs) || parseIntervalMs(body.interval || '1m') };
        const metric = target.target ?? target.metric ?? '';
        let sql;
        if (payload.sql || metric === RAW_SQL_METRIC || !metric) {
            sql = payload.sql || (metric !== RAW_SQL_METRIC ? metric : '');
            if (!String(sql).trim()) throw httpError(`Query ${target.refId || ''}: enter SQL or pick a table`.replace(' :', ':'));
        } else {
            sql = buildTableSql(String(metric), payload, { maxDataPoints: body.maxDataPoints });
        }
        const expanded = expandMacros(sql, ctx);
        const result = await run(expanded, req, signal, deps.maxRows());
        const format = payload.format === 'table' || target.type === 'table' ? 'table' : 'time_series';
        if (format === 'table') return [{ ...toTable(result), refId: target.refId }];
        return toTimeSeries(result, payload).map(s => ({ ...s, refId: target.refId }));
    }

    router.post('/query', handle(async (req, signal) => {
        const body = req.body || {};
        const targets = (Array.isArray(body.targets) ? body.targets : []).filter(t => t && !t.hide);
        const results = await Promise.all(targets.map(t => runTarget(t, body, req, signal)));
        return results.flat();
    }));

    // Values for a dashboard variable: the first column (or __text/__value columns).
    async function variableValues(sql, body, req, signal) {
        const { from, to } = parseRange(body.range);
        const expanded = expandMacros(sql, { from, to, intervalMs: Number(body.intervalMs) || 60000 });
        const result = await run(expanded, req, signal, 10000);
        const textCol = findColumn(result.columns, '__text');
        const valueCol = findColumn(result.columns, '__value');
        return result.rows.map(row => {
            const value = normalizeValue(row[result.columns[valueCol >= 0 ? valueCol : 0]]);
            const text = normalizeValue(row[result.columns[textCol >= 0 ? textCol : 0]]);
            return { __text: String(text ?? ''), __value: String(value ?? '') };
        });
    }

    function looksLikeSql(text) {
        return /^\s*(SELECT|WITH|FROM|VALUES)\b/i.test(String(text || ''));
    }

    router.post('/variable', handle(async (req, signal) => {
        const body = req.body || {};
        const payload = parsePayload(body.payload?.target ?? body.payload);
        const sql = payload.sql || payload.target || payload.query;
        if (!sql) return (await deps.listTables(req.apiKey)).map(t => ({ __text: t, __value: t }));
        return variableValues(String(sql), body, req, signal);
    }));

    router.post('/tag-keys', (req, res) => res.json([]));
    router.post('/tag-values', (req, res) => res.json([]));

    // SimpleJSON: metric names for the editor, or values for a variable query.
    router.post('/search', handle(async (req, signal) => {
        const target = req.body?.target;
        if (looksLikeSql(target)) return (await variableValues(String(target), req.body, req, signal)).map(v => v.__text);
        const tables = await deps.listTables(req.apiKey);
        const wanted = String(target || '').toLowerCase();
        return tables.filter(t => !wanted || t.toLowerCase().includes(wanted));
    }));

    // SimpleJSON annotations: the query returns time (required), timeEnd, title, text, tags.
    router.post('/annotations', handle(async (req, signal) => {
        const body = req.body || {};
        const annotation = body.annotation || {};
        const sql = annotation.query;
        if (!sql) throw httpError('Annotation query is empty');
        const { from, to } = parseRange(body.range);
        const result = await run(expandMacros(sql, { from, to, intervalMs: 60000 }), req, signal, 10000);
        const col = name => findColumn(result.columns, name);
        const timeIdx = col('time') >= 0 ? col('time') : result.columnTypes.findIndex(t => columnKind(t) === 'time');
        if (timeIdx < 0) throw httpError('An annotation query needs a "time" column');
        const get = (row, name) => { const i = col(name); return i < 0 ? undefined : normalizeValue(row[result.columns[i]]); };
        return result.rows.map(row => {
            const time = toEpochMs(row[result.columns[timeIdx]]);
            const endIdx = col('timeEnd');
            const tags = get(row, 'tags');
            return {
                annotation,
                time,
                ...(endIdx >= 0 ? { timeEnd: toEpochMs(row[result.columns[endIdx]]), isRegion: true } : {}),
                title: get(row, 'title') ?? annotation.name ?? '',
                text: get(row, 'text') ?? '',
                tags: tags == null ? [] : Array.isArray(tags) ? tags.map(String) : String(tags).split(',').map(s => s.trim()).filter(Boolean),
            };
        });
    }));

    return router;
}
