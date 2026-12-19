/*
 * "Tables & Data" console section: table list, paged data grid with inline
 * editing, and schema viewing/editing. Loaded after app.js and uses its
 * helpers (h, api, icon, modal, toast, withBusy, field, pageHeader, ...).
 *
 * Routes:  #/tables                  table list
 *          #/tables/<name>           data grid
 *          #/tables/<name>/schema    schema editor
 */
'use strict';

(function () {
    const enc = encodeURIComponent;
    const OP_LABELS = {
        contains: 'contains', equals: 'equals', not_equals: 'does not equal', starts_with: 'starts with',
        gt: '>', gte: '≥', lt: '<', lte: '≤', is_null: 'is NULL', not_null: 'is not NULL',
    };
    const NO_VALUE_OPS = new Set(['is_null', 'not_null']);

    // Grid state survives switching between a table's Data and Schema tabs.
    const gridState = new Map();
    function stateFor(table) {
        if (!gridState.has(table)) gridState.set(table, { page: 1, pageSize: 50, sort: null, filters: [], search: '', selected: new Set() });
        return gridState.get(table);
    }

    let meta = { columnTypes: [], pageSizes: [25, 50, 100, 250, 500], filterOps: Object.keys(OP_LABELS) };

    registerView('tables', async (ctx) => {
        const [table, tab] = ctx.params;
        if (!table) return renderTableList(ctx);
        return renderTable(ctx, table, tab === 'schema' ? 'schema' : 'data');
    });

    // =========================================================================
    // Table list
    // =========================================================================

    async function renderTableList(ctx) {
        const res = await api('GET', '/data/tables');
        meta = { columnTypes: res.columnTypes, pageSizes: res.pageSizes, filterOps: res.filterOps };
        const filter = h('input', { type: 'text', placeholder: 'Filter tables…', class: 'toolbar-search' });
        const body = h('tbody');
        const draw = () => {
            const q = filter.value.trim().toLowerCase();
            const list = res.tables.filter(t => !q || t.name.toLowerCase().includes(q));
            body.replaceChildren(...(list.length ? list.map(t => h('tr', { class: 'clickable', onclick: () => ctx.navigate('tables', t.name) },
                h('td', {}, h('a', { href: `#/tables/${enc(t.name)}`, onclick: (e) => e.stopPropagation() }, t.name)),
                h('td', { class: 'num' }, t.countError || t.rows === null
                    ? h('span', { class: 'count-error' }, 'Count failed',
                        h('button', { class: 'btn small', type: 'button', title: 'Retry counting rows', onclick: (e) => { e.stopPropagation(); ctx.reload(); } }, 'Retry'))
                    : t.rows.toLocaleString()),
                h('td', { class: 'num' }, t.columns),
                h('td', { class: 'actions' },
                    h('a', { class: 'btn small', href: `#/tables/${enc(t.name)}`, onclick: (e) => e.stopPropagation() }, 'Browse'),
                    h('a', { class: 'btn small', href: `#/tables/${enc(t.name)}/schema`, onclick: (e) => e.stopPropagation() }, 'Schema'))))
                : [h('tr', {}, h('td', { colspan: 4, class: 'empty' }, res.tables.length ? 'No tables match.' : 'No tables yet. Upload data through the API or create a table.'))]));
        };
        filter.addEventListener('input', draw);
        draw();

        const create = h('button', { class: 'btn primary', type: 'button', disabled: !ctx.isAdmin, onclick: () => createTableDialog(ctx) }, icon('plus'), 'New table');
        const importBtn = h('button', { class: 'btn', type: 'button', disabled: !ctx.isAdmin, onclick: () => importDialog(ctx, { tables: res.tables.map(t => t.name) }) }, icon('upload'), 'Import');
        const exportBtn = h('button', { class: 'btn', type: 'button', disabled: !res.tables.length, onclick: () => exportTablesDialog(res.tables) }, icon('download'), 'Export');
        return [
            pageHeader('Tables & Data', 'Browse, edit and restructure DuckLake tables. System tables (prefixed "_") are managed on their own pages and hidden here.', exportBtn, importBtn, create),
            h('div', { class: 'card' },
                h('div', { class: 'card-header' }, h('h2', {}, `${res.tables.length} table(s)`), filter),
                h('div', { class: 'card-body flush table-wrap' },
                    h('table', {}, h('thead', {}, h('tr', {}, h('th', {}, 'Table'), h('th', { class: 'num' }, 'Rows'), h('th', { class: 'num' }, 'Columns'), h('th', {}, ''))), body))),
        ];
    }

    async function createTableDialog(ctx) {
        const name = h('input', { type: 'text', placeholder: 'e.g. sensor_readings' });
        const rows = h('div', { class: 'col-editor' });
        const addRow = (preset = {}) => {
            const n = h('input', { type: 'text', placeholder: 'column_name', value: preset.name || '' });
            const t = typeSelect(preset.type || 'VARCHAR');
            const nullable = h('input', { type: 'checkbox', checked: preset.nullable !== false });
            const def = h('input', { type: 'text', placeholder: 'default (optional)' });
            const remove = h('button', { class: 'btn small danger', type: 'button', title: 'Remove column', onclick: () => row.remove() }, '×');
            const row = h('div', { class: 'col-editor-row' }, n, t, h('label', { class: 'checkbox' }, nullable, 'nullable'), def, remove);
            row._read = () => ({ name: n.value.trim(), type: t.value, nullable: nullable.checked, default: def.value });
            rows.appendChild(row);
        };
        addRow({ name: 'id', type: 'VARCHAR' });
        addRow({ name: 'created', type: 'TIMESTAMP' });
        addRow({ name: 'updated', type: 'TIMESTAMP' });
        const more = h('button', { class: 'btn small', type: 'button', onclick: () => addRow() }, icon('plus'), 'Add column');
        const ok = await modal({
            title: 'New table',
            body: h('div', { class: 'row-gap' },
                field('Table name', name, 'Letters, digits and underscores; must not start with "_".'),
                h('div', {}, h('label', { class: 'label' }, 'Columns'), rows, more),
                h('div', { class: 'help' }, 'created/updated TIMESTAMP columns are filled automatically by the ingestion API and by rows added here.')),
            actions: [{ label: 'Cancel', value: false }, { label: 'Create table', value: true, primary: true }],
            wide: true,
        });
        if (!ok) return;
        const columns = [...rows.children].map(r => r._read()).filter(c => c.name);
        await withBusy(null, async () => {
            await api('POST', '/data/tables', { name: name.value.trim(), columns });
            toast(`Table ${name.value.trim()} created`, 'success');
            ctx.navigate('tables', name.value.trim(), 'schema');
        });
    }

    function typeSelect(selected, options) {
        const opts = options || meta.columnTypes;
        const list = opts.includes(selected) ? opts : [selected, ...opts];
        return h('select', {}, list.map(t => h('option', { value: t, selected: t === selected }, t)));
    }

    // =========================================================================
    // Single table: header + tabs
    // =========================================================================

    async function renderTable(ctx, table, tab) {
        const schema = await api('GET', `/data/tables/${enc(table)}/schema`);
        if (schema.columnTypes) meta.columnTypes = schema.columnTypes;

        const actions = [
            h('button', { class: 'btn', type: 'button', onclick: () => exportDialog(table, schema) }, icon('download'), 'Export'),
        ];
        if (ctx.isAdmin) {
            actions.push(h('button', { class: 'btn', type: 'button', onclick: () => importDialog(ctx, { table }) }, icon('upload'), 'Import'));
            actions.push(h('button', { class: 'btn', type: 'button', onclick: () => renameTableDialog(ctx, table, schema) }, icon('edit'), 'Rename'));
            actions.push(h('button', { class: 'btn danger', type: 'button', onclick: () => dropTableDialog(ctx, table, schema) }, icon('trash'), 'Drop'));
        }
        const header = pageHeader(table, `${schema.rows.toLocaleString()} row(s) · ${schema.columns.length} column(s)`, ...actions);
        header.querySelector('.page-title').prepend(h('div', { class: 'crumbs' }, h('a', { href: '#/tables' }, 'Tables'), ' / '));

        const tabs = h('div', { class: 'tabs', role: 'tablist' },
            h('a', { href: `#/tables/${enc(table)}`, class: tab === 'data' ? 'active' : '', role: 'tab' }, 'Data'),
            h('a', { href: `#/tables/${enc(table)}/schema`, class: tab === 'schema' ? 'active' : '', role: 'tab' }, 'Schema'));

        const graphWarning = schema.graphs.length
            ? h('div', { class: 'callout' }, `Referenced by property graph(s): ${schema.graphs.join(', ')}. Renaming or dropping this table, or renaming or dropping its columns, is blocked until those graphs are removed.`)
            : null;

        const content = tab === 'schema' ? renderSchema(ctx, table, schema) : await renderGrid(ctx, table, schema);
        return [header, tabs, graphWarning, content];
    }

    async function renameTableDialog(ctx, table) {
        const input = h('input', { type: 'text', value: table });
        const ok = await modal({
            title: `Rename ${table}`,
            body: h('div', { class: 'row-gap' }, field('New name', input),
                h('div', { class: 'callout' }, 'API clients using the old name will get "table not found". Table ACLs, RBAC table permissions and retention rules move to the new name.')),
            actions: [{ label: 'Cancel', value: false }, { label: 'Rename', value: true, primary: true }],
        });
        if (!ok || input.value.trim() === table) return;
        await withBusy(null, async () => {
            const res = await api('PATCH', `/data/tables/${enc(table)}`, { newName: input.value.trim() });
            gridState.delete(table);
            toast(`Renamed to ${res.table}`, 'success');
            ctx.navigate('tables', res.table);
        });
    }

    async function dropTableDialog(ctx, table, schema) {
        const input = h('input', { type: 'text', autocomplete: 'off', placeholder: table });
        const ok = await modal({
            title: `Drop ${table}?`,
            body: h('div', { class: 'row-gap' },
                h('div', { class: 'callout error' }, `This permanently deletes the table and all ${schema.rows.toLocaleString()} row(s). It cannot be undone.`),
                field(`Type ${table} to confirm`, input)),
            actions: [{ label: 'Cancel', value: false }, { label: 'Drop table', value: true, danger: true }],
        });
        if (!ok) return;
        if (input.value !== table) return toast('The name did not match; nothing was dropped.', 'error');
        await withBusy(null, async () => {
            await api('DELETE', `/data/tables/${enc(table)}`, { confirm: input.value });
            gridState.delete(table);
            toast(`Dropped ${table}`, 'success');
            ctx.navigate('tables');
        });
    }

    // =========================================================================
    // Data grid
    // =========================================================================

    async function renderGrid(ctx, table, schema) {
        const st = stateFor(table);
        const colInfo = new Map(schema.columns.map(c => [c.name, c]));
        const wrap = h('div', { class: 'card grid-card' });
        let current = null;   // last response from /rows/query
        let loadGen = 0;
        let loadAbort = null;
        ctx.onLeave?.(() => { loadGen += 1; loadAbort?.abort(); });

        // --- Toolbar ---------------------------------------------------------
        const search = h('input', { type: 'text', class: 'toolbar-search', placeholder: 'Search all columns…', value: st.search });
        let searchTimer = null;
        search.addEventListener('input', () => {
            clearTimeout(searchTimer);
            searchTimer = setTimeout(() => { st.search = search.value; st.page = 1; load(); }, 300);
        });

        const filterCol = h('select', {}, schema.columns.map(c => h('option', { value: c.name }, c.name)));
        const filterOp = h('select', {}, meta.filterOps.map(op => h('option', { value: op }, OP_LABELS[op] || op)));
        const filterVal = h('input', { type: 'text', placeholder: 'value' });
        filterOp.addEventListener('change', () => { filterVal.disabled = NO_VALUE_OPS.has(filterOp.value); });
        const addFilter = h('button', { class: 'btn small', type: 'submit' }, icon('filter'), 'Add filter');
        const filterForm = h('form', { class: 'filter-form', onsubmit: (e) => {
            e.preventDefault();
            st.filters.push({ column: filterCol.value, op: filterOp.value, value: NO_VALUE_OPS.has(filterOp.value) ? '' : filterVal.value });
            filterVal.value = '';
            st.page = 1;
            load();
        } }, filterCol, filterOp, filterVal, addFilter);
        const chips = h('div', { class: 'chips' });

        const refresh = h('button', { class: 'btn small', type: 'button', title: 'Reload', onclick: () => load() }, icon('refresh'));
        const addRow = h('button', { class: 'btn small primary', type: 'button', disabled: !ctx.isAdmin, onclick: () => insertRowDialog(table, schema, load) }, icon('plus'), 'Add row');
        const delSel = h('button', { class: 'btn small danger', type: 'button', disabled: true }, icon('trash'), 'Delete selected');
        delSel.addEventListener('click', async () => {
            const ids = [...st.selected];
            if (!ids.length) return;
            if (!(await confirmDialog('Delete rows', `Delete ${ids.length} selected row(s) from ${table}? This cannot be undone.`, { confirmLabel: 'Delete', danger: true }))) return;
            await withBusy(delSel, async () => {
                const res = await api('POST', `/data/tables/${enc(table)}/rows/delete`, { rowids: ids });
                st.selected.clear();
                toast(`Deleted ${res.deleted} row(s)`, 'success');
                load();
            });
        });

        const toolbar = h('div', { class: 'grid-toolbar' },
            h('div', { class: 'grid-toolbar-row' }, search, h('div', { class: 'spacer' }), refresh, ctx.isAdmin ? delSel : null, ctx.isAdmin ? addRow : null),
            h('div', { class: 'grid-toolbar-row' }, filterForm),
            chips);

        // --- Grid + pager ----------------------------------------------------
        const gridWrap = h('div', { class: 'grid-wrap' });
        const pager = h('div', { class: 'pager' });
        wrap.append(toolbar, gridWrap, pager);

        function drawChips() {
            chips.replaceChildren(...st.filters.map((f, i) => h('span', { class: 'chip' },
                `${f.column} ${OP_LABELS[f.op] || f.op}${NO_VALUE_OPS.has(f.op) ? '' : ` "${f.value}"`}`,
                h('button', { type: 'button', title: 'Remove filter', 'aria-label': 'Remove filter', onclick: () => { st.filters.splice(i, 1); st.page = 1; load(); } }, '×'))));
            if (st.filters.length > 1) chips.appendChild(h('button', { class: 'btn small', type: 'button', onclick: () => { st.filters = []; st.page = 1; load(); } }, 'Clear filters'));
        }

        function updateSelectionUi() {
            delSel.disabled = st.selected.size === 0;
            delSel.lastChild.textContent = st.selected.size ? `Delete selected (${st.selected.size})` : 'Delete selected';
        }

        async function load() {
            const gen = ++loadGen;
            loadAbort?.abort();
            loadAbort = new AbortController();
            drawChips();
            gridWrap.classList.add('loading');
            try {
                const result = await api('POST', `/data/tables/${enc(table)}/rows/query`, {
                    page: st.page, pageSize: st.pageSize, sort: st.sort, filters: st.filters, search: st.search,
                }, { signal: loadAbort.signal });
                if (gen !== loadGen) return;
                current = result;
                st.page = current.page;
                // Drop selections that are no longer visible.
                const visible = new Set(current.rows.map(r => r.rowid));
                for (const id of st.selected) if (!visible.has(id)) st.selected.delete(id);
                drawGrid();
                drawPager();
            } catch (err) {
                if (err?.name === 'AbortError' || gen !== loadGen) return;
                gridWrap.replaceChildren(h('div', { class: 'callout error' }, err.message,
                    h('div', { class: 'action-row retry-row' },
                        h('button', { class: 'btn small', type: 'button', onclick: () => load() }, 'Retry'))));
            } finally {
                if (gen === loadGen) {
                    gridWrap.classList.remove('loading');
                    updateSelectionUi();
                }
            }
        }

        function drawGrid() {
            const cols = current.columns;
            const allBox = h('input', { type: 'checkbox', 'aria-label': 'Select all rows on this page',
                checked: current.rows.length > 0 && current.rows.every(r => st.selected.has(r.rowid)) });
            allBox.addEventListener('change', () => {
                for (const r of current.rows) allBox.checked ? st.selected.add(r.rowid) : st.selected.delete(r.rowid);
                drawGrid(); updateSelectionUi();
            });
            const head = h('tr', {},
                ctx.isAdmin ? h('th', { class: 'sel' }, allBox) : null,
                h('th', { class: 'rownum' }, '#'),
                cols.map(c => {
                    const sorted = st.sort && st.sort.column === c.name ? st.sort.dir : null;
                    return h('th', { class: `sortable ${sorted ? 'sorted' : ''}`, title: `Sort by ${c.name}`, onclick: () => {
                        st.sort = !sorted ? { column: c.name, dir: 'asc' } : sorted === 'asc' ? { column: c.name, dir: 'desc' } : null;
                        st.page = 1; load();
                    } },
                    h('div', { class: 'th-name' }, c.name, sorted ? h('span', { class: 'sort-ind' }, sorted === 'asc' ? ' ▲' : ' ▼') : null),
                    h('div', { class: 'th-type' }, c.type));
                }));

            const offset = (current.page - 1) * current.pageSize;
            const body = current.rows.map((row, ri) => {
                const box = h('input', { type: 'checkbox', checked: st.selected.has(row.rowid), 'aria-label': `Select row ${offset + ri + 1}` });
                box.addEventListener('change', () => { box.checked ? st.selected.add(row.rowid) : st.selected.delete(row.rowid); updateSelectionUi(); });
                return h('tr', { class: st.selected.has(row.rowid) ? 'selected' : '' },
                    ctx.isAdmin ? h('td', { class: 'sel' }, box) : null,
                    h('td', { class: 'rownum' }, offset + ri + 1),
                    cols.map((c, ci) => dataCell(row, c, ci)));
            });

            gridWrap.replaceChildren(current.rows.length
                ? h('table', { class: 'grid' }, h('thead', {}, head), h('tbody', {}, body))
                : h('div', { class: 'empty' }, current.total === 0 && !st.filters.length && !st.search ? 'This table is empty.' : 'No rows match the current search and filters.'));
        }

        function cellContent(value, truncated) {
            if (value === null) return h('span', { class: 'null' }, 'NULL');
            return truncated ? [value, h('span', { class: 'muted' }, '…')] : value;
        }

        // Show dates and timestamps in the browser's locale/time zone; the
        // stored text is kept in row.values for editing and the cell title.
        function shownValue(value, col) {
            return value === null ? null : displayValue(value, col.type);
        }

        function dataCell(row, col, ci) {
            const value = row.values[ci];
            const truncated = row.truncated.includes(ci);
            const editable = ctx.isAdmin && col.editable && !truncated;
            const td = h('td', {
                class: `cell ${editable ? 'editable' : ''}`,
                title: truncated ? 'Value truncated for display; too long to edit here.' : (value === null ? 'NULL' : value),
                tabindex: editable ? '0' : undefined,
            }, cellContent(shownValue(value, col), truncated));
            if (editable) {
                const start = () => startEdit(td, row, col, ci);
                td.addEventListener('dblclick', start);
                td.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === 'F2') { e.preventDefault(); start(); } });
            }
            return td;
        }

        function startEdit(td, row, col, ci) {
            if (td.classList.contains('editing')) return;
            const original = row.values[ci];
            const info = colInfo.get(col.name);
            const isBool = /^BOOLEAN$/i.test(col.type);
            let input;
            if (isBool) {
                input = h('select', {},
                    h('option', { value: 'true', selected: original === 'true' }, 'true'),
                    h('option', { value: 'false', selected: original === 'false' }, 'false'),
                    info?.nullable !== false ? h('option', { value: '__NULL__', selected: original === null }, 'NULL') : null);
            } else {
                input = h('input', { type: 'text', value: original ?? '', placeholder: original === null ? 'NULL' : '' });
            }
            const nullBtn = !isBool && info?.nullable !== false
                ? h('button', { class: 'btn small', type: 'button', title: 'Set to NULL', onmousedown: (e) => e.preventDefault(), onclick: () => save({ setNull: true }) }, 'NULL')
                : null;
            td.classList.add('editing');
            td.replaceChildren(h('div', { class: 'cell-editor' }, input, nullBtn));
            input.focus();
            if (input.select) input.select();

            let done = false;
            const cancel = () => {
                if (done) return; done = true;
                td.classList.remove('editing');
                td.replaceChildren(cellContent(shownValue(row.values[ci], col), false));
                td.focus();
            };
            async function save({ setNull = false, next = false } = {}) {
                if (done) return;
                let isNull = setNull;
                let value = input.value;
                if (isBool && value === '__NULL__') isNull = true;
                if (!isNull && value === (original ?? '') && original !== null) { cancel(); if (next) focusNext(td); return; }
                done = true;
                input.disabled = true;
                try {
                    const res = await api('PATCH', `/data/tables/${enc(table)}/rows/${row.rowid}`, { column: col.name, value, isNull, original });
                    row.values[ci] = res.value;
                    td.classList.remove('editing');
                    td.replaceChildren(cellContent(shownValue(res.value, col), false));
                    td.title = res.value === null ? 'NULL' : res.value;
                    td.classList.add('saved');
                    setTimeout(() => td.classList.remove('saved'), 1200);
                    if (next) focusNext(td); else td.focus();
                } catch (err) {
                    done = false;
                    input.disabled = false;
                    input.focus();
                    toast(err.message, 'error');
                    if (err.status === 409) {
                        const reload = await confirmDialog('Row changed', `${err.message}`, { confirmLabel: 'Reload page' });
                        if (reload) load();
                    }
                }
            }
            input.addEventListener('keydown', (e) => {
                if (e.key === 'Enter') { e.preventDefault(); save(); }
                else if (e.key === 'Escape') { e.preventDefault(); cancel(); }
                else if (e.key === 'Tab') { e.preventDefault(); save({ next: true }); }
            });
            input.addEventListener('blur', () => { setTimeout(() => { if (!done && document.activeElement !== input) save(); }, 0); });
            if (isBool) input.addEventListener('change', () => save());
        }

        function focusNext(td) {
            let n = td.nextElementSibling;
            while (n && !n.classList.contains('editable')) n = n.nextElementSibling;
            if (n) { n.focus(); n.dispatchEvent(new MouseEvent('dblclick')); }
        }

        function drawPager() {
            const { total, page, pages, pageSize } = current;
            const from = total === 0 ? 0 : (page - 1) * pageSize + 1;
            const to = Math.min(total, page * pageSize);
            const go = (p) => { st.page = p; load(); };
            const pageInput = h('input', { type: 'number', min: 1, max: pages, value: page, class: 'page-input', 'aria-label': 'Page' });
            pageInput.addEventListener('change', () => go(Math.min(pages, Math.max(1, parseInt(pageInput.value, 10) || 1))));
            const sizeSel = h('select', { 'aria-label': 'Rows per page' }, meta.pageSizes.map(n => h('option', { value: n, selected: n === pageSize }, `${n} / page`)));
            sizeSel.addEventListener('change', () => { st.pageSize = Number(sizeSel.value); st.page = 1; load(); });
            const btn = (label, p, disabled, title) => h('button', { class: 'btn small', type: 'button', disabled, title, onclick: () => go(p) }, label);
            pager.replaceChildren(
                h('div', { class: 'muted' }, total === 0 ? '0 rows' : `${from.toLocaleString()}–${to.toLocaleString()} of ${total.toLocaleString()}`),
                h('div', { class: 'spacer' }),
                sizeSel,
                btn('«', 1, page <= 1, 'First page'),
                btn('‹', page - 1, page <= 1, 'Previous page'),
                h('span', { class: 'page-of' }, 'Page ', pageInput, ` of ${pages.toLocaleString()}`),
                btn('›', page + 1, page >= pages, 'Next page'),
                btn('»', pages, page >= pages, 'Last page'));
        }

        await load();
        return [ctx.isAdmin ? null : h('div', { class: 'callout info' }, 'You have read-only access.'), wrap,
            ctx.isAdmin ? h('div', { class: 'muted hint-line' }, 'Double-click a cell (or press Enter) to edit. Enter saves, Tab saves and moves right, Esc cancels.') : null];
    }

    async function insertRowDialog(table, schema, reload) {
        const inputs = new Map();
        const fields = schema.columns.map(c => {
            const auto = /^(created|updated)$/.test(c.name) && /^TIMESTAMP/i.test(c.type);
            let input;
            if (!c.editable) {
                input = h('input', { type: 'text', disabled: true, placeholder: `${c.type}: not settable here` });
            } else if (/^BOOLEAN$/i.test(c.type)) {
                input = h('select', {}, h('option', { value: '' }, '(NULL / default)'), h('option', { value: 'true' }, 'true'), h('option', { value: 'false' }, 'false'));
            } else {
                input = h('input', { type: 'text', placeholder: auto ? 'now (automatic)' : (c.default !== null ? `default: ${c.default}` : 'NULL') });
            }
            if (c.editable) inputs.set(c.name, input);
            return field(`${c.name}`, input, `${c.type}${c.nullable ? '' : ' · required'}`);
        });
        const ok = await modal({
            title: `Add row to ${table}`,
            body: h('div', { class: 'row-gap form-scroll' }, h('div', { class: 'help' }, 'Leave a field empty for NULL or the column default.'), fields),
            actions: [{ label: 'Cancel', value: false }, { label: 'Add row', value: true, primary: true }],
            wide: true,
        });
        if (!ok) return;
        const values = {};
        for (const [name, input] of inputs) if (input.value !== '') values[name] = { value: input.value };
        await withBusy(null, async () => {
            await api('POST', `/data/tables/${enc(table)}/rows`, { values });
            toast('Row added', 'success');
            reload();
        });
    }

    // =========================================================================
    // Schema editor
    // =========================================================================

    function renderSchema(ctx, table, schema) {
        const keys = schema.keys || [];
        const rows = schema.columns.map((c, i) => h('tr', {},
            h('td', { class: 'rownum' }, i + 1),
            h('td', { class: 'mono' }, c.name, keys.includes(c.name) ? h('span', { class: 'badge env', style: 'margin-left:8px', title: 'Key column (upsert / dedupe ingestion)' }, keys.length > 1 ? `key ${keys.indexOf(c.name) + 1}` : 'key') : null),
            h('td', { class: 'mono' }, c.type),
            h('td', {}, c.nullable ? h('span', { class: 'muted' }, 'nullable') : h('span', { class: 'badge' }, 'NOT NULL')),
            h('td', { class: 'mono' }, c.default === null ? h('span', { class: 'muted' }, '—') : c.default),
            h('td', {}, c.editable ? h('span', { class: 'muted' }, 'yes') : h('span', { class: 'muted', title: 'Complex and binary types are shown read-only in the grid' }, 'read-only')),
            h('td', { class: 'actions' },
                h('button', { class: 'btn small', type: 'button', disabled: !ctx.isAdmin, onclick: () => editColumnDialog(ctx, table, c) }, 'Edit'),
                h('button', { class: 'btn small danger', type: 'button', disabled: !ctx.isAdmin || schema.columns.length === 1 || keys.includes(c.name), title: keys.includes(c.name) ? 'Key columns cannot be dropped; change the keys first' : '', onclick: () => dropColumnDialog(ctx, table, c) }, 'Drop'))));

        const add = h('button', { class: 'btn primary small', type: 'button', disabled: !ctx.isAdmin, onclick: () => addColumnDialog(ctx, table) }, icon('plus'), 'Add column');
        const editKeys = h('button', { class: 'btn small', type: 'button', disabled: !ctx.isAdmin, onclick: () => keysDialog(ctx, table, schema) }, icon('edit'), 'Edit keys');
        return h('div', {},
            h('div', { class: 'card' },
                h('div', { class: 'card-header' }, h('h2', {}, 'Columns'), add),
                h('div', { class: 'card-body flush table-wrap' },
                    h('table', {}, h('thead', {}, h('tr', {}, h('th', { class: 'rownum' }, '#'), h('th', {}, 'Name'), h('th', {}, 'Type'), h('th', {}, 'Null'), h('th', {}, 'Default'), h('th', {}, 'Inline edit'), h('th', {}, ''))),
                        h('tbody', {}, rows))),
                h('div', { class: 'card-body' }, h('div', { class: 'help' },
                    'Type changes: widening changes (e.g. INTEGER → BIGINT, FLOAT → DOUBLE) apply in place. Any other change converts the column\'s values in one transaction and moves the column to the end of the table.'))),
            h('div', { class: 'card' },
                h('div', { class: 'card-header' }, h('h2', {}, 'Key columns'), editKeys),
                h('div', { class: 'card-body' },
                    h('p', {}, keys.length
                        ? h('span', {}, 'Keyed on ', h('strong', { class: 'mono' }, `(${keys.join(', ')})`), '.')
                        : h('span', { class: 'muted' }, 'No key columns declared.')),
                    h('div', { class: 'help' },
                        'Key columns identify a row for key-based ingestion: POST /upload/', table, '?mode=upsert replaces rows whose key matches and inserts the rest; ',
                        'mode=dedupe only inserts rows whose key does not exist yet. DuckLake does not enforce keys: appends, Add row and imports can still add a duplicate key.'))));
    }

    async function keysDialog(ctx, table, schema) {
        const current = schema.keys || [];
        // Selection order is the key order.
        const order = [...current];
        const summary = h('div', { class: 'help' });
        const sync = () => { summary.textContent = order.length ? `Key: (${order.join(', ')})` : 'No key columns: upsert and dedupe ingestion are disabled for this table.'; };
        const boxes = schema.columns.map(c => {
            const keyable = !/^(BLOB|STRUCT|MAP|UNION|JSON)|\[/.test(c.type);
            const box = h('input', { type: 'checkbox', checked: current.includes(c.name), disabled: !keyable });
            box.addEventListener('change', () => {
                const i = order.indexOf(c.name);
                if (box.checked && i < 0) order.push(c.name);
                if (!box.checked && i >= 0) order.splice(i, 1);
                sync();
            });
            return h('div', {}, h('label', { class: 'checkbox', title: keyable ? '' : 'Nested, JSON and BLOB columns cannot be keys' }, box, h('span', { class: 'mono' }, c.name), h('span', { class: 'muted' }, c.type)));
        });
        sync();
        const ok = await modal({
            title: `Key columns of ${table}`,
            body: h('div', {}, h('div', { class: 'help' }, 'Tick the column(s) that identify a row. For a composite key, the order you tick them in is the key order.'), ...boxes, summary),
            actions: [{ label: 'Cancel', value: false }, { label: 'Save keys', value: true, primary: true }],
        });
        if (!ok) return;
        await withBusy(null, async () => {
            const res = await api('PUT', `/data/tables/${enc(table)}/keys`, { keys: order });
            toast(res.keys.length ? `Keyed on (${res.keys.join(', ')})` : 'Key columns cleared', 'success');
            if (res.duplicateKeys) toast(`${res.duplicateKeys.toLocaleString()} key value(s) already occur more than once. Upserts replace all rows with a matching key.`);
            ctx.reload();
        });
    }

    async function addColumnDialog(ctx, table) {
        const name = h('input', { type: 'text', placeholder: 'column_name' });
        const type = typeSelect('VARCHAR');
        const nullable = h('input', { type: 'checkbox', checked: true });
        const def = h('input', { type: 'text', placeholder: 'optional' });
        const ok = await modal({
            title: `Add column to ${table}`,
            body: h('div', {}, field('Name', name), field('Type', type), field('Default value', def, 'Existing rows get this value (or NULL when empty).'),
                h('label', { class: 'checkbox' }, nullable, 'Allow NULL')),
            actions: [{ label: 'Cancel', value: false }, { label: 'Add column', value: true, primary: true }],
        });
        if (!ok) return;
        await withBusy(null, async () => {
            await api('POST', `/data/tables/${enc(table)}/columns`, { name: name.value.trim(), type: type.value, nullable: nullable.checked, default: def.value });
            toast(`Column ${name.value.trim()} added`, 'success');
            ctx.reload();
        });
    }

    async function editColumnDialog(ctx, table, col) {
        const name = h('input', { type: 'text', value: col.name });

        // Every type is selectable: widenings apply in place, anything else is
        // converted by rewriting the column (see the note shown below).
        const types = [col.type, ...meta.columnTypes.filter(t => t !== col.type)];
        const label = (t) => t === col.type ? `${t} (current)` : col.widenTo.includes(t) ? `${t} (in place)` : `${t} (convert)`;
        const type = h('select', {}, types.map(t => h('option', { value: t, selected: t === col.type }, label(t))));

        const nullable = h('input', { type: 'checkbox', checked: col.nullable });
        const def = h('input', { type: 'text', value: col.default ?? '', placeholder: 'none' });
        const lenient = h('input', { type: 'checkbox' });
        const previewOut = h('div', { class: 'muted' });
        const checkBtn = h('button', { class: 'btn small', type: 'button' }, 'Check values');
        checkBtn.addEventListener('click', () => withBusy(checkBtn, async () => {
            const r = await api('POST', `/data/tables/${enc(table)}/columns/${enc(col.name)}/type-preview`, { type: type.value });
            previewOut.className = r.invalid ? 'callout error' : 'callout info';
            previewOut.textContent = r.invalid
                ? `${r.invalid.toLocaleString()} of ${r.nonNull.toLocaleString()} value(s) cannot be converted to ${r.to}, e.g. ${r.samples.map(v => JSON.stringify(v)).join(', ')}.`
                : `All ${r.nonNull.toLocaleString()} non-NULL value(s) convert to ${r.to}.`;
        }));
        const convertPanel = h('div', { class: 'callout convert-panel' },
            h('div', {}, h('strong', {}, 'This rewrites the column. '),
                'Values are converted in one transaction, so nothing changes if it fails. The column moves to the end of the table and its default is removed; NOT NULL is kept. API clients that rely on the old type may break.'),
            h('div', { class: 'convert-actions' }, checkBtn, h('label', { class: 'checkbox' }, lenient, 'Set values that cannot be converted to NULL')),
            previewOut);
        const typeHelp = h('div', { class: 'help' });
        const syncType = () => {
            const t = type.value;
            const converting = t !== col.type && !col.widenTo.includes(t);
            convertPanel.hidden = !converting;
            previewOut.textContent = ''; previewOut.className = 'muted';
            typeHelp.textContent = t === col.type ? '' : converting ? '' : 'Widening change: applied in place, data and position unchanged.';
        };
        type.addEventListener('change', syncType);
        syncType();

        const ok = await modal({
            title: `Edit column ${col.name}`,
            body: h('div', {},
                field('Name', name, 'Renaming breaks API clients and queries that use the old name.'),
                h('div', { class: 'field' }, h('label', {}, 'Type', type), typeHelp),
                convertPanel,
                field('Default value', def, 'Leave empty to remove the default.'),
                h('label', { class: 'checkbox' }, nullable, 'Allow NULL')),
            actions: [{ label: 'Cancel', value: false }, { label: 'Save changes', value: true, primary: true }],
            wide: true,
        });
        if (!ok) return;
        const changes = {};
        if (name.value.trim() !== col.name) changes.newName = name.value.trim();
        if (type.value !== col.type) {
            changes.type = type.value;
            if (lenient.checked) changes.onInvalid = 'null';
        }
        if (nullable.checked !== col.nullable) changes.nullable = nullable.checked;
        if (def.value !== (col.default ?? '')) changes.default = def.value === '' ? null : def.value;
        if (!Object.keys(changes).length) return;
        await withBusy(null, async () => {
            const res = await api('PATCH', `/data/tables/${enc(table)}/columns/${enc(col.name)}`, changes);
            toast(res.applied.length ? `Updated: ${res.applied.join(', ')}` : 'No changes', 'success');
            ctx.reload();
        });
    }

    async function dropColumnDialog(ctx, table, col) {
        const ok = await confirmDialog(`Drop column ${col.name}?`,
            `This permanently deletes the "${col.name}" column and its data from ${table}. It cannot be undone.`, { confirmLabel: 'Drop column', danger: true });
        if (!ok) return;
        await withBusy(null, async () => {
            await api('DELETE', `/data/tables/${enc(table)}/columns/${enc(col.name)}`);
            toast(`Column ${col.name} dropped`, 'success');
            ctx.reload();
        });
    }
    // =========================================================================
    // Export / import
    // =========================================================================

    async function exportDialog(table, schema) {
        const st = stateFor(table);
        const filtered = st.filters.length > 0 || !!st.search;
        const format = h('select', {},
            h('option', { value: 'parquet' }, 'Parquet (typed, compressed)'),
            h('option', { value: 'csv' }, 'CSV'),
            h('option', { value: 'ndjson' }, 'NDJSON (one JSON object per line)'));
        const useView = h('input', { type: 'checkbox', checked: filtered });
        const limit = h('input', { type: 'number', min: 0, placeholder: 'all rows (up to the export cap)' });
        const ok = await modal({
            title: `Export ${table}`,
            body: h('div', { class: 'row-gap' },
                field('Format', format),
                h('label', { class: 'checkbox' }, useView,
                    filtered ? `Only rows matching the current filters/search (${st.filters.length} filter(s)${st.search ? ', search' : ''}) in the current sort order`
                        : 'Use the current sort order'),
                field('Row limit', limit, `Optional. Exports are capped by EXPORT_MAX_ROWS; a truncated export is flagged in the download's X-Export-Truncated header. ${schema.rows.toLocaleString()} row(s) in the table.`)),
            actions: [{ label: 'Cancel', value: false }, { label: 'Download', value: true, primary: true }],
        });
        if (!ok) return;
        const params = new URLSearchParams({ format: format.value });
        if (useView.checked) {
            if (st.filters.length) params.set('filters', JSON.stringify(st.filters));
            if (st.search) params.set('search', st.search);
            if (st.sort) params.set('sort', JSON.stringify(st.sort));
        }
        if (limit.value !== '') params.set('limit', limit.value);
        // A plain link streams the file straight to disk (no in-memory blob).
        const a = h('a', { href: `api/data/tables/${enc(table)}/export?${params}`, download: '' });
        document.body.appendChild(a);
        a.click();
        a.remove();
        toast('Export started; your browser will save the file.', 'success');
    }

    // Several tables as one ZIP (one file per table + manifest.json), read in a
    // single transaction so the tables are consistent with each other.
    async function exportTablesDialog(tables) {
        const selected = new Set(tables.map(t => t.name));
        const format = h('select', {},
            h('option', { value: 'parquet' }, 'Parquet (typed, compressed)'),
            h('option', { value: 'csv' }, 'CSV'),
            h('option', { value: 'ndjson' }, 'NDJSON (one JSON object per line)'));
        const filter = h('input', { type: 'text', placeholder: 'Filter tables…' });
        const list = h('div', { class: 'picker-list', role: 'group', 'aria-label': 'Tables to export' });
        const summary = h('span', { class: 'muted small' });
        const shownTables = () => {
            const q = filter.value.trim().toLowerCase();
            return tables.filter(t => !q || t.name.toLowerCase().includes(q));
        };
        const syncSummary = () => {
            const rows = tables.filter(t => selected.has(t.name)).reduce((n, t) => n + (t.rows || 0), 0);
            summary.textContent = `${selected.size} of ${tables.length} selected · ${rows.toLocaleString()} row(s)`;
        };
        const draw = () => {
            const shown = shownTables();
            list.replaceChildren(...(shown.length ? shown.map(t => {
                const box = h('input', { type: 'checkbox', checked: selected.has(t.name) });
                const row = h('label', { class: `picker-row ${selected.has(t.name) ? 'on' : ''}` }, box, h('span', { class: 'mono' }, t.name),
                    h('span', { class: 'muted small picker-cols' }, t.countError || t.rows === null ? 'count failed' : `${t.rows.toLocaleString()} row(s)`));
                box.addEventListener('change', () => {
                    if (box.checked) selected.add(t.name); else selected.delete(t.name);
                    row.classList.toggle('on', box.checked);
                    syncSummary();
                });
                return row;
            }) : [h('div', { class: 'muted small picker-empty' }, 'No tables match the filter.')]));
            syncSummary();
        };
        const setShown = (on) => { for (const t of shownTables()) on ? selected.add(t.name) : selected.delete(t.name); draw(); };
        filter.addEventListener('input', draw);
        draw();
        const picker = h('div', { class: 'table-picker' },
            h('div', { class: 'picker-head' }, filter,
                h('button', { class: 'btn small', type: 'button', onclick: () => setShown(true) }, 'Select all'),
                h('button', { class: 'btn small', type: 'button', onclick: () => setShown(false) }, 'Select none')),
            list);
        const ok = await modal({
            title: 'Export tables',
            body: h('div', { class: 'row-gap' },
                field('Format', format),
                h('div', {}, h('div', { class: 'label-row' }, h('label', { class: 'label' }, 'Tables'), summary), picker),
                h('div', { class: 'help' }, 'Downloads one ZIP file with a file per table and a manifest.json listing row counts. ' +
                    'All tables are read at the same point in time. Each table is capped by EXPORT_MAX_ROWS; the manifest flags any table that was truncated.')),
            actions: [{ label: 'Cancel', value: false }, { label: 'Download ZIP', value: true, primary: true }],
            wide: true,
        });
        if (!ok) return;
        if (!selected.size) return toast('Select at least one table to export.', 'error');
        const params = new URLSearchParams({ format: format.value });
        // Every table selected: let the server list them (keeps the URL short).
        if (selected.size < tables.length) params.set('tables', [...selected].join(','));
        if (params.toString().length > 6000) return toast('Too many tables selected for one link; select all tables or fewer.', 'error');
        // A plain link streams the archive straight to disk (no in-memory blob).
        const a = h('a', { href: `api/data/export?${params}`, download: '' });
        document.body.appendChild(a);
        a.click();
        a.remove();
        toast(`Export of ${selected.size} table(s) started; your browser will save the ZIP file.`, 'success');
    }

    function importUrl(file, opts) {
        const params = new URLSearchParams({ filename: file.name, table: opts.table, mode: opts.mode, addColumns: opts.addColumns ? '1' : '0' });
        if (opts.format) params.set('format', opts.format);
        if (opts.dryRun) params.set('dryRun', '1');
        return `api/data/import?${params}`;
    }

    async function uploadImport(file, opts) {
        // Large files take a while to upload and scan; keep a note up until done.
        const mb = file.size / 1048576;
        const note = h('div', { class: 'toast', role: 'status' },
            `${opts.dryRun ? 'Reading' : 'Importing'} ${file.name}${mb >= 1 ? ` (${mb.toFixed(1)} MB)` : ''}…`);
        document.getElementById('toasts').appendChild(note);
        try {
            const res = await fetch(importUrl(file, opts), {
                method: 'POST',
                credentials: 'same-origin',
                headers: { 'Content-Type': 'application/octet-stream', 'X-Console-Request': '1' },
                body: file,
            });
            let data = {};
            try { data = await res.json(); } catch { /* empty */ }
            if (!res.ok) throw new Error(data.error || `Import failed (${res.status})`);
            return data;
        } finally {
            note.remove();
        }
    }

    function suggestTableName(filename) {
        let n = String(filename).replace(/\.[^.]*$/, '').replace(/[^A-Za-z0-9_]+/g, '_').replace(/^_+/, '');
        if (!/^[A-Za-z_]/.test(n)) n = `t_${n}`;
        return n.slice(0, 63) || 'imported';
    }

    /**
     * Two steps: choose a file and target, then review a dry-run preview (detected
     * columns, row count, sample rows, schema changes) before anything is written.
     * The file is sent again for the real import, so nothing is staged on the server.
     */
    async function importDialog(ctx, { table = null, tables = null } = {}) {
        const file = h('input', { type: 'file', accept: '.csv,.tsv,.txt,.parquet,.pq,.json,.ndjson,.jsonl,.zip' });
        const format = h('select', {},
            h('option', { value: '' }, 'Detect from file name'),
            h('option', { value: 'csv' }, 'CSV'), h('option', { value: 'parquet' }, 'Parquet'),
            h('option', { value: 'json' }, 'JSON / NDJSON'), h('option', { value: 'zip' }, 'ZIP archive (several tables)'));
        const isArchive = (f) => /\.zip$/i.test(f?.name || '');
        const modeNew = h('input', { type: 'radio', name: 'import-mode', value: 'create', checked: !table });
        const modeAppend = h('input', { type: 'radio', name: 'import-mode', value: 'append', checked: !!table });
        const modeReplace = h('input', { type: 'radio', name: 'import-mode', value: 'replace' });
        const newName = h('input', { type: 'text', placeholder: 'new_table_name' });
        const target = table
            ? h('input', { type: 'text', value: table, readOnly: true })
            : h('select', {}, (tables || []).map(t => h('option', { value: t }, t)));
        const addColumns = h('input', { type: 'checkbox', checked: true });
        const newField = field('New table name', newName, 'Letters, digits and underscores; must not start with "_".');
        const existingField = field('Existing table', target);
        const addField = h('label', { class: 'checkbox' }, addColumns, 'Add columns that the table does not have yet (otherwise they are skipped)');
        const replaceLabel = h('label', {}, modeReplace, 'Replace existing table(s)');
        const zipNote = h('div', { class: 'callout info' },
            'A ZIP archive imports one table per file. Table names come from manifest.json (written by Export) or from the file names.');
        const syncMode = () => {
            if (isArchive(file.files[0])) format.value = 'zip';
            const archive = isArchive(file.files[0]) || format.value === 'zip';
            const append = modeAppend.checked || (archive && modeReplace.checked);
            newField.hidden = append || archive;
            existingField.hidden = !append || archive;
            addField.hidden = !append;
            replaceLabel.hidden = !archive;
            zipNote.hidden = !archive;
        };
        file.addEventListener('change', () => {
            const f = file.files[0];
            if (!f) return;
            if (isArchive(f)) {
                format.value = 'zip';
                newName.value = '';
                modeNew.checked = true;
            } else {
                if (format.value === 'zip') format.value = '';
                if (modeReplace.checked) {
                    modeReplace.checked = false;
                    if (table) modeAppend.checked = true; else modeNew.checked = true;
                }
                if (!newName.value) newName.value = suggestTableName(f.name);
            }
            syncMode();
        });
        format.addEventListener('change', syncMode);
        modeNew.addEventListener('change', syncMode);
        modeAppend.addEventListener('change', syncMode);
        modeReplace.addEventListener('change', syncMode);
        syncMode();
        const ok = await modal({
            title: table ? `Import into ${table}` : 'Import data',
            body: h('div', { class: 'row-gap' },
                field('File', file, 'CSV (header and types detected automatically), Parquet, JSON (an array or one object per line), or a ZIP archive from Export.'),
                field('Format', format),
                h('div', { class: 'radio-row' },
                    h('label', {}, modeNew, 'Create new table(s)'),
                    h('label', {}, modeAppend, 'Append to existing table(s)'),
                    replaceLabel),
                zipNote, newField, existingField, addField),
            actions: [{ label: 'Cancel', value: false }, { label: 'Preview', value: true, primary: true }],
            wide: true,
        });
        if (!ok) return;
        const f = file.files[0];
        if (!f) return toast('Choose a file to import.', 'error');
        const archive = isArchive(f);
        if (format.value === 'zip' && !archive) return toast('Choose a .zip file, or pick another format.', 'error');
        const mode = archive && modeReplace.checked ? 'replace' : modeAppend.checked ? 'append' : 'create';
        if (mode === 'append' && !archive && !target.value) return toast('There is no table to append to.', 'error');
        const opts = {
            format: archive ? 'zip' : format.value,
            mode,
            table: archive ? '' : mode === 'append' ? target.value : newName.value.trim(),
            addColumns: addColumns.checked,
        };
        const preview = await withBusy(null, () => uploadImport(f, { ...opts, dryRun: true }));
        if (!preview) return;

        if (preview.archive) {
            const entries = preview.tables || [];
            const shown = entries.slice(0, 200);
            const confirmed = await modal({
                title: `Import ${preview.totalRows.toLocaleString()} row(s) into ${preview.tableCount} table(s)?`,
                body: h('div', { class: 'row-gap' },
                    h('div', {}, `${f.name} · ZIP · ${preview.tableCount} file(s) · ${preview.totalRows.toLocaleString()} row(s)`),
                    h('div', { class: 'table-wrap' }, h('table', {},
                        h('thead', {}, h('tr', {}, h('th', {}, 'File'), h('th', {}, 'Table'), h('th', {}, 'Format'), h('th', {}, 'Rows'), h('th', {}, 'Columns'))),
                        h('tbody', {}, shown.map(t => h('tr', {},
                            h('td', { class: 'mono' }, t.file), h('td', { class: 'mono' }, t.table), h('td', {}, String(t.format).toUpperCase()),
                            h('td', {}, (t.totalRows ?? 0).toLocaleString()), h('td', {}, String(t.columns?.length ?? 0))))))),
                    shown.length < entries.length ? h('div', { class: 'muted small' }, `Showing the first ${shown.length} of ${entries.length}.`) : null,
                    h('div', { class: 'help' }, mode === 'create' ? 'Existing tables are not overwritten.'
                        : mode === 'replace' ? 'Existing tables are replaced, one table at a time.'
                            : 'Rows are appended to existing tables.')),
                actions: [{ label: 'Cancel', value: false }, { label: `Import ${preview.tableCount} table(s)`, value: true, primary: true }],
                wide: true,
            });
            if (!confirmed) return;
            const result = await withBusy(null, () => uploadImport(f, opts));
            if (!result) return;
            for (const t of result.tables || []) gridState.delete(t.table);
            toast(`Imported ${result.inserted.toLocaleString()} row(s) into ${result.tableCount} table(s)`, 'success');
            ctx.navigate('tables');
            return;
        }

        const planByName = new Map((preview.plan?.columns || []).map(c => [c.name.toLowerCase(), c]));
        const describe = (c) => {
            const p = planByName.get(c.name.toLowerCase());
            if (!p) return h('span', { class: 'badge ok' }, 'new table');
            if (p.action === 'add') return h('span', { class: 'badge warn' }, 'column will be added');
            if (p.action === 'widen') return h('span', { class: 'badge warn' }, `widened to ${p.newType}`);
            if (p.action === 'skip') return h('span', { class: 'badge off', title: p.reason || '' }, 'skipped');
            return p.castFrom ? h('span', { class: 'badge', title: 'values are converted; rows that cannot be converted fail the import' }, `cast to ${p.castFrom}`) : h('span', { class: 'badge ok' }, 'matches');
        };
        const plan = preview.plan;
        const confirmed = await modal({
            title: `Import ${preview.totalRows.toLocaleString()} row(s) ${opts.mode === 'create' ? 'into new table' : 'into'} ${opts.table}?`,
            body: h('div', { class: 'row-gap' },
                h('div', {}, `${f.name} · ${preview.format.toUpperCase()} · ${preview.columns.length} column(s) · ${preview.totalRows.toLocaleString()} row(s)`),
                h('div', { class: 'table-wrap' }, h('table', {},
                    h('thead', {}, h('tr', {}, h('th', {}, 'Column'), h('th', {}, 'Detected type'), h('th', {}, 'Result'))),
                    h('tbody', {}, preview.columns.map(c => h('tr', {}, h('td', {}, c.name), h('td', {}, c.type), h('td', {}, describe(c))))))),
                plan && plan.missing.length ? h('div', { class: 'callout info' }, `Not in the file, left NULL: ${plan.missing.join(', ')}`) : null,
                plan && plan.autoFill.length ? h('div', { class: 'callout info' }, `Filled with the import time: ${plan.autoFill.map(c => c.name).join(', ')}`) : null,
                h('div', { class: 'label' }, `First ${preview.preview.length} row(s)`),
                h('div', { class: 'import-preview' }, h('table', {},
                    h('thead', {}, h('tr', {}, preview.columns.map(c => h('th', {}, c.name)))),
                    h('tbody', {}, preview.preview.map(r => h('tr', {}, r.map(v => h('td', { title: v ?? 'NULL' }, v === null ? h('span', { class: 'muted' }, 'NULL') : v)))))))),
            actions: [{ label: 'Cancel', value: false }, { label: `Import ${preview.totalRows.toLocaleString()} row(s)`, value: true, primary: true }],
            wide: true,
        });
        if (!confirmed) return;
        const result = await withBusy(null, () => uploadImport(f, opts));
        if (!result) return;
        gridState.delete(result.table);
        toast(`Imported ${result.inserted.toLocaleString()} row(s) into ${result.table}` +
            (result.added?.length ? `; added column(s) ${result.added.join(', ')}` : ''), 'success');
        ctx.navigate('tables', result.table);
    }
})();
