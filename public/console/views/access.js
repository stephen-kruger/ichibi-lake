/*
 * "Table Access" console section: per-table ACLs (owner_keys / reader_keys)
 * and per-table RBAC overrides (allow_read, allow_write, deny).
 *
 * Routes:  #/table-access            table list
 *          #/table-access/<name>     ACL and RBAC editor
 */
'use strict';

(function () {
    const enc = encodeURIComponent;
    const PERMS = [
        ['allow_read', 'Allow read'],
        ['allow_write', 'Allow write'],
        ['deny', 'Deny'],
    ];

    function keyChips(keys) {
        if (!keys?.length) return h('span', { class: 'muted' }, 'none');
        return h('div', { class: 'chips' }, keys.map(k => h('span', { class: 'chip mono', title: k.key || k.masked }, k.masked)));
    }

    async function tableDetail(ctx, table) {
        const data = await api('GET', `/access/tables/${enc(table)}`);
        const owners = h('textarea', { class: 'sql-editor', rows: 4, readOnly: !ctx.isAdmin, spellcheck: 'false' });
        const readers = h('textarea', { class: 'sql-editor', rows: 4, readOnly: !ctx.isAdmin, spellcheck: 'false' });
        owners.value = (data.ownerKeys || data.owners.map(k => k.key).filter(Boolean)).join('\n');
        readers.value = (data.readerKeys || data.readers.map(k => k.key).filter(Boolean)).join('\n');
        if (!ctx.isAdmin) {
            owners.value = data.owners.map(k => k.masked).join('\n') || '(none)';
            readers.value = data.readers.map(k => k.masked).join('\n') || '(none)';
        }
        const saveAcl = h('button', { class: 'btn primary', type: 'button', hidden: !ctx.isAdmin }, 'Save ACL');
        saveAcl.addEventListener('click', () => withBusy(saveAcl, async () => {
            const ownerKeys = owners.value.split(/\n|,/).map(s => s.trim()).filter(Boolean);
            const readerKeys = readers.value.split(/\n|,/).map(s => s.trim()).filter(Boolean);
            await api('PUT', `/access/tables/${enc(table)}/acl`, { ownerKeys, readerKeys });
            toast('Table ACL saved', 'success');
            ctx.reload();
        }));

        const userSel = h('select', { disabled: !ctx.isAdmin },
            h('option', { value: '' }, 'Choose a user'),
            data.users.map(u => h('option', { value: u.id }, `${u.name || u.masked} (${(u.roles || []).join(', ') || 'no roles'})`)));
        const permSel = h('select', { disabled: !ctx.isAdmin }, PERMS.map(([v, l]) => h('option', { value: v }, l)));
        const addPerm = h('button', { class: 'btn primary', type: 'button', disabled: !ctx.isAdmin }, 'Set override');
        addPerm.addEventListener('click', () => withBusy(addPerm, async () => {
            if (!userSel.value) return toast('Choose a user', 'error');
            await api('PUT', `/access/tables/${enc(table)}/permissions`, { userId: userSel.value, permission: permSel.value });
            toast('Table permission saved', 'success');
            ctx.reload();
        }));

        const permRows = data.permissions.map(p => {
            const clear = h('button', { class: 'btn small danger', type: 'button', disabled: !ctx.isAdmin }, 'Remove');
            clear.addEventListener('click', async () => {
                if (!(await confirmDialog('Remove override', `Remove the ${p.permission} override for ${p.userName || p.masked} on ${table}?`, { confirmLabel: 'Remove', danger: true }))) return;
                await withBusy(clear, async () => {
                    await api('DELETE', `/access/tables/${enc(table)}/permissions/${enc(p.userId)}`);
                    toast('Override removed', 'success');
                    ctx.reload();
                });
            });
            return h('tr', {},
                h('td', {}, p.userName || h('span', { class: 'muted' }, '(unnamed)'), h('div', { class: 'mono muted' }, p.masked)),
                h('td', {}, h('span', { class: `badge ${p.permission === 'deny' ? 'off' : 'ok'}` }, p.permission)),
                h('td', { class: 'muted' }, p.grantedAt ? fmtDate(p.grantedAt) : '—'),
                h('td', { class: 'actions' }, clear));
        });

        return [
            h('div', { class: 'crumbs' }, h('a', { href: '#/table-access' }, 'Table Access'), ' / '),
            pageHeader(table, 'Owner and reader keys, plus per-table RBAC overrides for this table.'),
            ctx.isAdmin ? null : h('div', { class: 'callout info' }, 'You have read-only access. API keys are masked.'),
            h('div', { class: 'callout info' },
                'Writers and readers can access every table unless a deny override is set. allow_read and allow_write grant extra access. A deny blocks that user even if their role would otherwise allow the table. ACL owner keys can write; reader keys can read.'),
            h('div', { class: 'card' },
                h('div', { class: 'card-header' }, h('h2', {}, 'Table ACL')),
                h('div', { class: 'card-body row-gap' },
                    field('Owner keys (one per line)', owners, 'Owner keys can read and write this table through the REST API when RBAC does not already grant access.'),
                    field('Reader keys (one per line)', readers, 'Reader keys can read this table.'),
                    ctx.isAdmin ? h('div', { class: 'action-row' }, saveAcl) : null)),
            h('div', { class: 'card' },
                h('div', { class: 'card-header' }, h('h2', {}, 'RBAC overrides')),
                ctx.isAdmin ? h('div', { class: 'card-body' },
                    h('div', { class: 'inline-form' },
                        field('User', userSel), field('Permission', permSel), h('div', { class: 'field action' }, addPerm))) : null,
                h('div', { class: 'card-body flush table-wrap' },
                    permRows.length
                        ? h('table', {}, h('thead', {}, h('tr', {}, h('th', {}, 'User'), h('th', {}, 'Permission'), h('th', {}, 'Granted'), h('th', {}, ''))), h('tbody', {}, permRows))
                        : h('div', { class: 'empty' }, 'No per-table RBAC overrides for this table.'))),
        ];
    }

    registerView('table-access', async (ctx) => {
        if (ctx.params[0]) return tableDetail(ctx, ctx.params[0]);
        const data = await api('GET', '/access/tables');
        const filter = h('input', { type: 'text', placeholder: 'Filter tables…', class: 'toolbar-search' });
        const body = h('tbody');
        const draw = () => {
            const q = filter.value.trim().toLowerCase();
            const list = data.tables.filter(t => !q || t.name.toLowerCase().includes(q));
            body.replaceChildren(...(list.length ? list.map(t => h('tr', { class: 'clickable', onclick: () => ctx.navigate('table-access', t.name) },
                h('td', {}, h('a', { href: `#/table-access/${enc(t.name)}`, onclick: (e) => e.stopPropagation() }, t.name)),
                h('td', {}, keyChips(t.owners)),
                h('td', {}, keyChips(t.readers)),
                h('td', { class: 'num' }, String(t.permissionCount)),
                h('td', { class: 'actions' }, h('a', { class: 'btn small', href: `#/table-access/${enc(t.name)}`, onclick: (e) => e.stopPropagation() }, 'Manage'))))
                : [h('tr', {}, h('td', { colspan: 5, class: 'empty' }, data.tables.length ? 'No tables match.' : 'No user tables yet.'))]));
        };
        filter.addEventListener('input', draw);
        draw();
        return [
            pageHeader('Table Access', 'Per-table ACLs and RBAC overrides. Role defaults still apply: writers and readers can use every table unless a deny is set.'),
            h('div', { class: 'card' },
                h('div', { class: 'card-header' }, h('h2', {}, `${data.tables.length} table(s)`), filter),
                h('div', { class: 'card-body flush table-wrap' },
                    h('table', {}, h('thead', {}, h('tr', {}, h('th', {}, 'Table'), h('th', {}, 'Owners'), h('th', {}, 'Readers'), h('th', { class: 'num' }, 'Overrides'), h('th', {}, ''))), body))),
        ];
    });
})();
