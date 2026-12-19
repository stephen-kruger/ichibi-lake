/*
 * "Graphs" console section: list SQL/PGQ property graphs, inspect vertex and
 * edge tables, and drop a graph. Loaded after app.js.
 *
 * Routes:  #/graphs           graph list
 *          #/graphs/<name>    graph detail
 */
'use strict';

(function () {
    const enc = encodeURIComponent;

    function tableList(names) {
        if (!names?.length) return h('span', { class: 'muted' }, '—');
        return names.map((n, i) => [i ? ', ' : null, h('a', { href: `#/tables/${enc(n)}` }, n)]);
    }

    function edgeList(edges) {
        if (!edges?.length) return h('span', { class: 'muted' }, 'none');
        return h('ul', { class: 'plain' }, edges.map(e =>
            h('li', {}, h('span', { class: 'mono' }, e.name || '(unnamed)'),
                e.source || e.destination ? h('span', { class: 'muted' }, ` ${e.source || '?'} → ${e.destination || '?'}`) : null)));
    }

    async function dropGraphDialog(ctx, graph) {
        const input = h('input', { type: 'text', autocomplete: 'off', placeholder: graph.name });
        const ok = await modal({
            title: `Drop ${graph.name}?`,
            body: h('div', { class: 'row-gap' },
                h('div', { class: 'callout error' }, 'This removes the property graph from the registry. Tables it references are not dropped.'),
                field(`Type ${graph.name} to confirm`, input)),
            actions: [{ label: 'Cancel', value: false }, { label: 'Drop graph', value: true, danger: true }],
        });
        if (!ok) return;
        if (input.value !== graph.name) return toast('The name did not match; nothing was dropped.', 'error');
        await withBusy(null, async () => {
            await api('DELETE', `/graphs/${enc(graph.name)}`, { confirm: input.value });
            toast(`Dropped ${graph.name}`, 'success');
            ctx.navigate('graphs');
        });
    }

    async function graphDetail(ctx, name) {
        const { graph } = await api('GET', `/graphs/${enc(name)}`);
        const drop = h('button', { class: 'btn danger', type: 'button', disabled: !ctx.isAdmin, onclick: () => dropGraphDialog(ctx, graph) }, icon('trash'), 'Drop');
        return [
            h('div', { class: 'crumbs' }, h('a', { href: '#/graphs' }, 'Graphs'), ' / '),
            pageHeader(graph.name, 'SQL/PGQ property graph registered in the lake.', ctx.isAdmin ? drop : null),
            h('div', { class: 'card' },
                h('div', { class: 'card-header' }, h('h2', {}, 'Definition')),
                h('div', { class: 'card-body' },
                    h('dl', { class: 'kv' },
                        h('dt', {}, 'Vertex tables'), h('dd', {}, tableList(graph.vertices)),
                        h('dt', {}, 'Edge tables'), h('dd', {}, edgeList(graph.edges)),
                        h('dt', {}, 'Created'), h('dd', {}, graph.createdAt ? fmtDate(graph.createdAt) : '—'),
                        h('dt', {}, 'Created by'), h('dd', { class: 'mono' }, graph.createdBy ? maskKey(graph.createdBy) : '—'),
                    ))),
            h('div', { class: 'card' },
                h('div', { class: 'card-header' }, h('h2', {}, 'Stored JSON')),
                h('div', { class: 'card-body' }, h('pre', { class: 'code' }, JSON.stringify(graph.definition, null, 2)))),
        ];
    }

    function maskKey(value) {
        const s = String(value);
        if (s.length <= 12) return s;
        return `${s.slice(0, 8)}…${s.slice(-4)}`;
    }

    registerView('graphs', async (ctx) => {
        if (ctx.params[0]) return graphDetail(ctx, ctx.params[0]);
        const data = await api('GET', '/graphs');
        const rows = data.graphs.map(g => h('tr', { class: 'clickable', onclick: () => ctx.navigate('graphs', g.name) },
            h('td', {}, h('a', { href: `#/graphs/${enc(g.name)}`, onclick: (e) => e.stopPropagation() }, g.name)),
            h('td', {}, tableList(g.vertices)),
            h('td', {}, g.edges.length ? g.edges.map(e => e.name).filter(Boolean).join(', ') : h('span', { class: 'muted' }, 'none')),
            h('td', { class: 'muted' }, g.createdAt ? fmtDate(g.createdAt) : '—'),
            h('td', { class: 'actions' },
                h('a', { class: 'btn small', href: `#/graphs/${enc(g.name)}`, onclick: (e) => e.stopPropagation() }, 'Inspect'))));
        return [
            pageHeader('Graphs', 'SQL/PGQ property graphs registered in DuckLake. Create graphs through the REST API; drop them here when they are no longer needed.'),
            h('div', { class: 'card' },
                h('div', { class: 'card-body flush table-wrap' },
                    rows.length
                        ? h('table', {}, h('thead', {}, h('tr', {}, h('th', {}, 'Graph'), h('th', {}, 'Vertex tables'), h('th', {}, 'Edge tables'), h('th', {}, 'Created'), h('th', {}, ''))), h('tbody', {}, rows))
                        : h('div', { class: 'empty' }, 'No property graphs are registered.'))),
        ];
    });
})();
