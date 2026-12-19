/**
 * Console helpers for listing, inspecting and dropping SQL/PGQ property graphs.
 * Reuses the durable registry in src/db.js and identifier checks in src/graphs.js.
 */
import { listGraphDefinitions, loadGraphDefinition, deleteGraphDefinition, execute } from '../db.js';
import { isSafeIdentifier } from '../graphs.js';
import { httpError } from './data.js';

function tableName(entry) {
    if (typeof entry === 'string') return entry;
    if (entry && typeof entry === 'object' && entry.name) return String(entry.name);
    return null;
}

/** Vertex table names and edge table descriptors from a stored graph definition. */
export function graphTables(definition) {
    const vertices = [];
    for (const v of definition?.vertexTables || []) {
        const name = tableName(v);
        if (name) vertices.push(name);
    }
    const edges = [];
    for (const e of definition?.edgeTables || []) {
        if (!e || typeof e !== 'object') continue;
        edges.push({
            name: e.name ? String(e.name) : '',
            source: e.source ? String(e.source) : '',
            destination: e.destination ? String(e.destination) : '',
        });
    }
    return { vertices, edges };
}

function present(row) {
    const tables = graphTables(row.definition);
    return {
        name: row.name,
        createdAt: row.created_at ? String(row.created_at) : null,
        createdBy: row.created_by || null,
        vertices: tables.vertices,
        edges: tables.edges,
        definition: row.definition,
    };
}

export async function listGraphs() {
    return (await listGraphDefinitions()).map(present);
}

export async function getGraph(name) {
    if (!isSafeIdentifier(name)) throw httpError(400, 'Invalid graph name');
    const graphs = await listGraphDefinitions();
    const row = graphs.find(g => g.name === name);
    if (!row) throw httpError(404, `Property graph "${name}" not found`);
    return present(row);
}

export async function dropGraph(name) {
    if (!isSafeIdentifier(name)) throw httpError(400, 'Invalid graph name');
    const def = await loadGraphDefinition(name);
    if (!def) throw httpError(404, `Property graph "${name}" not found`);
    await deleteGraphDefinition(name);
    try { await execute(`DROP PROPERTY GRAPH ${name}`); } catch { /* not materialised on this instance */ }
    return { name };
}
