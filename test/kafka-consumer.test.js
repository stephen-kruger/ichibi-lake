/**
 * Unit tests for startKafkaConsumer() in src/kafka-consumer.js against an
 * in-memory stand-in for kafkajs: bad messages are skipped without stopping
 * the consumer, new topics are picked up, and a crashed consumer is restarted.
 */
import assert from 'node:assert/strict';

Object.assign(process.env, { KAFKA_BROKERS: 'fake:9092', KAFKA_BATCH_SIZE: '100', KAFKA_BATCH_TIMEOUT_MS: '30' });
for (const k of ['KAFKA_TOPIC_REGEX', 'KAFKA_FROM_BEGINNING', 'KAFKA_DLQ_TOPIC', 'KAFKA_INGEST_MODES']) delete process.env[k];
const { startKafkaConsumer, selectTopics, buildTopicSubscriptionRegex } = await import('../src/kafka-consumer.js');

let passed = 0, failed = 0;
async function test(name, fn) {
    try { await fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.message}`); }
}
const wait = (ms) => new Promise(r => setTimeout(r, ms));
async function until(cond, what) {
    for (let i = 0; i < 200; i++) { if (cond()) return; await wait(10); }
    throw new Error(`timed out waiting for ${what}`);
}

/** One partition per topic; delivers messages pushed with produce(). */
function fakeKafka(names) {
    const k = { topics: new Map(names.map(n => [n, []])), committed: new Map(), consumers: [], dlq: [] };
    k.produce = (topic, ...values) => {
        if (!k.topics.has(topic)) k.topics.set(topic, []);
        k.topics.get(topic).push(...values);
    };
    k.admin = () => ({
        connect: async () => {}, disconnect: async () => {},
        listTopics: async () => [...k.topics.keys()],
        fetchOffsets: async ({ topics }) => topics.map(topic => ({ topic, partitions: [{ partition: 0, offset: k.committed.get(topic) ?? '-1' }] })),
        fetchTopicOffsets: async (t) => [{ partition: 0, low: '0', high: String(k.topics.get(t).length) }],
    });
    k.producer = () => ({ connect: async () => {}, send: async (m) => { k.dlq.push(m); } });
    k.consumer = () => {
        const handlers = {}; const subs = new Map(); let live = false;
        const c = {
            subs, events: { END_BATCH_PROCESS: 'end', GROUP_JOIN: 'join', CRASH: 'crash' },
            on: (e, fn) => { handlers[e] = fn; },
            emit: (e, payload) => handlers[e]?.({ payload }),
            connect: async () => {}, disconnect: async () => { live = false; },
            subscribe: async ({ topics, fromBeginning }) => { for (const t of topics) subs.set(t, fromBeginning); },
            commitOffsets: async (list) => { for (const o of list) k.committed.set(o.topic, o.offset); },
            run: async ({ eachMessage }) => {
                live = true;
                const pos = new Map([...subs].map(([t, b]) => [t, Number(k.committed.get(t) ?? (b ? 0 : k.topics.get(t).length))]));
                c.emit('join', { memberAssignment: Object.fromEntries([...subs.keys()].map(t => [t, [0]])) });
                (async () => {
                    while (live) {
                        for (const [t, p] of pos) {
                            if (!live || p >= k.topics.get(t).length) continue;
                            const v = k.topics.get(t)[p];
                            pos.set(t, p + 1);
                            await eachMessage({ topic: t, partition: 0, message: { offset: String(p), value: v === null ? null : Buffer.from(v) } });
                        }
                        await wait(1);
                    }
                })().catch(error => { live = false; c.emit('crash', { error, restart: false }); });
            },
        };
        k.consumers.push(c);
        return c;
    };
    return k;
}

async function scenario(names, fn) {
    const kafka = fakeKafka(names);
    const rows = [];
    const state = { fail: false };
    const ingest = async (table, records) => {
        if (state.fail) throw new Error('ingest down');
        for (const r of records) rows.push(`${table}:${r.id}`);
        return { mode: 'append', inserted: records.length };
    };
    const log = { log: console.log, error: console.error, warn: console.warn };
    Object.assign(console, { log() {}, error() {}, warn() {} });
    const stop = await startKafkaConsumer({ kafka, ingest, pollMs: 20, retryMinMs: 20 });
    try { await fn({ kafka, rows, state }); }
    finally { await stop(); Object.assign(console, log); }
}

console.log('\n▸ kafka-consumer: bad messages, new topics, restarts');

await test('unparsable messages are skipped, committed, and stop nothing', () => scenario(['a', 'b'], async ({ kafka, rows }) => {
    kafka.produce('a', '{"id":1}', 'not-json', null, '{"id":2}');
    kafka.produce('b', '{"id":3}');
    await until(() => rows.length === 3 && kafka.committed.get('a') === '4', 'rows and commit');
    assert.deepEqual(rows.sort(), ['a:1', 'a:2', 'b:3']);
    assert.equal(kafka.consumers.length, 1, 'no restart');
}));

await test('a topic holding only bad messages still commits its offset', () => scenario(['a'], async ({ kafka, rows }) => {
    kafka.produce('a', 'x', 'y');
    await until(() => kafka.committed.get('a') === '2', 'commit');
    assert.deepEqual(rows, []);
}));

await test('skipping does not commit past rows that failed to write', () => scenario(['a'], async ({ kafka, rows, state }) => {
    await until(() => kafka.committed.get('a') === '0', 'start position');
    state.fail = true;
    kafka.produce('a', '{"id":1}', 'bad');
    await wait(100);
    assert.equal(kafka.committed.get('a'), '0');
    state.fail = false;
    kafka.produce('a', '{"id":2}');
    await until(() => kafka.committed.get('a') === '3', 'retry');
    assert.deepEqual(rows, ['a:1', 'a:2']);
}));

await test('a new topic is read from its first message, without repeats elsewhere', () => scenario(['a'], async ({ kafka, rows }) => {
    kafka.produce('a', '{"id":1}');
    kafka.produce('fresh', '{"id":2}', '{"id":3}');
    kafka.produce('__internal', '{"id":9}');
    await until(() => rows.length >= 3, 'rows');
    await wait(100);
    assert.deepEqual(rows.sort(), ['a:1', 'fresh:2', 'fresh:3']);
    assert.equal(kafka.consumers.length, 2, 'rejoined exactly once');
    assert.ok(![...kafka.consumers[1].subs.keys()].includes('__internal'));
}));

await test('messages arriving while the consumer rejoins are not lost', () => scenario(['a'], async ({ kafka, rows }) => {
    await until(() => kafka.committed.get('a') === '0', 'start position');
    await kafka.consumers[0].disconnect();  // group is down
    kafka.produce('a', '{"id":1}');         // arrives meanwhile
    kafka.produce('new', '{"id":2}');       // triggers the rejoin
    await until(() => rows.length === 2, 'rows');
    assert.deepEqual(rows.sort(), ['a:1', 'new:2']);
}));

await test('a consumer that kafkajs gave up on is started again', () => scenario(['a'], async ({ kafka, rows }) => {
    await until(() => kafka.committed.get('a') === '0', 'start position');
    await kafka.consumers[0].disconnect();
    kafka.consumers[0].emit('crash', { error: new Error('boom'), restart: false });
    kafka.produce('a', '{"id":1}');
    await until(() => rows.length === 1, 'row after restart');
    assert.equal(kafka.consumers.length, 2);
}));

await test('with a dead-letter topic a notice is published and the topic is not ingested', async () => {
    process.env.KAFKA_DLQ_TOPIC = 'dead';
    try {
        await scenario(['a', 'dead'], async ({ kafka }) => {
            kafka.produce('a', 'bad');
            await until(() => kafka.dlq.length === 1 && kafka.committed.get('a') === '1', 'DLQ');
            assert.equal(kafka.dlq[0].topic, 'dead');
            assert.deepEqual([...kafka.consumers[0].subs.keys()], ['a']);
        });
    } finally { delete process.env.KAFKA_DLQ_TOPIC; }
});

await test('selectTopics applies the regex and drops internal and dead-letter topics', () => {
    assert.deepEqual(selectTopics(['x1', 'y', '__consumer_offsets', 'xdead'], buildTopicSubscriptionRegex('x.*'), 'xdead'), ['x1']);
});

console.log(`\n${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
