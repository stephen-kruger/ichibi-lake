import { Kafka } from 'kafkajs';
import './kafkajs-patch.js';
import { recordKafkaLag } from './metrics.js';
import { ensureTableAcl } from './acl.js';
import { ingestRows, describeIngest, INGEST_MODES } from './ingest.js';
import { sanitizeTableName } from './kafka-names.js';

// Store batches in memory
const BATCH_SIZE = parseInt(process.env.KAFKA_BATCH_SIZE || '100');
const BATCH_TIMEOUT = parseInt(process.env.KAFKA_BATCH_TIMEOUT_MS || '5000');
// Map of topic -> array of { record, partition, offset }. Entries without a
// record are messages to skip; they stay in the batch so their offset is only
// committed together with the rows received before them.
let batches = {};
let timeouts = {}; // Map of topic -> timeout ID
let consumerRef = null;
let producerRef = null; // dead-letter producer, when KAFKA_DLQ_TOPIC is set
let ingest = ingestRows; // replaced in tests
// Bumped whenever the consumer (re)joins the group, see resetBatches().
let batchEpoch = 0;
const flushLocks = new Map(); // topic -> Promise

// Mirrors the header set by src/kafka-producer.js publishTableToTopic().
// Messages bearing this header are produced by the gateway itself when an SSE
// client subscribes, and must not be re-ingested or a feedback loop forms
// (table -> kafka -> table -> kafka ...).
const SOURCE_HEADER_KEY = 'x-ichibi-lake-source';
const SOURCE_HEADER_VALUE_SKIP = 'sse-republish';

/**
 * Build the topic subscription regex from a user-supplied pattern, always
 * excluding Kafka's internal "__"-prefixed topics (e.g. __consumer_offsets,
 * __transaction_state).
 *
 * A bare ".*" matches them, which makes the consumer get assigned every
 * __consumer_offsets partition — including the one holding this very group's
 * commits. With autocommit on, it then reads that partition, commits a new
 * offset, which appends to the same partition, which it reads again: a
 * self-amplifying loop that bloats __consumer_offsets and pegs CPU on both
 * this process and the broker even with zero clients. The negative lookahead
 * is applied on top of the user's pattern so the guard holds no matter what
 * KAFKA_TOPIC_REGEX is set to.
 */
export function buildTopicSubscriptionRegex(userPattern = '.*') {
    return new RegExp(`^(?!__)(?:${userPattern})`);
}

/** Topics to ingest: those matching the regex, minus the dead-letter topic. */
export function selectTopics(allTopics, regex, dlq = '') {
    // Ingesting the dead-letter topic could loop: a batch of it that fails to
    // write would be dead-lettered into the same topic again.
    return allTopics.filter(t => regex.test(t) && t !== dlq);
}

export function kafkaFromBeginning(env = process.env) {
    return /^(1|true|yes|on)$/i.test(String(env.KAFKA_FROM_BEGINNING || '').trim());
}

/** Next offset to commit after the last message in `entries` for one partition. */
export function nextCommitOffset(offset) {
    return (BigInt(offset) + 1n).toString();
}

function dlqTopic() {
    return String(process.env.KAFKA_DLQ_TOPIC || '').trim();
}

async function commitBatch(topic, entries) {
    if (!consumerRef || !entries.length) return;
    const lastByPartition = new Map();
    for (const entry of entries) {
        const prev = lastByPartition.get(entry.partition);
        if (prev === undefined || BigInt(entry.offset) > BigInt(prev)) {
            lastByPartition.set(entry.partition, entry.offset);
        }
    }
    await consumerRef.commitOffsets(
        [...lastByPartition.entries()].map(([partition, offset]) => ({
            topic,
            partition,
            offset: nextCommitOffset(offset),
        }))
    );
}

async function publishDlq(topic, payload) {
    const target = dlqTopic();
    if (!target || !producerRef) return false;
    try {
        await producerRef.send({
            topic: target,
            messages: [{ value: JSON.stringify({ topic, ...payload, at: new Date().toISOString() }) }],
        });
        return true;
    } catch (err) {
        console.error(`[Kafka] Failed to publish to DLQ ${target}:`, err.message || err);
        return false;
    }
}

/**
 * Forget rows held in memory. Called when the consumer joins the group: it then
 * resumes from the committed offsets, so Kafka delivers those rows again and
 * keeping them would insert them twice.
 */
function resetBatches() {
    batchEpoch++;
    for (const topic of Object.keys(timeouts)) clearTimeout(timeouts[topic]);
    timeouts = {};
    batches = {};
}

async function flushBatch(topic) {
    const previous = flushLocks.get(topic) || Promise.resolve();
    let release;
    const current = new Promise(resolve => { release = resolve; });
    flushLocks.set(topic, previous.then(() => current));
    await previous;
    try {
        if (!batches[topic] || batches[topic].length === 0) return;

        const batch = batches[topic];
        batches[topic] = [];

        const epoch = batchEpoch;

        const bad = batch.filter(entry => entry.error);
        if (bad.length) {
            const { partition, offset, error } = bad[0];
            console.error(`[Kafka] Skipped ${bad.length} unparsable message(s) on topic ${topic}; first: partition ${partition} offset ${offset}: ${error}`);
        }
        const dataToInsert = batch.filter(entry => entry.record).map(entry => entry.record);
        if (dataToInsert.length === 0) {
            await commitBatch(topic, batch);
            return;
        }

        const tableName = sanitizeTableName(topic);
        if (tableName.startsWith('_')) {
            console.warn(`[Kafka] Skipping ${dataToInsert.length} message(s) from topic "${topic}": table names starting with "_" are reserved.`);
            await commitBatch(topic, batch);
            return;
        }

        const { mode, keys } = topicIngestMode(topic);
        try {
            const result = await ingest(tableName, dataToInsert, {
                mode,
                keys,
                keysAreDefault: true,
                tempPrefix: 'kafka_temp',
                updatedBy: 'kafka-internal',
                onCreated: () => ensureTableAcl(tableName, 'kafka-internal'),
            });
            if (result.created) {
                console.log(`[Kafka] Created table ${tableName}: ${describeIngest(result)}.`);
            } else {
                console.log(`[Kafka] ${describeIngest(result)}. First record: ${JSON.stringify(dataToInsert[0])}`);
            }
            await commitBatch(topic, batch);
        } catch (e) {
            console.error(`[Kafka Consumer Error] Failed writing ${dataToInsert.length} message(s) (mode=${mode}) to ${tableName}:`, e.message || e);
            const sent = await publishDlq(topic, {
                reason: 'ingest_failed',
                error: String(e.message || e),
                count: dataToInsert.length,
            });
            if (sent) {
                await commitBatch(topic, batch);
                return;
            }
            // Keep the batch so a later retry can write it; do not commit.
            // After a rejoin Kafka redelivers it instead.
            if (epoch === batchEpoch) batches[topic] = batch.concat(batches[topic] || []);
            throw e;
        }
    } finally {
        release();
        if (flushLocks.get(topic) === current) flushLocks.delete(topic);
    }
}

/**
 * Parse KAFKA_INGEST_MODES: comma-separated `topic=mode[:key1+key2]` entries,
 * e.g. `customers=upsert:customer_id,devices=dedupe:device_id+region`.
 * `topic` is the (sanitised) table name; `*` sets the default for every other
 * topic. Keys are only used to declare them when the table has none yet;
 * declared keys (PUT /tables/:tableName/keys) take precedence. Invalid entries
 * are ignored with a warning.
 */
export function parseIngestModes(raw = '') {
    const out = new Map();
    for (const entry of String(raw).split(',').map(s => s.trim()).filter(Boolean)) {
        const m = entry.match(/^([A-Za-z0-9_.*-]+)\s*=\s*([a-z]+)(?::([A-Za-z0-9_+]+))?$/i);
        if (!m || !INGEST_MODES.includes(m[2].toLowerCase())) {
            console.warn(`[Kafka] Ignoring invalid KAFKA_INGEST_MODES entry "${entry}" (expected topic=append|upsert|dedupe[:key1+key2]).`);
            continue;
        }
        const keys = m[3] ? m[3].split('+').filter(Boolean) : null;
        out.set(m[1] === '*' ? '*' : sanitizeTableName(m[1]), { mode: m[2].toLowerCase(), keys });
    }
    return out;
}

/** Ingestion mode for a topic. Read on use so the console can change it live. */
export function topicIngestMode(topic) {
    const modes = parseIngestModes(process.env.KAFKA_INGEST_MODES || '');
    const tableName = sanitizeTableName(topic);
    return modes.get(tableName) || modes.get('*') || { mode: 'append', keys: null };
}

/** Add an entry to the topic's batch; flush it when full, else within BATCH_TIMEOUT. */
async function enqueue(topic, entry) {
    if (!batches[topic]) batches[topic] = [];
    batches[topic].push(entry);

    if (batches[topic].length >= BATCH_SIZE) {
        if (timeouts[topic]) {
            clearTimeout(timeouts[topic]);
            timeouts[topic] = null;
        }
        try {
            await flushBatch(topic);
        } catch (err) {
            // Offsets stay uncommitted and the batch is restored.
            console.error(`[Kafka] Batch flush failed for ${topic}:`, err.message || err);
        }
    } else if (!timeouts[topic]) {
        timeouts[topic] = setTimeout(() => {
            timeouts[topic] = null;
            flushBatch(topic).catch(err => {
                console.error(`[Kafka] Timed flush failed for ${topic}:`, err.message || err);
            });
        }, BATCH_TIMEOUT);
    }
}

/**
 * Handle one message. Never throws for bad content: kafkajs treats an error
 * from eachMessage as fatal and stops consuming every topic.
 */
async function handleMessage({ topic, partition, message }) {
    if (topic.startsWith('__')) return;
    const position = { partition, offset: message.offset };

    const sourceHdr = message.headers && message.headers[SOURCE_HEADER_KEY];
    if (sourceHdr && sourceHdr.toString() === SOURCE_HEADER_VALUE_SKIP) {
        return enqueue(topic, position);
    }

    let jsonValue;
    try {
        jsonValue = JSON.parse(message.value.toString());
    } catch (err) {
        const error = String(err.message || err);
        await publishDlq(topic, { reason: 'parse_failed', partition, offset: message.offset, error });
        return enqueue(topic, { ...position, error });
    }

    // Normalize the record to avoid type conflicts with existing tables.
    // _ingest_timestamp and _kafka_key are system-managed columns; we always
    // override them so that DuckDB never sees unexpected structs (e.g.
    // {micros: VARCHAR}) that cannot be cast to TIMESTAMP.
    const record = { ...jsonValue };
    record._ingest_timestamp = new Date().toISOString();
    if (message.key != null) {
        record._kafka_key = message.key.toString();
    }
    return enqueue(topic, { ...position, record });
}

const CRASH_RETRY_MIN_MS = 5000;
const CRASH_RETRY_MAX_MS = 60000;

/**
 * Start ingesting every topic matching KAFKA_TOPIC_REGEX, and keep doing so:
 *
 * - kafkajs resolves a regex subscription only once, so the topic list is
 *   polled every KAFKA_METADATA_MAX_AGE_MS and the consumer rejoins the group
 *   when a new topic matches (and only then).
 * - kafkajs does not restart after an error it considers non-retriable, so the
 *   consumer is started again here, with a growing delay.
 *
 * Returns a function that stops it, or undefined without KAFKA_BROKERS.
 * `options` is for tests.
 */
export async function startKafkaConsumer(options = {}) {
    const brokers = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : [];
    if (brokers.length === 0) {
        console.log('[Kafka] KAFKA_BROKERS not set. Consumer will not be started.');
        return;
    }

    const clientId = process.env.KAFKA_CLIENT_ID || 'ducklake-consumer';
    const groupId = process.env.KAFKA_GROUP_ID || 'ducklake-ingestion-group';
    const topicRegex = buildTopicSubscriptionRegex(process.env.KAFKA_TOPIC_REGEX || '.*');
    const metadataMaxAge = Math.max(1, parseInt(process.env.KAFKA_METADATA_MAX_AGE_MS || '10000', 10) || 10000);
    const fromBeginning = kafkaFromBeginning();

    const kafka = options.kafka || new Kafka({ clientId, brokers });
    ingest = options.ingest || ingestRows;
    const pollMs = options.pollMs ?? metadataMaxAge;
    const retryMinMs = options.retryMinMs ?? CRASH_RETRY_MIN_MS;

    let admin = null;
    let subscribed = null;     // Set of topics of the running consumer, null when it is down
    let initialTopics = null;  // topics that existed when the gateway started
    let retryMs = retryMinMs;
    let retryAt = 0;
    let startedAt = 0;
    let stopped = false;
    let timer = null;

    const getAdmin = async () => {
        if (!admin) {
            const a = kafka.admin();
            await a.connect();
            admin = a;
        }
        return admin;
    };

    // Topics that appear while the gateway runs are read from their first
    // message: everything in them is new.
    const startsAtBeginning = (topic) => fromBeginning || !initialTopics.has(topic);

    /**
     * Commit the starting position of assigned partitions that have none yet.
     * Without a committed offset a rejoin would start at the latest message
     * again and lose whatever arrived in the meantime.
     */
    async function commitStartPositions(consumer, assignment) {
        const topics = Object.keys(assignment || {});
        if (!topics.length) return;
        const a = await getAdmin();
        const committed = await a.fetchOffsets({ groupId, topics });
        for (const { topic, partitions } of committed) {
            const missing = partitions.filter(p => p.offset === '-1' && assignment[topic].includes(p.partition));
            if (!missing.length) continue;
            const offsets = new Map((await a.fetchTopicOffsets(topic)).map(o => [o.partition, o]));
            const start = missing.filter(p => offsets.has(p.partition)).map(({ partition }) => ({
                topic, partition, offset: startsAtBeginning(topic) ? offsets.get(partition).low : offsets.get(partition).high,
            }));
            if (consumer !== consumerRef) return;
            await consumer.commitOffsets(start);
        }
    }

    async function stopConsumer() {
        const consumer = consumerRef;
        subscribed = null;
        if (!consumer) return;
        await Promise.all(Object.keys(batches).map(t => flushBatch(t).catch(() => { /* logged; redelivered */ })));
        consumerRef = null;
        await consumer.disconnect().catch(() => {});
        resetBatches();
    }

    async function startConsumer(topics) {
        const consumer = kafka.consumer({
            groupId, metadataMaxAge,
            // `retries` is the kafkajs default. Once this consumer has been
            // replaced, kafkajs must not restart it behind our back.
            retry: { retries: 5, restartOnFailure: async () => consumer === consumerRef },
        });
        consumerRef = consumer;
        consumer.on(consumer.events.END_BATCH_PROCESS, ({ payload }) => {
            recordKafkaLag(payload.topic, payload.partition, payload.offsetLag);
        });
        consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
            if (consumer !== consumerRef) return;
            resetBatches();
            return commitStartPositions(consumer, payload.memberAssignment)
                .catch(err => console.warn('[Kafka] Could not commit start positions:', err.message || err));
        });
        consumer.on(consumer.events.CRASH, ({ payload }) => {
            if (consumer !== consumerRef || payload.restart) return; // replaced, or kafkajs restarts it
            consumerFailed(payload.error);
        });

        if (dlqTopic() && !producerRef) {
            const producer = kafka.producer();
            await producer.connect();
            producerRef = producer;
            console.log(`[Kafka] Dead-letter topic: ${dlqTopic()}`);
        }
        await consumer.connect();
        for (const beginning of [true, false]) {
            const group = topics.filter(t => startsAtBeginning(t) === beginning);
            if (group.length) await consumer.subscribe({ topics: group, fromBeginning: beginning });
        }
        await consumer.run({ autoCommit: false, eachMessage: handleMessage });
        if (consumer !== consumerRef) return; // crashed while joining; already handled
        subscribed = new Set(topics);
        startedAt = Date.now();
        console.log(`[Kafka] Consumer connected to ${brokers.join(', ')} (${topics.length} topic(s), fromBeginning=${fromBeginning})`);
    }

    function consumerFailed(err) {
        if (startedAt && Date.now() - startedAt > CRASH_RETRY_MAX_MS) retryMs = retryMinMs;
        console.error(`[Kafka] Consumer stopped: ${err?.message || err}. Starting it again in ${retryMs / 1000} s.`);
        const consumer = consumerRef;
        consumerRef = null;
        subscribed = null;
        startedAt = 0;
        resetBatches();
        consumer?.disconnect().catch(() => {});
        retryAt = Date.now() + retryMs;
        retryMs = Math.min(retryMs * 2, CRASH_RETRY_MAX_MS);
    }

    async function check() {
        if (Date.now() < retryAt) return;
        let all;
        try {
            all = await (await getAdmin()).listTopics();
        } catch (err) {
            console.warn('[Kafka] Could not list topics:', err.message || err);
            const a = admin;
            admin = null;
            await a?.disconnect().catch(() => {});
            return;
        }
        const topics = selectTopics(all, topicRegex, dlqTopic());
        if (!initialTopics) initialTopics = new Set(topics);
        const added = topics.filter(t => !subscribed?.has(t));
        if (stopped || !added.length) return;
        if (subscribed) console.log(`[Kafka] New topic(s): ${added.join(', ')}`);
        await stopConsumer();
        try {
            await startConsumer(topics);
        } catch (err) {
            if (consumerRef) consumerFailed(err);
        }
    }

    async function loop() {
        try { await check(); } catch (err) { console.error('[Kafka] Topic check failed:', err.message || err); }
        if (!stopped) timer = setTimeout(loop, pollMs);
    }
    await loop();

    return async () => {
        stopped = true;
        clearTimeout(timer);
        await stopConsumer();
        await admin?.disconnect().catch(() => {});
    };
}
