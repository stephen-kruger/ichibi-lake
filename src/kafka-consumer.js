import { Kafka } from 'kafkajs';
import './kafkajs-patch.js';
import { recordKafkaLag } from './metrics.js';
import { ensureTableAcl } from './acl.js';
import { ingestRows, describeIngest, INGEST_MODES } from './ingest.js';
import { sanitizeTableName } from './kafka-names.js';

// Store batches in memory
const BATCH_SIZE = parseInt(process.env.KAFKA_BATCH_SIZE || '100');
const BATCH_TIMEOUT = parseInt(process.env.KAFKA_BATCH_TIMEOUT_MS || '5000');
let batches = {}; // Map of topic -> array of { record, partition, offset }
let timeouts = {}; // Map of topic -> timeout ID
let consumerRef = null;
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
    if (!target || !consumerRef) return false;
    try {
        const producer = consumerRef._ichibiProducer;
        if (!producer) return false;
        await producer.send({
            topic: target,
            messages: [{ value: JSON.stringify({ topic, ...payload, at: new Date().toISOString() }) }],
        });
        return true;
    } catch (err) {
        console.error(`[Kafka] Failed to publish to DLQ ${target}:`, err.message || err);
        return false;
    }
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

        const dataToInsert = batch.map(entry => entry.record);
        const tableName = sanitizeTableName(topic);
        if (tableName.startsWith('_')) {
            console.warn(`[Kafka] Skipping ${dataToInsert.length} message(s) from topic "${topic}": table names starting with "_" are reserved.`);
            await commitBatch(topic, batch);
            return;
        }

        const { mode, keys } = topicIngestMode(topic);
        try {
            const result = await ingestRows(tableName, dataToInsert, {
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
            batches[topic] = batch.concat(batches[topic] || []);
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

export async function startKafkaConsumer() {
    const brokers = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : [];
    if (brokers.length === 0) {
        console.log('[Kafka] KAFKA_BROKERS not set. Consumer will not be started.');
        return;
    }

    const clientId = process.env.KAFKA_CLIENT_ID || 'ducklake-consumer';
    const groupId = process.env.KAFKA_GROUP_ID || 'ducklake-ingestion-group';
    const topicRegex = buildTopicSubscriptionRegex(process.env.KAFKA_TOPIC_REGEX || '.*');
    const metadataMaxAge = parseInt(process.env.KAFKA_METADATA_MAX_AGE_MS || '10000', 10);
    const fromBeginning = kafkaFromBeginning();

    const kafka = new Kafka({ clientId, brokers });
    const consumer = kafka.consumer({ groupId, metadataMaxAge });
    consumerRef = consumer;

    if (dlqTopic()) {
        const producer = kafka.producer();
        await producer.connect();
        consumer._ichibiProducer = producer;
        console.log(`[Kafka] Dead-letter topic: ${dlqTopic()}`);
    }

    await consumer.connect();
    console.log(`[Kafka] Consumer connected to ${brokers.join(', ')} (fromBeginning=${fromBeginning})`);

    await consumer.subscribe({ topic: topicRegex, fromBeginning });

    consumer.on(consumer.events.END_BATCH_PROCESS, ({ payload }) => {
        recordKafkaLag(payload.topic, payload.partition, payload.offsetLag);
    });

    await consumer.run({
        autoCommit: false,
        eachMessage: async ({ topic, partition, message }) => {
            if (topic.startsWith('__')) return;

            const sourceHdr = message.headers && message.headers[SOURCE_HEADER_KEY];
            if (sourceHdr && sourceHdr.toString() === SOURCE_HEADER_VALUE_SKIP) {
                await consumer.commitOffsets([{ topic, partition, offset: nextCommitOffset(message.offset) }]);
                return;
            }

            let jsonValue;
            try {
                const valueStr = message.value.toString();
                jsonValue = JSON.parse(valueStr);
            } catch (err) {
                console.error(`[Kafka] Failed parsing message on topic ${topic} partition ${partition} offset ${message.offset}:`, err);
                const sent = await publishDlq(topic, {
                    reason: 'parse_failed',
                    partition,
                    offset: message.offset,
                    error: String(err.message || err),
                });
                if (sent) {
                    await consumer.commitOffsets([{ topic, partition, offset: nextCommitOffset(message.offset) }]);
                    return;
                }
                throw err;
            }

            if (!batches[topic]) batches[topic] = [];

            const record = { ...jsonValue };
            record._ingest_timestamp = new Date().toISOString();
            if (message.key != null) {
                record._kafka_key = message.key.toString();
            }
            batches[topic].push({ record, partition, offset: message.offset });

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
        },
    });
}
