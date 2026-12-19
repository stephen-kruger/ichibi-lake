/**
 * Shared Kafka topic -> lake table name mapping.
 *
 * Non-alphanumeric characters become `_`. A leading digit is prefixed with `_`
 * so the result is a safe SQL identifier. Consumer ingest, SSE historic dump
 * and the unused table-to-topic publisher must use this same function.
 */
export function sanitizeTableName(topicName) {
    return String(topicName || '')
        .replace(/[^a-zA-Z0-9_]/g, '_')
        .replace(/^(\d)/, '_$1');
}

/** Kafka topic names accepted by /kafka-subscribe and /kafka-sink mapping. */
export const KAFKA_TOPIC_RE = /^[A-Za-z0-9._-]{1,249}$/;

export function assertSafeKafkaTopic(topicName) {
    const name = String(topicName || '');
    if (!KAFKA_TOPIC_RE.test(name) || name.startsWith('__') || name.startsWith('.')) {
        const err = new Error(
            `Invalid topic "${topicName}". Use 1-249 characters from letters, digits, '.', '_' and '-', and do not start with "_" or ".".`
        );
        err.statusCode = 400;
        throw err;
    }
    return name;
}
