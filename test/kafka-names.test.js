/**
 * Unit tests for shared Kafka topic / table name helpers.
 */
import assert from 'node:assert/strict';
import { sanitizeTableName, assertSafeKafkaTopic } from '../src/kafka-names.js';
import { kafkaFromBeginning, nextCommitOffset } from '../src/kafka-consumer.js';

let passed = 0, failed = 0;
function test(name, fn) {
    try { fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.message}`); }
}

console.log('\n▸ kafka-names: sanitization and SSE topic checks');

test('sanitizeTableName matches consumer and SSE mapping', () => {
    assert.equal(sanitizeTableName('my-topic'), 'my_topic');
    assert.equal(sanitizeTableName('9events'), '_9events');
    assert.equal(sanitizeTableName('ok_table'), 'ok_table');
});

test('assertSafeKafkaTopic accepts normal names and rejects internals', () => {
    assert.equal(assertSafeKafkaTopic('my-topic.1'), 'my-topic.1');
    assert.throws(() => assertSafeKafkaTopic('__consumer_offsets'), e => e.statusCode === 400);
    assert.throws(() => assertSafeKafkaTopic('bad/name'), e => e.statusCode === 400);
    assert.throws(() => assertSafeKafkaTopic(''), e => e.statusCode === 400);
});

test('kafkaFromBeginning defaults to false', () => {
    assert.equal(kafkaFromBeginning({}), false);
    assert.equal(kafkaFromBeginning({ KAFKA_FROM_BEGINNING: '1' }), true);
});

test('nextCommitOffset advances past the processed message', () => {
    assert.equal(nextCommitOffset('42'), '43');
});

console.log(`\n${passed} passed, ${failed} failed`);
if (failed) process.exit(1);
