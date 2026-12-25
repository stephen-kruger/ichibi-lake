/**
 * Unit tests for src/kafkajs-patch.js: an idle kafkajs connection must not
 * keep a timer running, and queued requests must still be sent.
 */
import assert from 'node:assert/strict';
import RequestQueue from 'kafkajs/src/network/requestQueue/index.js';
import '../src/kafkajs-patch.js';

let passed = 0, failed = 0;
async function test(name, fn) {
    try { await fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.message}`); }
}

const logger = { debug() {}, info() {}, warn() {}, error() {} };
const newQueue = (maxInFlightRequests = null) => new RequestQueue({
    maxInFlightRequests, requestTimeout: 1000, enforceRequestTimeout: false,
    clientId: 'test', broker: 'localhost:9092', logger,
});
const request = (correlationId, sent) => ({
    entry: { correlationId, apiKey: 1, apiName: 'Test', apiVersion: 0, resolve() {}, reject() {} },
    expectResponse: true,
    sendRequest: () => sent.push(correlationId),
});
const wait = (ms) => new Promise(r => setTimeout(r, ms));

console.log('\n▸ kafkajs-patch: idle timer');

await test('no timer is left running once every request is answered', () => {
    const q = newQueue();
    const sent = [];
    q.push(request(1, sent));
    q.fulfillRequest({ correlationId: 1, payload: null, size: 0 });
    assert.deepEqual(sent, [1]);
    assert.equal(q.throttleCheckTimeoutId, null);
});

await test('a request queued by broker throttling is sent when it ends', async () => {
    const q = newQueue();
    const sent = [];
    q.maybeThrottle(40);
    q.push(request(1, sent));
    assert.deepEqual(sent, [], 'held back while throttled');
    await wait(120);
    assert.deepEqual(sent, [1]);
    assert.equal(q.throttleCheckTimeoutId, null);
    q.destroy();
});

await test('a request over the in-flight limit is sent when a slot frees up', () => {
    const q = newQueue(1);
    const sent = [];
    q.push(request(1, sent));
    q.push(request(2, sent));
    assert.deepEqual(sent, [1]);
    q.fulfillRequest({ correlationId: 1, payload: null, size: 0 });
    assert.deepEqual(sent, [1, 2]);
    q.destroy();
});

console.log(`\n${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
