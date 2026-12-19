/**
 * Unit tests for GET /tables/:name/acl response shaping.
 * getTableAcl() already parses owner_keys / reader_keys into arrays.
 */
import assert from 'node:assert/strict';
import { aclResponse } from '../src/acl.js';

let passed = 0, failed = 0;
function test(name, fn) {
    try { fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.message}`); }
}

console.log('\n▸ acl-response: GET ACL payload');

test('returns parsed arrays without a second JSON.parse', () => {
    const body = aclResponse('events', { owner_keys: ['k1', 'k2'], reader_keys: ['r1'] });
    assert.deepEqual(body.ownerKeys, ['k1', 'k2']);
    assert.deepEqual(body.readerKeys, ['r1']);
    assert.equal(body.ownerCount, 2);
    assert.equal(body.readerCount, 1);
});

test('empty or missing lists become empty arrays', () => {
    const body = aclResponse('events', {});
    assert.deepEqual(body.ownerKeys, []);
    assert.deepEqual(body.readerKeys, []);
});

console.log(`\n${passed} passed, ${failed} failed`);
if (failed) process.exit(1);
