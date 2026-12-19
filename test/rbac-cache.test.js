/**
 * Unit tests for RBAC permission-cache invalidation.
 */
import assert from 'node:assert/strict';
import { invalidateRbacCache, rbacCacheTest } from '../src/rbac.js';

let passed = 0, failed = 0;
function test(name, fn) {
    try { fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.message}`); }
}

console.log('\n▸ rbac-cache: per-table permission keys are evicted');

test('invalidateRbacCache(apiKey) drops apiKey::table entries', () => {
    rbacCacheTest.setPerm('key-a', 'payments', 'deny');
    rbacCacheTest.setPerm('key-a', 'events', 'allow_read');
    rbacCacheTest.setPerm('key-b', 'payments', 'deny');
    invalidateRbacCache('key-a');
    assert.equal(rbacCacheTest.getPerm('key-a', 'payments'), null);
    assert.equal(rbacCacheTest.getPerm('key-a', 'events'), null);
    assert.ok(rbacCacheTest.getPerm('key-b', 'payments'));
    invalidateRbacCache();
});

console.log(`\n${passed} passed, ${failed} failed`);
if (failed) process.exit(1);
