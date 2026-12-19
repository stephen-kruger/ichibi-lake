/**
 * Unit tests for the development-credential startup guard.
 */
import assert from 'node:assert/strict';
import { allowDevDefaults, assertDevDefaultsAllowed, devDefaultProblems, DEV_TEST_API_KEY } from '../src/dev-defaults.js';

let passed = 0, failed = 0;
function test(name, fn) {
    try { fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.message}`); }
}

console.log('\n▸ dev-defaults: startup guard');

test('flag parsing', () => {
    assert.equal(allowDevDefaults({ ICHIBI_ALLOW_DEV_DEFAULTS: '1' }), true);
    assert.equal(allowDevDefaults({ ICHIBI_ALLOW_DEV_DEFAULTS: 'true' }), true);
    assert.equal(allowDevDefaults({}), false);
});

test('refuses the published test key and default postgres password', () => {
    const problems = devDefaultProblems({ API_KEYS: DEV_TEST_API_KEY, DUCKLAKE_PG_PASSWORD: 'postgres' });
    assert.equal(problems.length, 2);
    assert.throws(() => assertDevDefaultsAllowed({ API_KEYS: DEV_TEST_API_KEY }), /ICHIBI_ALLOW_DEV_DEFAULTS/);
});

test('allows defaults when the flag is set', () => {
    assert.deepEqual(devDefaultProblems({
        ICHIBI_ALLOW_DEV_DEFAULTS: '1',
        API_KEYS: DEV_TEST_API_KEY,
        DUCKLAKE_PG_PASSWORD: 'postgres',
    }), []);
});

test('allows unique credentials without the flag', () => {
    assert.deepEqual(devDefaultProblems({ API_KEYS: 'prod-key', DUCKLAKE_PG_PASSWORD: 's3cret' }), []);
});

console.log(`\n${passed} passed, ${failed} failed`);
if (failed) process.exit(1);
