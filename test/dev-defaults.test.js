/**
 * Unit tests for the development-credential startup guard.
 */
import assert from 'node:assert/strict';
import {
    allowDevDefaults,
    assertDevDefaultsAllowed,
    devDefaultProblems,
    strictCredentials,
    usesEmbeddedLoopbackPostgres,
    warnDevDefaults,
    DEV_TEST_API_KEY,
} from '../src/dev-defaults.js';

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
    assert.equal(strictCredentials({ ICHIBI_STRICT_CREDENTIALS: '1' }), true);
    assert.equal(strictCredentials({}), false);
});

test('reports the published test key and a remote default postgres password', () => {
    const problems = devDefaultProblems({
        API_KEYS: DEV_TEST_API_KEY,
        DUCKLAKE_PG_HOST: 'db',
        DUCKLAKE_PG_PASSWORD: 'postgres',
    });
    assert.equal(problems.length, 2);
});

test('does not treat loopback / embedded postgres as a credential problem', () => {
    assert.equal(usesEmbeddedLoopbackPostgres({ DUCKLAKE_PG_HOST: '127.0.0.1' }), true);
    assert.equal(usesEmbeddedLoopbackPostgres({ EMBEDDED_POSTGRES: 'auto', DUCKLAKE_PG_HOST: '127.0.0.1' }), true);
    assert.equal(usesEmbeddedLoopbackPostgres({ DUCKLAKE_PG_HOST: 'db' }), false);
    assert.deepEqual(devDefaultProblems({
        DUCKLAKE_PG_HOST: '127.0.0.1',
        DUCKLAKE_PG_PASSWORD: 'postgres',
    }), []);
    assert.deepEqual(devDefaultProblems({
        EMBEDDED_POSTGRES: '1',
        DUCKLAKE_PG_HOST: 'db',
        DUCKLAKE_PG_PASSWORD: 'postgres',
    }), []);
});

test('warns and continues by default instead of throwing', () => {
    const env = {
        API_KEYS: DEV_TEST_API_KEY,
        DUCKLAKE_PG_HOST: 'db',
        DUCKLAKE_PG_PASSWORD: 'postgres',
    };
    const warnings = [];
    const problems = warnDevDefaults(env, (msg) => warnings.push(msg));
    assert.equal(problems.length, 2);
    assert.equal(warnings.length, 1);
    assert.match(warnings[0], /\[Security\] WARNING:/);
    assert.doesNotThrow(() => assertDevDefaultsAllowed(env));
});

test('default container env does not throw without ICHIBI_ALLOW_DEV_DEFAULTS', () => {
    assert.doesNotThrow(() => assertDevDefaultsAllowed({
        DUCKLAKE_PG_HOST: '127.0.0.1',
        DUCKLAKE_PG_PASSWORD: 'postgres',
        EMBEDDED_POSTGRES: 'auto',
    }));
    assert.doesNotThrow(() => assertDevDefaultsAllowed({
        API_KEYS: 'change-me',
        DUCKLAKE_PG_HOST: '127.0.0.1',
        DUCKLAKE_PG_PASSWORD: 'postgres',
    }));
});

test('strict mode refuses the published test key and a remote default password', () => {
    assert.throws(
        () => assertDevDefaultsAllowed({
            ICHIBI_STRICT_CREDENTIALS: '1',
            API_KEYS: DEV_TEST_API_KEY,
        }),
        /ICHIBI_STRICT_CREDENTIALS/,
    );
    assert.throws(
        () => assertDevDefaultsAllowed({
            ICHIBI_STRICT_CREDENTIALS: '1',
            DUCKLAKE_PG_HOST: 'db',
            DUCKLAKE_PG_PASSWORD: 'postgres',
        }),
        /default "postgres"/,
    );
});

test('strict mode still allows loopback postgres with the default password', () => {
    assert.doesNotThrow(() => assertDevDefaultsAllowed({
        ICHIBI_STRICT_CREDENTIALS: '1',
        DUCKLAKE_PG_HOST: '127.0.0.1',
        DUCKLAKE_PG_PASSWORD: 'postgres',
    }));
});

test('allows defaults when the allow flag is set', () => {
    assert.deepEqual(devDefaultProblems({
        ICHIBI_ALLOW_DEV_DEFAULTS: '1',
        API_KEYS: DEV_TEST_API_KEY,
        DUCKLAKE_PG_HOST: 'db',
        DUCKLAKE_PG_PASSWORD: 'postgres',
    }), []);
});

test('allows unique credentials without any flag', () => {
    assert.deepEqual(devDefaultProblems({
        API_KEYS: 'prod-key',
        DUCKLAKE_PG_HOST: 'db',
        DUCKLAKE_PG_PASSWORD: 's3cret',
    }), []);
});

console.log(`\n${passed} passed, ${failed} failed`);
if (failed) process.exit(1);
