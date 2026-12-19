/**
 * Keep the published version strings in lockstep. package.json is the source
 * of truth; package-lock.json, swagger.yaml, and the README title must match.
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';

const root = new URL('..', import.meta.url);
const read = (rel) => fs.readFileSync(new URL(rel, root), 'utf8');

let passed = 0, failed = 0;
async function test(name, fn) {
    try { await fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.message}`); }
}

function requireMatch(text, re, label) {
    const match = text.match(re);
    assert.ok(match, `could not find a version in ${label}`);
    return match[1];
}

async function run() {
    console.log('\n▸ version-sync: package.json, lockfile, swagger, README');

    const pkg = JSON.parse(read('package.json'));
    const lock = JSON.parse(read('package-lock.json'));
    const swaggerVersion = requireMatch(read('swagger.yaml'), /^  version:\s*(\S+)\s*$/m, 'swagger.yaml');
    const readmeTitleVersion = requireMatch(
        read('README.md'),
        /^# ichibi-lake Gateway v(\S+)\s*$/m,
        'README.md title',
    );

    await test('package.json has a version string', () => {
        assert.equal(typeof pkg.version, 'string');
        assert.ok(pkg.version.length > 0, 'package.json version is empty');
    });

    await test('package-lock.json root version matches package.json', () => {
        assert.equal(lock.version, pkg.version);
    });

    await test('package-lock.json packages[""].version matches package.json', () => {
        assert.equal(lock.packages?.['']?.version, pkg.version);
    });

    await test('swagger.yaml info.version matches package.json', () => {
        assert.equal(swaggerVersion, pkg.version);
    });

    await test('README.md title matches package.json', () => {
        assert.equal(readmeTitleVersion, pkg.version);
    });
}

run().then(() => {
    console.log('\n─── version-sync unit tests ───');
    console.log(`  passed: ${passed}`);
    console.log(`  failed: ${failed}`);
    if (failed > 0) process.exit(1);
}).catch((err) => { console.error(err); process.exit(1); });
