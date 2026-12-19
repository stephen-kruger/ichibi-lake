/**
 * Unit tests for filesystem blob path confinement (src/blobs.js).
 */
import assert from 'node:assert/strict';
import path from 'path';
import { blobFileName, blobUploadPath, isInsideBlobsRoot, resolveStoredBlobPath } from '../src/blobs.js';

let passed = 0, failed = 0;
function test(name, fn) {
    try { fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.message}`); }
}

const ROOT = path.resolve('./data/blobs-test');

console.log('\n▸ blobs: path confinement');

test('rejects . and .. ids', () => {
    assert.throws(() => blobFileName('.'), e => e.statusCode === 400);
    assert.throws(() => blobFileName('..'), e => e.statusCode === 400);
    assert.throws(() => blobUploadPath('..', ROOT), e => e.statusCode === 400);
});

test('sanitizes separators and stays inside BLOBS_PATH', () => {
    const dest = blobUploadPath('../../etc/passwd', ROOT);
    assert.equal(path.dirname(dest), ROOT);
    assert.ok(isInsideBlobsRoot(dest, ROOT));
});

test('accepts a normal id', () => {
    const dest = blobUploadPath('abc-123', ROOT);
    assert.equal(dest, path.join(ROOT, 'abc-123'));
});

test('resolveStoredBlobPath refuses paths outside BLOBS_PATH', () => {
    assert.throws(() => resolveStoredBlobPath('/etc/passwd', ROOT), e => e.statusCode === 404 && !/etc\/passwd/.test(e.message));
    assert.throws(() => resolveStoredBlobPath(path.join(ROOT, '..', 'secret'), ROOT), e => e.statusCode === 404);
});

test('resolveStoredBlobPath accepts a path inside BLOBS_PATH', () => {
    const stored = path.join(ROOT, 'ok-id');
    assert.equal(resolveStoredBlobPath(stored, ROOT), stored);
});

console.log(`\n${passed} passed, ${failed} failed`);
if (failed) process.exit(1);
