/**
 * Startup smoke test: every src module loads, and the gateway boots far
 * enough to listen when given the published image's default container env
 * (loopback Postgres, password "postgres", no ICHIBI_ALLOW_DEV_DEFAULTS).
 */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readdirSync, statSync } from 'node:fs';
import { createServer } from 'node:net';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { assertDevDefaultsAllowed } from '../src/dev-defaults.js';

const root = fileURLToPath(new URL('..', import.meta.url));

let passed = 0, failed = 0;
async function test(name, fn) {
    try { await fn(); passed++; console.log(`  ✓ ${name}`); }
    catch (err) { failed++; console.error(`  ✗ ${name}\n    ${err.stack || err.message}`); }
}

function walkJs(dir, acc = []) {
    for (const name of readdirSync(dir)) {
        const path = join(dir, name);
        if (statSync(path).isDirectory()) walkJs(path, acc);
        else if (path.endsWith('.js')) acc.push(path);
    }
    return acc;
}

function freePort() {
    return new Promise((resolve, reject) => {
        const server = createServer();
        server.listen(0, '127.0.0.1', () => {
            const { port } = server.address();
            server.close((err) => (err ? reject(err) : resolve(port)));
        });
        server.on('error', reject);
    });
}

function waitForListen(child, timeoutMs) {
    return new Promise((resolve, reject) => {
        let output = '';
        const timer = setTimeout(() => {
            reject(new Error(`gateway did not listen within ${timeoutMs}ms\n${output}`));
        }, timeoutMs);
        const onData = (chunk) => {
            output += chunk.toString();
            if (output.includes('ichibi-lake server listening')) {
                clearTimeout(timer);
                child.stdout.off('data', onData);
                child.stderr.off('data', onData);
                resolve(output);
            }
        };
        child.stdout.on('data', onData);
        child.stderr.on('data', onData);
        child.on('exit', (code, signal) => {
            clearTimeout(timer);
            reject(new Error(`gateway exited before listen (code=${code} signal=${signal})\n${output}`));
        });
    });
}

async function stopChild(child) {
    if (child.exitCode !== null || child.signalCode) return;
    child.kill('SIGTERM');
    await new Promise((resolve) => {
        const timer = setTimeout(() => {
            child.kill('SIGKILL');
            resolve();
        }, 3000);
        child.on('exit', () => {
            clearTimeout(timer);
            resolve();
        });
    });
}

console.log('\n▸ startup-smoke: module load and default container boot');

await test('every src module imports on this Node runtime', async () => {
    const files = walkJs(join(root, 'src')).filter((path) => !path.endsWith(`${join('src', 'index.js')}`)).sort();
    assert.ok(files.length > 20, 'expected to find the gateway modules');
    for (const path of files) {
        await import(pathToFileURL(path).href);
    }
});

await test('index.js dependency graph loads (console router, swagger, graphql-http)', async () => {
    const { createConsoleRouter, initConsole, loadSettingOverrides, publicBaseUrl } = await import('../src/console/index.js');
    const { createHandler } = await import('graphql-http/lib/use/express');
    const YAML = (await import('yamljs')).default;
    assert.equal(typeof createConsoleRouter, 'function');
    assert.equal(typeof initConsole, 'function');
    assert.equal(typeof loadSettingOverrides, 'function');
    assert.equal(typeof publicBaseUrl, 'function');
    assert.equal(typeof createHandler, 'function');
    const swagger = YAML.load(join(root, 'swagger.yaml'));
    assert.equal(typeof swagger, 'object');
    const router = createConsoleRouter();
    assert.equal(typeof router, 'function');
});

await test('default container env does not throw from the credential guard', () => {
    assert.doesNotThrow(() => assertDevDefaultsAllowed({
        DUCKLAKE_PG_HOST: '127.0.0.1',
        DUCKLAKE_PG_PORT: '5432',
        DUCKLAKE_PG_USER: 'postgres',
        DUCKLAKE_PG_PASSWORD: 'postgres',
        DUCKLAKE_PG_DB: 'ducklake',
        EMBEDDED_POSTGRES: 'auto',
        EMBEDDED_KAFKA: 'auto',
    }));
});

await test('src/index.js listens with the default container env and does not exit', async () => {
    const port = await freePort();
    const env = {
        ...process.env,
        PORT: String(port),
        DUCKLAKE_PG_HOST: '127.0.0.1',
        DUCKLAKE_PG_PORT: '5432',
        DUCKLAKE_PG_USER: 'postgres',
        DUCKLAKE_PG_PASSWORD: 'postgres',
        DUCKLAKE_PG_DB: 'ducklake',
        EMBEDDED_POSTGRES: 'auto',
        EMBEDDED_KAFKA: '0',
        KAFKA_BROKERS: '',
        STARTUP_ATTEMPTS: '1',
        API_KEYS: 'change-me',
    };
    delete env.ICHIBI_ALLOW_DEV_DEFAULTS;
    delete env.ICHIBI_STRICT_CREDENTIALS;

    const child = spawn(process.execPath, ['src/index.js'], {
        cwd: root,
        env,
        stdio: ['ignore', 'pipe', 'pipe'],
    });
    try {
        const output = await waitForListen(child, 10000);
        assert.equal(child.exitCode, null, `gateway exited after listen:\n${output}`);
        assert.doesNotMatch(output, /Postgres password is still the default/);
        const health = await fetch(`http://127.0.0.1:${port}/health`);
        assert.equal(health.status, 200);
        const body = await health.json();
        assert.equal(body.status, 'ok');
        const swagger = await fetch(`http://127.0.0.1:${port}/swagger.yaml`);
        assert.equal(swagger.status, 200);
        const consolePage = await fetch(`http://127.0.0.1:${port}/console/`);
        assert.ok(consolePage.status === 200 || consolePage.status === 503, `console status ${consolePage.status}`);
    } finally {
        await stopChild(child);
    }
});

console.log(`\n${passed} passed, ${failed} failed`);
if (failed) process.exit(1);
