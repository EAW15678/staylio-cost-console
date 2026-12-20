import assert from 'node:assert/strict';
import test from 'node:test';
import worker from './dashboard-proxy.js';

const env = {
  STAFF_HOST: 'staff.example.com',
  STAFF_ACCESS_AUD: 'staff-test-app',
  COST_CONSOLE_URL: 'https://metrics.example.com',
  COST_CONSOLE_TOKEN: 'synthetic-upstream-token',
};
const staff = { access: { aud: env.STAFF_ACCESS_AUD } };

test('only the configured staff host and Access application can reach the upstream', async (t) => {
  const upstream = t.mock.method(globalThis, 'fetch', () => Response.json({ rows: [] }));
  const request = new Request('https://staff.example.com/metrics/summary');
  const alternate = new Request('https://alternate.example.com/metrics/summary');
  assert.equal((await worker.fetch(request, env, {})).status, 403);
  assert.equal((await worker.fetch(request, env, { access: { aud: 'other-app' } })).status, 403);
  assert.equal((await worker.fetch(request, { ...env, STAFF_ACCESS_AUD: '' }, staff)).status, 403);
  assert.equal((await worker.fetch(alternate, env, staff)).status, 404);
  assert.equal(upstream.mock.callCount(), 0);
});

test('forwards a signed-in workflow request with private response headers', async (t) => {
  const upstream = t.mock.method(globalThis, 'fetch', () => Response.json({ workflows: [] }));
  const result = await worker.fetch(new Request('https://staff.example.com/metrics/workflows?period=7d'), env, staff);
  assert.equal(result.status, 200);
  assert.deepEqual(await result.json(), { workflows: [] });
  assert.equal(result.headers.get('Cache-Control'), 'private, no-store');
  const [url, options] = upstream.mock.calls[0].arguments;
  assert.equal(url, 'https://metrics.example.com/metrics/workflows?period=7d');
  assert.equal(options.headers.Authorization, 'Bearer synthetic-upstream-token');
  assert.equal(options.redirect, 'manual');
  assert.equal(options.headers['Cache-Control'], 'no-store');
});

test('requires the same staff Access audience on both configured hosts', async (t) => {
  const upstream = t.mock.method(globalThis, 'fetch', () => Response.json({ rows: [] }));
  const migrationEnv = { ...env, STAFF_HOSTS: 'console.staylio.ai, console.upliftstays.com' };
  for (const host of ['console.staylio.ai', 'console.upliftstays.com']) {
    const request = new Request(`https://${host}/metrics/summary`);
    assert.equal((await worker.fetch(request, migrationEnv, {})).status, 403);
    assert.equal((await worker.fetch(request, migrationEnv, { access: { aud: 'other-app' } })).status, 403);
    assert.equal((await worker.fetch(request, migrationEnv, staff)).status, 200);
  }
  const legacySetting = new Request('https://staff.example.com/metrics/summary');
  assert.equal((await worker.fetch(legacySetting, migrationEnv, staff)).status, 404);
  assert.equal(upstream.mock.callCount(), 2);
});

test('refuses missing upstream credentials and non-reporting requests', async (t) => {
  const upstream = t.mock.method(globalThis, 'fetch', () => Response.json({ rows: [] }));
  const request = new Request('https://staff.example.com/metrics/summary');
  assert.equal((await worker.fetch(request, { ...env, COST_CONSOLE_TOKEN: '' }, staff)).status, 503);
  assert.equal((await worker.fetch(new Request('https://staff.example.com/health'), env, staff)).status, 404);
  assert.equal((await worker.fetch(new Request(request, { method: 'POST' }), env, staff)).status, 405);
  assert.equal(upstream.mock.callCount(), 0);
});

test('rejects an upstream redirect without forwarding its location', async (t) => {
  const upstream = t.mock.method(globalThis, 'fetch', () => Response.redirect('https://other.example.com', 302));
  const request = new Request('https://staff.example.com/metrics/summary');
  const result = await worker.fetch(request, env, staff);
  assert.equal(result.status, 502);
  assert.equal(result.headers.get('Location'), null);
  assert.equal(upstream.mock.callCount(), 1);
});
