'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const server = require('./alert-receiver');

test('accepts firing and resolved notifications and rejects invalid requests', async t => {
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise(resolve => server.close(resolve)));
  const url = `http://127.0.0.1:${server.address().port}`;
  assert.equal((await fetch(`${url}/alerts`)).status, 404);
  assert.equal((await fetch(`${url}/alerts`, { method: 'POST', body: 'invalid' })).status, 400);
  assert.equal((await fetch(`${url}/alerts`, { method: 'POST', body: '{}' })).status, 400);
  assert.equal((await fetch(`${url}/alerts`, { method: 'POST', body: '{"alerts":[null]}' })).status, 400);
  assert.equal((await fetch(`${url}/alerts`, { method: 'POST', body: 'x'.repeat(1024 * 1024 + 1) })).status, 413);
  assert.equal((await fetch(`${url}/alerts`, { method: 'POST', body: '\u00e9'.repeat(524289) })).status, 413);
  for (const status of ['firing', 'resolved']) {
    const response = await fetch(`${url}/alerts`, {
      method: 'POST',
      body: JSON.stringify({ alerts: [{ status, labels: { alertname: 'TestAlert' } }] }),
    });
    assert.equal(response.status, 200);
  }
});
