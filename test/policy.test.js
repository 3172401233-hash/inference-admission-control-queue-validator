import { test } from 'node:test';
import assert from 'node:assert/strict';
import { compareRequests, fairShareQuota, selectNext } from '../src/policy.js';

function makeRequest(id, overrides = {}) {
  return {
    id,
    tenant: `tenant-${id}`,
    priority: 1,
    arrivedAt: 0,
    deadline: 10,
    ...overrides,
  };
}

test('策略：优先级优先，其次 FIFO 与 EDF', () => {
  const low = makeRequest('low', { priority: 2 });
  const high = makeRequest('high', { priority: 0 });
  assert.ok(compareRequests(high, low) < 0);

  const first = makeRequest('first', { arrivedAt: 0 });
  const second = makeRequest('second', { arrivedAt: 2 });
  assert.ok(compareRequests(first, second) < 0);

  const tight = makeRequest('tight', { arrivedAt: 0, deadline: 2 });
  const relaxed = makeRequest('relaxed', { arrivedAt: 0, deadline: 8 });
  assert.ok(compareRequests(tight, relaxed) < 0);
  const twin = makeRequest('tight', { arrivedAt: 0, deadline: 2 });
  assert.equal(compareRequests(tight, { ...twin }), 0);
});

test('策略：公平份额配额随在线租户数变化且至少为 1', () => {
  assert.equal(fairShareQuota(6, 3), 2);
  assert.equal(fairShareQuota(5, 10), 1);
  assert.equal(fairShareQuota(4, 0), 4);
});

test('策略：租户达到公平份额后被跳过，配额内请求正常准入', () => {
  const waiting = [
    makeRequest('a1', { tenant: 'a', priority: 0 }),
    makeRequest('a2', { tenant: 'a', priority: 0, arrivedAt: 1 }),
    makeRequest('b1', { tenant: 'b', priority: 2 }),
  ];
  const inFlight = new Map([['a', 1]]);
  const next = selectNext(waiting, 0, inFlight, 2, ['a', 'b']);
  assert.equal(next.id, 'b1');

  const unrestricted = selectNext(waiting, 0, new Map(), 10, ['a', 'b']);
  assert.equal(unrestricted.id, 'a1');
});

test('策略：超过死线的请求不会被选中', () => {
  const waiting = [makeRequest('late', { arrivedAt: 0, deadline: 3 })];
  assert.equal(selectNext(waiting, 3, new Map(), 2, ['tenant-late']), null);
  assert.equal(selectNext(waiting, 2, new Map(), 2, ['tenant-late'])?.id, 'late');
});
