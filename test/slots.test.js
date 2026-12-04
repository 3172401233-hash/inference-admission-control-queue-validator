import { test } from 'node:test';
import assert from 'node:assert/strict';
import { SlotLedger } from '../src/slots.js';

test('slot 账本：占用与释放严格配对，取消不留下泄漏', () => {
  const ledger = new SlotLedger();
  ledger.addReplica('r1', 2);

  assert.equal(ledger.acquire('req-1', 'r1'), 'r1:0');
  assert.equal(ledger.acquire('req-2', 'r1'), 'r1:1');
  assert.equal(ledger.acquire('req-3', 'r1'), null);
  assert.equal(ledger.freeSlots(), 0);

  assert.equal(ledger.release('req-1'), 'r1:0');
  assert.equal(ledger.acquire('req-3', 'r1'), 'r1:0');
  assert.equal(ledger.release('req-2'), 'r1:1');
  assert.equal(ledger.release('req-3'), 'r1:0');

  const audit = ledger.audit([
    { id: 'req-1' },
    { id: 'req-2' },
    { id: 'req-3' },
  ]);
  assert.equal(audit.balanced, true);
  assert.equal(audit.acquiredCount, 3);
  assert.equal(audit.releasedCount, 3);
  assert.equal(audit.heldCount, 0);
});

test('slot 账本：终态请求仍持有 slot 时报告泄漏', () => {
  const ledger = new SlotLedger();
  ledger.addReplica('r1', 1);
  ledger.acquire('req-1', 'r1');

  const audit = ledger.audit([{ id: 'req-1' }]);
  assert.equal(audit.balanced, false);
  assert.deepEqual(audit.leakedHeld, [{ slotId: 'r1:0', requestId: 'req-1' }]);
});

test('slot 账本：拒绝重复准入和不存在的副本', () => {
  const ledger = new SlotLedger();
  ledger.addReplica('r1', 2);
  ledger.acquire('req-1', 'r1');

  assert.throws(() => ledger.acquire('req-1', 'r1'), /禁止重复准入/);
  assert.throws(() => ledger.acquire('req-2', 'rX'), /不存在或已下线/);
  assert.throws(() => ledger.addReplica('r1', 1), /已存在/);
});

test('slot 账本：副本下线后其 slot 不再可分配，悬空持有者被审计', () => {
  const ledger = new SlotLedger();
  ledger.addReplica('r1', 1);
  ledger.acquire('req-1', 'r1');
  ledger.removeReplica('r1');

  assert.throws(() => ledger.acquire('req-2', 'r1'), /不存在或已下线/);
  const audit = ledger.audit([]);
  assert.deepEqual(audit.orphanHeld, ['r1:0']);
  assert.equal(audit.balanced, false);
});
