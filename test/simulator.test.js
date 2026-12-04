import { test } from 'node:test';
import assert from 'node:assert/strict';
import { runScenario } from '../src/simulator.js';

function byId(report, requestId) {
  const request = report.requests.find((item) => item.id === requestId);
  assert.ok(request, `报告中缺少请求 ${requestId}`);
  return request;
}

function enqueue(at, requestId, tenant, priority, duration, deadline, extra = {}) {
  return { at, type: 'enqueue', requestId, tenant, priority, duration, deadline, ...extra };
}

test('并发准入：同一时刻多租户多优先级请求按分层顺序占用 slot', () => {
  const report = runScenario({
    replicas: [{ id: 'r1', slots: 2 }],
    events: [
      enqueue(0, 'hi-1', 'tenant-a', 0, 4, 20),
      enqueue(0, 'low-1', 'tenant-b', 2, 4, 20),
      enqueue(0, 'hi-2', 'tenant-c', 1, 4, 20),
      enqueue(0, 'low-2', 'tenant-d', 2, 4, 20),
    ],
  });

  assert.equal(byId(report, 'hi-1').firstAdmittedAt, 0);
  assert.equal(byId(report, 'hi-2').firstAdmittedAt, 0);
  assert.equal(byId(report, 'low-1').firstAdmittedAt, 4);
  assert.equal(byId(report, 'low-2').firstAdmittedAt, 4);
  assert.equal(report.peakQueueDepth, 4);
  assert.equal(report.slotLeaks.balanced, true);
});

test('公平份额：单租户不能独占 slot，其他租户完成后再回收余量', () => {
  const report = runScenario({
    replicas: [{ id: 'r1', slots: 2 }],
    events: [
      enqueue(0, 'a1', 'tenant-a', 0, 2, 20),
      enqueue(0, 'a2', 'tenant-a', 0, 6, 20),
      enqueue(0, 'b1', 'tenant-b', 1, 3, 20),
    ],
  });

  assert.equal(byId(report, 'a1').firstAdmittedAt, 0);
  assert.equal(byId(report, 'b1').firstAdmittedAt, 0);
  assert.equal(byId(report, 'a2').firstAdmittedAt, 2);
  assert.equal(byId(report, 'a2').status, 'completed');
  assert.equal(report.slotLeaks.balanced, true);
});

test('取消：运行中请求取消后立即释放 slot，等待请求立刻补位且无泄漏', () => {
  const report = runScenario({
    replicas: [{ id: 'r1', slots: 1 }],
    events: [
      enqueue(0, 'running', 'tenant-a', 0, 10, 20),
      enqueue(0, 'waiting', 'tenant-b', 1, 2, 20),
      { at: 3, type: 'cancel', requestId: 'running' },
    ],
  });

  const running = byId(report, 'running');
  const waiting = byId(report, 'waiting');
  assert.equal(running.status, 'canceled');
  assert.equal(running.releaseReason, 'canceled-while-running');
  assert.equal(running.releasedAt, 3);
  assert.equal(running.lastSlotId, 'r1:0');
  assert.equal(waiting.firstAdmittedAt, 3);
  assert.equal(waiting.status, 'completed');
  assert.equal(report.slotLeaks.balanced, true);
  assert.equal(report.slotLeaks.heldCount, 0);
});

test('取消：队列中请求取消不占用任何 slot', () => {
  const report = runScenario({
    replicas: [{ id: 'r1', slots: 1 }],
    events: [
      enqueue(0, 'running', 'tenant-a', 0, 10, 20),
      enqueue(0, 'queued', 'tenant-b', 1, 2, 20),
      { at: 2, type: 'cancel', requestId: 'queued' },
    ],
  });

  const queued = byId(report, 'queued');
  assert.equal(queued.status, 'canceled');
  assert.equal(queued.releaseReason, 'canceled-while-queued');
  assert.equal(queued.admissions.length, 0);
  assert.equal(report.slotLeaks.balanced, true);
});

test('死线等待：超时请求被驱逐，所属租户进入饥饿名单，slot 不被僵尸占用', () => {
  const report = runScenario({
    replicas: [{ id: 'r1', slots: 1 }],
    events: [
      enqueue(0, 'long', 'tenant-a', 0, 10, 20),
      enqueue(0, 'starved', 'tenant-b', 2, 1, 3),
    ],
  });

  const starved = byId(report, 'starved');
  assert.equal(starved.status, 'expired');
  assert.equal(starved.expiredAt, 3);
  assert.equal(starved.admissions.length, 0);
  assert.deepEqual(
    report.starvedTenants.map((item) => item.tenant),
    ['tenant-b'],
  );
  assert.equal(report.slotLeaks.balanced, true);
});

test('扩容：队列状态迁移到新副本 slot，迁移顺序记录在恢复顺序中', () => {
  const report = runScenario({
    replicas: [{ id: 'r1', slots: 1 }],
    events: [
      enqueue(0, 'a1', 'tenant-a', 0, 10, 20),
      enqueue(0, 'b1', 'tenant-b', 1, 2, 20),
      enqueue(0, 'c1', 'tenant-c', 2, 2, 20),
      { at: 4, type: 'scaleOut', replicaId: 'r2', slots: 2 },
    ],
  });

  assert.equal(byId(report, 'b1').firstAdmittedAt, 4);
  assert.equal(byId(report, 'c1').firstAdmittedAt, 4);
  assert.equal(byId(report, 'b1').admissions[0].replicaId, 'r2');
  assert.deepEqual(
    report.recoveryOrder.map((item) => item.requestId),
    ['b1', 'c1'],
  );
  assert.deepEqual(
    report.recoveryOrder.map((item) => item.reason),
    ['scale-migration', 'scale-migration'],
  );
  assert.equal(report.totalSlots, 3);
  assert.equal(report.slotLeaks.balanced, true);
});

test('故障与恢复：故障副本上的请求回队，扩容后按优先级重新准入', () => {
  const report = runScenario({
    replicas: [{ id: 'r1', slots: 1 }],
    events: [
      enqueue(0, 'a1', 'tenant-a', 0, 10, 40),
      { at: 3, type: 'failure', replicaId: 'r1' },
      enqueue(4, 'b1', 'tenant-b', 0, 2, 40),
      { at: 5, type: 'scaleOut', replicaId: 'r2', slots: 1 },
    ],
  });

  const interrupted = byId(report, 'a1');
  assert.equal(interrupted.interruptCount, 1);
  assert.equal(interrupted.status, 'completed');
  assert.deepEqual(
    interrupted.admissions.map((item) => item.replicaId),
    ['r1', 'r2'],
  );
  assert.equal(interrupted.admissions[1].reason, 're-admitted');
  assert.equal(interrupted.releasedAt, 10);

  assert.deepEqual(
    report.recoveryOrder.map((item) => `${item.requestId}:${item.reason}`),
    ['a1:interrupted', 'a1:re-admitted'],
  );
  assert.equal(report.totalSlots, 1);
  assert.equal(report.slotLeaks.balanced, true);
});

test('综合场景：取消释放、死线驱逐、扩容迁移与故障重准入同时成立', () => {
  const report = runScenario({
    starvationThreshold: 6,
    replicas: [{ id: 'r1', slots: 2 }],
    events: [
      enqueue(0, 'a1', 'tenant-a', 0, 10, 40),
      enqueue(0, 'b1', 'tenant-b', 1, 10, 40),
      enqueue(0, 'a2', 'tenant-a', 1, 4, 40),
      enqueue(0, 'slow', 'tenant-c', 2, 2, 2),
      enqueue(0, 'd1', 'tenant-d', 2, 3, 40),
      enqueue(0, 'd2', 'tenant-d', 2, 3, 40),
      { at: 1, type: 'cancel', requestId: 'a2' },
      { at: 2, type: 'scaleOut', replicaId: 'r2', slots: 2 },
      { at: 6, type: 'failure', replicaId: 'r1' },
      { at: 7, type: 'scaleOut', replicaId: 'r3', slots: 1 },
    ],
  });

  assert.equal(byId(report, 'a2').status, 'canceled');
  assert.equal(byId(report, 'slow').status, 'expired');
  assert.ok(byId(report, 'a1').interruptCount >= 1 || byId(report, 'b1').interruptCount >= 1);
  assert.ok(report.recoveryOrder.some((item) => item.reason === 're-admitted'));
  assert.ok(report.recoveryOrder.some((item) => item.reason === 'scale-migration'));
  assert.deepEqual(
    report.starvedTenants.map((item) => item.tenant),
    ['tenant-c'],
  );
  assert.equal(report.slotLeaks.balanced, true);
  assert.equal(report.slotLeaks.leakedHeld.length, 0);
});

test('非法输入：重复请求 ID、非法死线和冲突副本 ID 被拒绝', () => {
  assert.throws(
    () =>
      runScenario({
        replicas: [{ id: 'r1', slots: 1 }],
        events: [
          enqueue(0, 'x', 'tenant-a', 0, 1, 0),
        ],
      }),
    /死线必须是正整数/,
  );
  assert.throws(
    () =>
      runScenario({
        replicas: [{ id: 'r1', slots: 1 }],
        events: [
          enqueue(0, 'x', 'tenant-a', 0, 1, 2),
          enqueue(1, 'x', 'tenant-b', 0, 1, 2),
        ],
      }),
    /请求 ID 缺失或重复/,
  );
  assert.throws(
    () =>
      runScenario({
        replicas: [{ id: 'r1', slots: 1 }],
        events: [{ at: 1, type: 'scaleOut', replicaId: 'r1', slots: 1 }],
      }),
    /冲突/,
  );
});
