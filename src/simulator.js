import { SlotLedger } from './slots.js';
import { selectNext } from './policy.js';

/**
 * 离散事件准入控制模拟器。
 *
 * 支持事件：
 *   enqueue  新请求进入分层队列
 *   cancel   取消请求（等待中或运行中都必须立即释放 slot）
 *   scaleOut 副本扩容，等待请求按调度顺序迁移到新 slot
 *   failure  副本故障，运行请求回到队列，恢复后按顺序重新准入
 *   complete 请求正常执行结束（模拟时长到达，不调用推理引擎）
 */
export function runScenario(scenario) {
  validateScenario(scenario);

  const ledger = new SlotLedger();
  for (const replica of scenario.replicas ?? []) {
    ledger.addReplica(replica.id, replica.slots);
  }

  const requests = new Map();
  const waiting = [];
  const running = new Map();
  const completionTimers = new Map();
  const inFlightByTenant = new Map();
  const recoveryOrder = [];

  let now = 0;
  let sequence = 0;
  let peakQueueDepth = 0;
  const events = normalizeEvents(scenario.events ?? []);

  function trackTenant(tenant, delta) {
    const next = (inFlightByTenant.get(tenant) ?? 0) + delta;
    if (next <= 0) inFlightByTenant.delete(tenant);
    else inFlightByTenant.set(tenant, next);
  }

  function expireOverdue() {
    for (let index = waiting.length - 1; index >= 0; index -= 1) {
      const request = waiting[index];
      if (now >= request.arrivedAt + request.deadline) {
        waiting.splice(index, 1);
        request.status = 'expired';
        request.expiredAt = now;
        request.waitedMs = now - request.arrivedAt;
      }
    }
  }

  function schedule(reason) {
    let guard = 0;
    while (ledger.freeSlots() > 0 && waiting.length > 0) {
      guard += 1;
      if (guard > requests.size + 1) {
        throw new Error('调度循环异常：无法推进队列');
      }

      expireOverdue();
      if (waiting.length === 0) break;

      const activeTenants = [
        ...new Set([
          ...waiting.map((request) => request.tenant),
          ...inFlightByTenant.keys(),
        ]),
      ].sort();
      const request = selectNext(
        waiting,
        now,
        inFlightByTenant,
        ledger.totalSlots(),
        activeTenants,
      );
      if (!request) break;

      const replicaId = pickReplica(ledger, request.preferredReplica);
      const slotId = ledger.acquire(request.id, replicaId);
      if (!slotId) break;

      const queueIndex = waiting.findIndex((item) => item.id === request.id);
      waiting.splice(queueIndex, 1);

      const reAdmitted = request.interruptCount > 0;
      const admittedAt = now;
      request.admissions.push({
        at: admittedAt,
        slotId,
        replicaId,
        reason: reAdmitted ? 're-admitted' : reason,
      });
      request.status = 'running';
      if (request.firstAdmittedAt === undefined) {
        request.firstAdmittedAt = admittedAt;
        request.waitedMs = admittedAt - request.arrivedAt;
      }
      running.set(request.id, request);
      trackTenant(request.tenant, 1);

      if (reAdmitted || reason === 'scale-migration') {
        recoveryOrder.push({
          requestId: request.id,
          tenant: request.tenant,
          priority: request.priority,
          at: admittedAt,
          slotId,
          replicaId,
          reason: reAdmitted ? 're-admitted' : 'scale-migration',
        });
      }

      const completesAt = now + request.duration;
      completionTimers.set(request.id, completesAt);
      events.push({
        at: completesAt,
        seq: sequence++,
        type: 'complete',
        requestId: request.id,
      });
      sortEvents(events);
    }
  }

  function handleCompletion(requestId) {
    const request = running.get(requestId);
    if (!request) return;
    const slotId = ledger.release(requestId);
    completionTimers.delete(requestId);
    running.delete(requestId);
    trackTenant(request.tenant, -1);
    request.status = 'completed';
    request.releasedAt = now;
    request.releaseReason = 'completed';
    request.lastSlotId = slotId;
  }

  function handleCancel(requestId) {
    const request = requests.get(requestId);
    if (!request || isTerminal(request.status)) return;

    const waitingIndex = waiting.findIndex((item) => item.id === requestId);
    if (waitingIndex >= 0) {
      waiting.splice(waitingIndex, 1);
      request.status = 'canceled';
      request.canceledAt = now;
      request.waitedMs = now - request.arrivedAt;
      request.releaseReason = 'canceled-while-queued';
      return;
    }

    if (running.has(requestId)) {
      const slotId = ledger.release(requestId);
      completionTimers.delete(requestId);
      running.delete(requestId);
      trackTenant(request.tenant, -1);
      request.status = 'canceled';
      request.canceledAt = now;
      request.releasedAt = now;
      request.releaseReason = 'canceled-while-running';
      request.lastSlotId = slotId;
    }
  }

  function handleFailure(replicaId) {
    if (!ledger.replicas.has(replicaId)) return;

    const interrupted = [...running.values()].filter(
      (request) => request.admissions.at(-1).replicaId === replicaId,
    );
    for (const request of interrupted) {
      ledger.release(request.id);
      completionTimers.delete(request.id);
      running.delete(request.id);
      trackTenant(request.tenant, -1);
      request.interruptCount += 1;
      request.interruptions.push({ at: now, replicaId });
      request.releasedAt = now;
      request.releaseReason = 'replica-failure';
      request.status = 'queued';
      waiting.push(request);
      recoveryOrder.push({
        requestId: request.id,
        tenant: request.tenant,
        priority: request.priority,
        at: now,
        slotId: null,
        replicaId,
        reason: 'interrupted',
      });
    }
    ledger.removeReplica(replicaId);
  }

  sortEvents(events);
  while (events.length > 0) {
    const at = events[0].at;
    now = Math.max(now, at);
    const sameTick = events.filter((event) => event.at === now);
    for (const event of sameTick) events.splice(events.indexOf(event), 1);

    for (const event of sameTick.sort((left, right) => left.seq - right.seq)) {
      if (event.type === 'complete') {
        handleCompletion(event.requestId);
      } else if (event.type === 'enqueue') {
        const request = {
          id: event.requestId,
          tenant: event.tenant,
          priority: event.priority,
          duration: event.duration,
          deadline: event.deadline,
          arrivedAt: now,
          status: 'queued',
          admissions: [],
          interruptions: [],
          interruptCount: 0,
          waitedMs: 0,
          preferredReplica: event.preferredReplica,
        };
        requests.set(request.id, request);
        waiting.push(request);
        peakQueueDepth = Math.max(peakQueueDepth, waiting.length);
        events.push({
          at: now + request.deadline,
          seq: sequence++,
          type: 'deadline',
          requestId: request.id,
        });
        sortEvents(events);
      } else if (event.type === 'cancel') {
        handleCancel(event.requestId);
      } else if (event.type === 'failure') {
        handleFailure(event.replicaId);
      } else if (event.type === 'scaleOut') {
        ledger.addReplica(event.replicaId, event.slots);
      } else if (event.type === 'deadline') {
        const request = requests.get(event.requestId);
        if (request && request.status === 'queued') {
          const index = waiting.findIndex((item) => item.id === event.requestId);
          if (index >= 0) {
            waiting.splice(index, 1);
            request.status = 'expired';
            request.expiredAt = now;
            request.waitedMs = now - request.arrivedAt;
          }
        }
      }
    }

    expireOverdue();
    const hadScaleOrFailure = sameTick.some(
      (event) => event.type === 'scaleOut' || event.type === 'failure',
    );
    schedule(hadScaleOrFailure ? 'scale-migration' : 'admission');
  }

  for (const request of requests.values()) {
    if (request.status === 'queued') {
      request.status = 'expired';
      request.expiredAt = now;
      request.waitedMs = now - request.arrivedAt;
    }
  }

  const terminalRequests = [...requests.values()].filter((request) =>
    isTerminal(request.status),
  );
  const leaks = ledger.audit(terminalRequests);

  const tenantStats = new Map();
  for (const request of requests.values()) {
    if (!tenantStats.has(request.tenant)) {
      tenantStats.set(request.tenant, {
        tenant: request.tenant,
        submitted: 0,
        admitted: 0,
        expired: 0,
        canceled: 0,
        maxWaitMs: 0,
      });
    }
    const stats = tenantStats.get(request.tenant);
    stats.submitted += 1;
    if (request.admissions.length > 0) stats.admitted += 1;
    if (request.status === 'expired') stats.expired += 1;
    if (request.status === 'canceled') stats.canceled += 1;
    stats.maxWaitMs = Math.max(stats.maxWaitMs, request.waitedMs);
  }

  const starvationThreshold = scenario.starvationThreshold ?? Number.POSITIVE_INFINITY;
  const starvedTenants = [...tenantStats.values()]
    .filter(
      (stats) =>
        stats.expired > 0 ||
        stats.maxWaitMs >= starvationThreshold,
    )
    .map((stats) => ({
      tenant: stats.tenant,
      expiredRequests: stats.expired,
      maxWaitMs: stats.maxWaitMs,
    }));

  return {
    horizon: now,
    totalSlots: ledger.totalSlots(),
    peakQueueDepth,
    requests: [...requests.values()].map(serializeRequest),
    recoveryOrder,
    slotLeaks: leaks,
    starvedTenants,
    tenantStats: [...tenantStats.values()],
  };
}

function pickReplica(ledger, preferredReplica) {
  const candidates = [...ledger.replicas.values()].filter((replica) => {
    for (let index = 0; index < replica.slots; index += 1) {
      if (!ledger.holders.has(`${replica.id}:${index}`)) return true;
    }
    return false;
  });
  if (preferredReplica && candidates.some((replica) => replica.id === preferredReplica)) {
    return preferredReplica;
  }
  candidates.sort((left, right) => left.id.localeCompare(right.id));
  return candidates[0]?.id ?? null;
}

function serializeRequest(request) {
  return {
    id: request.id,
    tenant: request.tenant,
    priority: request.priority,
    arrivedAt: request.arrivedAt,
    deadline: request.deadline,
    duration: request.duration,
    status: request.status,
    firstAdmittedAt: request.firstAdmittedAt ?? null,
    waitedMs: request.waitedMs,
    releasedAt: request.releasedAt ?? null,
    releaseReason: request.releaseReason ?? null,
    canceledAt: request.canceledAt ?? null,
    expiredAt: request.expiredAt ?? null,
    interruptCount: request.interruptCount,
    admissions: request.admissions,
    interruptions: request.interruptions,
    lastSlotId: request.lastSlotId ?? null,
  };
}

function isTerminal(status) {
  return status === 'completed' || status === 'canceled' || status === 'expired';
}

function sortEvents(events) {
  events.sort((left, right) => left.at - right.at || left.seq - right.seq);
}

function normalizeEvents(rawEvents) {
  return rawEvents.map((event, index) => ({ ...event, seq: index }));
}

function validateScenario(scenario) {
  if (!scenario || typeof scenario !== 'object') {
    throw new Error('scenario 必须是对象');
  }
  const replicaIds = new Set();
  for (const replica of scenario.replicas ?? []) {
    if (!replica.id || replicaIds.has(replica.id)) {
      throw new Error('副本 ID 缺失或重复');
    }
    replicaIds.add(replica.id);
  }
  const requestIds = new Set();
  for (const event of scenario.events ?? []) {
    if (!Number.isInteger(event.at) || event.at < 0) {
      throw new Error('事件时间必须是非负整数');
    }
    if (event.type === 'enqueue') {
      if (!event.requestId || requestIds.has(event.requestId)) {
        throw new Error('请求 ID 缺失或重复');
      }
      requestIds.add(event.requestId);
      if (!event.tenant) throw new Error(`请求 ${event.requestId} 缺少租户`);
      if (!Number.isInteger(event.priority) || event.priority < 0) {
        throw new Error(`请求 ${event.requestId} 优先级必须是非负整数`);
      }
      if (!Number.isInteger(event.duration) || event.duration <= 0) {
        throw new Error(`请求 ${event.requestId} 执行时长必须是正整数`);
      }
      if (!Number.isInteger(event.deadline) || event.deadline <= 0) {
        throw new Error(`请求 ${event.requestId} 死线必须是正整数`);
      }
    }
    if (event.type === 'cancel' && !event.requestId) {
      throw new Error('cancel 事件缺少 requestId');
    }
    if (event.type === 'failure' && !event.replicaId) {
      throw new Error('failure 事件缺少 replicaId');
    }
    if (event.type === 'scaleOut') {
      if (!event.replicaId || replicaIds.has(event.replicaId)) {
        throw new Error('扩容副本 ID 缺失或与已有副本冲突');
      }
      replicaIds.add(event.replicaId);
      if (!Number.isInteger(event.slots) || event.slots <= 0) {
        throw new Error('扩容 slot 数必须是正整数');
      }
    }
  }
}
