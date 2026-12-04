/**
 * 分层准入调度策略（纯函数，无 I/O）。
 *
 * 排序规则：
 *   1. 优先级数值越小越优先（0 为最高优先级）；
 *   2. 同优先级按到达时间 FIFO；
 *   3. 再按绝对死线（arrivedAt + deadline）EDF；
 *   4. 最后用请求 ID 保证确定性。
 *
 * 公平份额：每个在线租户的配额 = floor(总 slot / 在线租户数)，
 * 配额至少为 1；占用已达配额的租户本轮被跳过，
 * 剩余空闲 slot 在下一轮调度中按同一顺序回收利用，避免低优先级长期饥饿。
 */
export function compareRequests(left, right) {
  if (left.priority !== right.priority) return left.priority - right.priority;
  if (left.arrivedAt !== right.arrivedAt) return left.arrivedAt - right.arrivedAt;
  const leftDeadline = left.arrivedAt + left.deadline;
  const rightDeadline = right.arrivedAt + right.deadline;
  if (leftDeadline !== rightDeadline) return leftDeadline - rightDeadline;
  return left.id < right.id ? -1 : left.id > right.id ? 1 : 0;
}

export function fairShareQuota(totalSlots, activeTenantCount) {
  if (activeTenantCount <= 0) return totalSlots;
  return Math.max(1, Math.floor(totalSlots / activeTenantCount));
}

/**
 * 选出下一个可准入请求。
 * @param {Array} waiting 等待队列（元素为请求记录）
 * @param {number} now 当前时间
 * @param {Map<string, number>} inFlightByTenant 各租户在途（运行中）请求数
 * @param {number} totalSlots 当前在线 slot 总数
 * @param {Array<string>} activeTenants 当前有等待或在途请求的租户
 * @returns {object|null}
 */
export function selectNext(waiting, now, inFlightByTenant, totalSlots, activeTenants) {
  const live = waiting
    .filter((request) => now < request.arrivedAt + request.deadline)
    .sort(compareRequests);
  if (live.length === 0) return null;

  const quota = fairShareQuota(totalSlots, activeTenants.length);
  const eligible = live.filter((request) => {
    const inFlight = inFlightByTenant.get(request.tenant) ?? 0;
    return inFlight < quota;
  });
  return eligible[0] ?? null;
}
