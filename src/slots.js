/**
 * SlotLedger：推理副本（replica）slot 的纯内存账本。
 *
 * 只记录 slot 的占用/释放关系，不发起任何推理调用。
 * 每个 slot 以 `replicaId:slotIndex` 作为唯一标识。
 */
export class SlotLedger {
  constructor() {
    this.replicas = new Map();
    this.holders = new Map();
    this.acquiredCount = 0;
    this.releasedCount = 0;
  }

  addReplica(replicaId, slots) {
    if (this.replicas.has(replicaId)) {
      throw new Error(`副本 ${replicaId} 已存在`);
    }
    if (!Number.isInteger(slots) || slots <= 0) {
      throw new Error(`副本 ${replicaId} 的 slot 数必须为正整数`);
    }
    this.replicas.set(replicaId, { id: replicaId, slots, online: true });
  }

  removeReplica(replicaId) {
    const replica = this.#requireOnlineReplica(replicaId);
    replica.online = false;
    this.replicas.delete(replicaId);
  }

  totalSlots() {
    let total = 0;
    for (const replica of this.replicas.values()) total += replica.slots;
    return total;
  }

  freeSlots() {
    let free = 0;
    for (const replica of this.replicas.values()) {
      for (let index = 0; index < replica.slots; index += 1) {
        if (!this.holders.has(`${replica.id}:${index}`)) free += 1;
      }
    }
    return free;
  }

  acquire(requestId, replicaId) {
    this.#requireOnlineReplica(replicaId);
    if ([...this.holders.values()].includes(requestId)) {
      throw new Error(`请求 ${requestId} 已占用 slot，禁止重复准入`);
    }
    const replica = this.replicas.get(replicaId);
    for (let index = 0; index < replica.slots; index += 1) {
      const slotId = `${replicaId}:${index}`;
      if (!this.holders.has(slotId)) {
        this.holders.set(slotId, requestId);
        this.acquiredCount += 1;
        return slotId;
      }
    }
    return null;
  }

  release(requestId) {
    for (const [slotId, holder] of this.holders.entries()) {
      if (holder === requestId) {
        this.holders.delete(slotId);
        this.releasedCount += 1;
        return slotId;
      }
    }
    return null;
  }

  holderCount() {
    return this.holders.size;
  }

  slotOf(requestId) {
    for (const [slotId, holder] of this.holders.entries()) {
      if (holder === requestId) return slotId;
    }
    return null;
  }

  /**
   * slot 泄漏审计：
   * - 已终态（completed/canceled/expired）的请求仍持有 slot => leakedHeld
   * - 持有者指向已不存在副本的 slot => orphanHeld（悬空引用）
   * - 空闲 slot 属于正常容量，不计为泄漏
   */
  audit(terminalRequests) {
    const leakedHeld = [];
    const terminalIds = new Set(terminalRequests.map((request) => request.id));
    for (const [slotId, holder] of this.holders.entries()) {
      if (terminalIds.has(holder)) {
        leakedHeld.push({ slotId, requestId: holder });
      }
    }

    const validSlots = new Set();
    for (const replica of this.replicas.values()) {
      for (let index = 0; index < replica.slots; index += 1) {
        validSlots.add(`${replica.id}:${index}`);
      }
    }
    const orphanHeld = [...this.holders.keys()].filter((slotId) => !validSlots.has(slotId));

    return {
      leakedHeld,
      orphanHeld,
      acquiredCount: this.acquiredCount,
      releasedCount: this.releasedCount,
      heldCount: this.holders.size,
      balanced:
        leakedHeld.length === 0 &&
        orphanHeld.length === 0 &&
        this.acquiredCount === this.releasedCount + this.holders.size,
    };
  }

  #requireOnlineReplica(replicaId) {
    const replica = this.replicas.get(replicaId);
    if (!replica || !replica.online) {
      throw new Error(`副本 ${replicaId} 不存在或已下线`);
    }
    return replica;
  }
}
