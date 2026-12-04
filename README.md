# 推理服务准入队列验证器

面向「按租户 + 优先级分层准入队列」的本地离散事件模拟器，用来验证以下三类问题是否被正确处理：

- **取消请求仍占用 slot**：取消（无论在队列中还是运行中）必须立即释放 slot，等待请求立刻补位；
- **低优先级长期饥饿**：通过优先级排序、公平份额配额和死线（deadline）驱逐，限制单个租户独占并识别饥饿租户；
- **扩容时队列状态不迁移**：扩容副本上线后，等待请求按调度顺序迁移到新 slot；故障副本上的请求回队并在恢复后重新准入。

## 重要说明：不调用推理引擎

本项目是**纯内存的状态机模拟**，不发起任何模型推理调用：

- 没有任何网络请求、RPC、HTTP 客户端或推理 SDK 依赖；
- 请求的 `duration` 只是模拟器里的虚拟执行时长，时间到了由模拟器自动产生 `complete` 事件；
- 全部逻辑只操作本地数据结构（slot 账本、等待队列、事件堆），零第三方依赖；
- 因此可以离线、确定性地重复验证准入与释放行为，而不会触达真实推理服务。

## 运行环境

- Node.js `v24.16.0`（ESM + 内置 `node:test`，无需安装依赖）

```bash
node --test          # 运行全部测试（17 个用例）
node src/cli.js examples/scenario.json   # 运行示例场景并打印 JSON 报告
```

## 模块结构

- `src/slots.js`：`SlotLedger`，副本与 slot 的占用/释放账本，内置泄漏审计；
- `src/policy.js`：纯函数调度策略，负责分层排序、公平份额配额与死线过滤；
- `src/simulator.js`：离散事件模拟器，消费事件流并产出完整报告；
- `src/cli.js`：读取场景 JSON 并输出报告；
- `test/`：账本、策略与端到端场景测试。

## 事件输入

场景 JSON 包含初始副本 `replicas` 和按时间排序的 `events`：

| 事件 | 关键字段 | 含义 |
| --- | --- | --- |
| `enqueue` | `requestId` `tenant` `priority` `duration` `deadline` | 请求进入分层队列 |
| `cancel` | `requestId` | 取消请求，运行中则立即释放 slot |
| `scaleOut` | `replicaId` `slots` | 新副本上线，等待请求迁移到新 slot |
| `failure` | `replicaId` | 副本故障，其上请求回队等待重新准入 |

`priority` 数值越小优先级越高；`deadline` 是请求在队列中允许等待的最大时长。

## 调度语义

1. **分层排序**：优先级 → 到达时间 FIFO → 绝对死线 EDF → 请求 ID（保证确定性）；
2. **公平份额**：在线租户配额 = `floor(总 slot / 在线租户数)`（至少 1），达配额的租户本轮跳过，空闲余量在下一轮按相同顺序回收；
3. **死线等待**：每个请求在 `arrivedAt + deadline` 处有到期事件，仍在队列中则立即标记 `expired`，不会占用 slot；
4. **取消释放**：队列中取消不占 slot；运行中取消通过账本释放并唤醒调度；
5. **扩容迁移**：新 slot 立即触发调度，被准入的等待请求在 `recoveryOrder` 中记录为 `scale-migration`；
6. **故障恢复**：故障副本的运行请求释放 slot、保留原始到达时间回队，恢复准入时记录为 `re-admitted`，并保留中断次数与每次准入轨迹。

## 报告输出

- `requests[]`：每个请求的到达、首次准入时间、等待时长、释放时间、释放原因、取消/过期时间、全部准入与中断记录；
- `slotLeaks`：泄漏审计结果
  - `leakedHeld`：已终态请求仍持有的 slot；
  - `orphanHeld`：指向已下线副本的悬空 slot；
  - `balanced`：占用/释放计数与终态约束是否全部平衡；
- `starvedTenants`：出现死线超时、或最大等待时长达到 `starvationThreshold` 的租户；
- `recoveryOrder`：扩容迁移（`scale-migration`）、故障中断（`interrupted`）与重新准入（`re-admitted`）的完整顺序；
- `tenantStats` / `peakQueueDepth` / `totalSlots`：分租户计数与队列峰值等汇总指标。

## 测试覆盖

`node --test` 覆盖：

- slot 账本的占用/释放配对、泄漏检测、重复准入与副本下线；
- 策略的优先级/FIFO/EDF 排序、公平份额配额与死线过滤；
- 并发准入、公平份额、运行中与队列中取消、死线驱逐、扩容迁移、故障重准入，以及包含全部机制的综合场景和非法输入校验。
