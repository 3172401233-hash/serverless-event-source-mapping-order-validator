# serverless-event-source-mapping-order-validator
验证事件源映射、顺序和并发状态

## 概述

同一个队列配置多个事件源映射（Event Source Mapping）时，函数并发扩容会把
队列分段交给不同调用处理，按 key 的处理顺序因此失效；失败批次重新回到队首
重试，又会引入乱序与重复。本项目以**纯本地、确定性的事件驱动模拟**复现这一
过程：**不调用任何真实的 FaaS / Lambda / 队列服务**，只根据输入事件计算每批
消息的归属与顺序，并输出乱序处理、重复批次和恢复动作。

代码兼容 Python 3.8.2，无第三方依赖。

## 运行

```bash
# 单元测试
python -m unittest

# 运行示例场景（也可以把事件 JSON 通过 stdin 传入）
python esm_simulator.py examples/scenario.json
```

## 输入事件

事件为一个 JSON 数组，按顺序应用：

| type          | 字段                                             | 说明 |
| ------------- | ------------------------------------------------ | ---- |
| `mapping`     | `action: create/delete`, `mapping_id`, `function`, `batch_size` | 创建/删除事件源映射；删除时在途批次取消并回到队首 |
| `key`         | `key`, `count`（或显式 `seqs`）                   | 入队某个 key 的消息，key 内序号单调递增 |
| `concurrency` | `function`, `limit`（`null` 表示取消上限）        | 设置函数级并发上限，达到上限后暂停派发 |
| `batch`       | —                                                | 一个轮询周期：先提交在途调用，再按映射轮流取批 |
| `failure`     | `invocation`, 可选 `failed_message`               | 指定在途调用失败；其余在途调用正常提交 |
| `retry`       | —                                                | 重试周期：回到队首的消息被重新派发 |
| `pause`       | `mapping_id`, `action: pause/resume`              | 暂停/恢复映射轮询，在途调用继续执行 |

失败语义：

- **整体失败**（无 `failed_message`）：整批回到队首等待重试，不产生已确认的
  副作用，重试后不会重复。
- **部分批失败**（指定 `failed_message`）：失败项之前的消息确认删除；失败项
  及其后的消息实际已被函数执行过，但仍回到队首，再次被处理时记为重复。

## 输出报告

`run_simulation(events)` / CLI 输出 JSON：

- `invocations`：每次调用的批次归属（映射、函数、消息列表、状态）。
- `out_of_order`：乱序处理记录（key、消息、seq、此前已处理到的 `after_seq`）。
- `duplicates`：重复批次记录（消息、处理次数、涉及的调用）。
- `recovery_actions`：恢复动作（失败回队首、重试派发、映射暂停/恢复/删除）。
- `remaining_queue` / `notes` / `stats`：剩余队列、提示与统计。
