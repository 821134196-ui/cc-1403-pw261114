# 多进程计算执行器的交换层（Swap Layer）

用**真实操作系统进程**实现的分组计算流水线，核心是一个负责扇出路由、确认边界、
未确认分片缓存与进程替换对齐的交换层。支持把一批键数据发送到多个下游 worker，
当某个 worker 进程被替换（崩溃 / SIGKILL / 重复启动）时，交换层把确认边界与
worker 的持久化旧缓存对齐，只重发未确认的分片，而不是回退整个阶段。

## 架构

```
                 ┌──────────────────────────────────────────────┐
                 │                exchange 进程                  │
   source 进程   │  每分区 PartitionBoundary:                    │  worker 进程组
 ┌──────────┐    │   cache   全部已路由分片（未确认缓存）         │  ┌──────────┐
 │ 确定性生成│───▶│   acked   确认边界                            │─▶│ p0 聚合  │
 │ 键数据分片│    │   attempted 重发去重                          │  ├──────────┤
 └──────────┘    │  RESYNC 对齐 / NEW_EPOCH 广播 / ACK 跟踪      │  │ p1 聚合  │
                 └──────────────────────────────────────────────┘  ├──────────┤
                          ▲                  ▲                      │ p2 ...   │
                    driver 控制连接（SWAP / POLL / RESULT）          └──────────┘
```

组件对应代码：

| 模块 | 职责 |
|------|------|
| `protocol.py` | 长度前缀帧线路协议、确定性工作负载、key 哈希分区、参考结果 |
| `journal.py` | worker 端持久化分片日志（**先 fsync 后 ACK**），崩溃后重放重建 |
| `reconcile.py` | 确认边界与旧缓存对齐的纯逻辑（核心，可单测） |
| `stats.py` | 字节 / 消息 / 重发 / 代次计数 |
| `source.py` | 键数据生成进程，支持按 epoch 确定性全量重放 |
| `exchange.py` | 交换层进程：路由、边界、缓存、重连对齐、回退控制 |
| `worker.py` | 下游计算进程：journal 落盘、分组聚合、sid 去重 |
| `driver.py` | 实验编排：真实子进程、故障注入、指标汇总、正确性校验 |

## 关键不变量

1. **先持久化后确认**：worker 对每个分片先 `fsync` 写 journal，再折叠聚合，
   最后回 ACK。因此交换层收到的确认边界永远不会超出 worker 已持久化的范围。
2. **对齐只补发差集**：新进程重放 journal 得到旧缓存边界，交换层
   `realign()` 后只重发 `cache − worker_acked` 的分片。
3. **sid 去重**：分片全局唯一标识 `e{epoch}:p{partition}:s{index}`，
   重复启动 / 重复投递不会被重复聚合。
4. **代次隔离**：全阶段回退开启新 epoch，旧代次在途分片在交换层和 worker
   两侧都会被丢弃，`NEW_EPOCH` 原子广播保证存活 worker 清空旧状态。

## 三种交换模式

| 模式 | 进程替换后的行为 | 网络代价 | 结果 |
|------|------------------|----------|------|
| `shard` | 边界对齐，只补发未确认分片差集 | 低 | 精确一次，零偏差 |
| `rollback` | 整代缓存作废，source 新 epoch 全量重放 | 高（全批 × 回退次数） | 精确一次，零偏差 |
| `naive` | 无 journal、无边界对齐，整批重投 | 高，且在途窗口命中时计数膨胀 | 可能有偏差 |

## 运行实验

```bash
# 三种模式在统一故障负载下对比（真实子进程 + SIGKILL / 确定性崩溃）
python3 run_experiments.py --outdir results

# 小规模快速验证
python3 run_experiments.py --quick --outdir results-quick
```

输出每个模式的完成时间、发送字节、重发分片数、epoch 代次与结果偏差，
并以 `shard` 为基准给出时间 / 网络相对放大。完整 JSON 报告在 `results/`。

## 故障注入

两类故障，均作用于真实进程：

- **轮询 SIGKILL**：分区 ACK 进度达到阈值时 driver 发 `SIGKILL`，
  再以 `restart_count+1` 拉起新进程（覆盖重复启动）。
- **确定性崩溃**：worker 在指定分片的 journal 落盘**之前** `os._exit`，
  精确制造"交换层已路由、worker 未持久化"的窗口，用于检验对齐补发。
  通过 `SwapEvent(crash_sid=...)` 或 `crash_index=...`（回退模式）配置。

## 测试

```bash
python3 -m unittest discover -s tests -v
```

- `test_protocol` / `test_journal` / `test_reconcile`：纯逻辑单测（19 个）
- `test_experiment`：真实子进程端到端，覆盖三模式、重复启动、确定性崩溃、
  无故障对照、网络放大比较（6 个）

## 调试环境变量

- `SWAPLAYER_DEBUG=1`：交换层与 worker 把消息轨迹写到 `workdir/logs/`
- `SWAPLAYER_CRASH="e0:p1:s3:before_journal"`：worker 崩溃点（driver 自动注入）
