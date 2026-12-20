# IMU 与车辆状态的同刻唤醒

本机 CPU Mock。使用 [100 ms 图](../applications/autodrive/dag.yaml)、[默认部署](../applications/autodrive/deployment.yaml)、[Mock](../applications/autodrive/mock.yaml)。所有试验保持原预算、绑定、禁止启动时刻和监督检查。没有启用磁盘提交。先读取[前次传感器对照](STREAM_SENSORS.zh-CN.md)的满载结果，再在本次环境重测。

## 满载对照

pair-a 和 pair-b 使用 0b3e547 对应的同一 Release 探针。在逻辑 CPU 12 至 19 上各放一个普通竞争进程，每次运行 40 窗。每批每侧两次运行，合计 800 次车辆状态、1,600 次 IMU。两侧均使用分时规划、提前 3 ms 交接和原来的通道顺序。仅 [pair](../applications/autodrive/processes-pair.yaml) 相比 [sensors](../applications/autodrive/processes-sensors.yaml) 加入联合唤醒。

| 批次 | 配置 | 共用通知 | 同刻至少一项错槽 | 同刻两项均错槽 | IMU 全部错槽 | 车辆错槽 | 控制缺输入 | 全图启动偏差 P99.9 μs |
|---|---|---|---|---|---|---|---|---|
| pair-a | sensors | 0 | 31 | 9 | 41 | 9 | 154 | 1002 |
| pair-a | pair | 789 | 10 | 10 | 15 | 10 | 106 | 860 |
| pair-b | pair | 795 | 5 | 5 | 17 | 5 | 138 | 654 |
| pair-b | sensors | 0 | 19 | 4 | 28 | 4 | 141 | 921 |

同刻采样指两个源计划开始时刻相同。每个这样的时刻只计一次。未配对的 IMU 也计入全部错槽。P99.9 由已启动的样本计算，不能覆盖未启动的任务。两批满载均没有严格通过的运行。

| 两批满载合计 | IMU 未发布 / 迟交 | 车辆状态未发布 / 迟交 | GNSS 未发布 / 迟交 |
|---|---|---|---|
| sensors | 101 / 12 | 84 / 7 | 40 / 0 |
| pair | 73 / 14 | 119 / 27 | 20 / 0 |

按下游绑定的端口统计，生产者可重复使用。控制缺输入从 295 降至 244，车辆状态端口反而退化。独立通知的 1,600 次同时采样中，15 次在车辆状态通知期间跨过 IMU 的禁入时刻。联合唤醒后，1,584 次在第二项检查和交接后通知两个线程。审计将共享通知记在第二条命令，因此不能把第一条通知记录的减少解释为整组没有抢占。首项可在通知前自行领命。共享邮箱锁以及同时醒来的两个线程仍可能竞争 CPU。下表进一步核对车辆状态的回执和发布。保留独立通知为默认值。

### 车辆状态端口分解

| 满载合计 | 未发布，派发已错槽 | 未发布，其他原因 | 迟交，监督检查前已越界 | 迟交，回执处理后至编码前越界 |
|---|---:|---:|---:|---:|
| sensors | 42 | 42 | 7 | 0 |
| pair | 46 | 73 | 19 | 8 |

两侧迟交端口对应的源回调都在端口限时内完成。联合唤醒的 19 个监督前越界端口中，回执入队时调度器均处于交接阶段。14 个端口的回执入队时已有待处理回执，另 5 个发起了通知。上表按端口计，多个端口可指向同一次回调。不能将观察到的交接状态解释为调度器一直在执行交接，也不能将 14 个端口当作 14 次独立抢占。未发布的其他原因需结合超支、截止期和运行状态继续追踪。

## 其他负载和探索

两批 40 窗对照的无竞争运行中，IMU 错槽合计从 13 降到 2，车辆状态从 3 降到 1。4 个竞争者时，正序控制缺输入从 147 降至 91，反序从 6 增至 33。不能保证各档均有改善。主对照 24 次运行中只有无竞争时的 2 次严格通过。

[六批摘要](stream-pair.json)记录程序和输入摘要、结果文件及原始回执 SHA-256、分组和逐次计数。入库前从原始回执重放核对每次预约和绑定。以下探索批次不与主对照合并。

- base 在 dfb9ad2 上比较 gap 与 sensors，满载车辆错槽从 34 降至 5，IMU 从 19 增至 28。
- pin 在 dfb9ad2 上固定 sensors。B 在 deployment 的 lanes 行前增加 cpu.workers，将 imu_io、chassis_io、gnss_io 分别指定到 CPU 12、13、14，仅对测试线程生效。满载车辆错槽从 10 增至 22，三档 IMU 错槽从 58 增至 268。
- isolate-a 在 dfb9ad2 上比较 sensors 与[独立 IMU 进程](../applications/autodrive/processes-inertial.yaml)。使用 --audit-bindings，进程归属发生变化，仍核对各端口、实例和预约。满载 IMU 错槽从 30 降至 14，车辆从 0 增至 3，GNSS 从 0 增至 3。以上每次 30 窗。
- pilot 以 20 窗比较 sensors 和 pair，与部分编译重叠。满载 IMU 和车辆错槽之和从 73 降至 37，启动偏差 P99.9 从 1672 增至 2211 微秒。单独保留。

## 重测

在 Edge 目录运行。每档按 ABBA 排序，第二批交换两个进程配置并换到新目录。退出码 3 表示计时未通过。探针同时验证任务集合和退出状态。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-sensors.yaml" build/pair-a --processes-b "$p/processes-pair.yaml" \
  --windows 40 --audit-waits --cpus 12,13,14,15,16,17,18,19
python3 -B benchmarks/stream_handoff.py build/pair-a 500 imu vehicle_status --coincident
python3 -B benchmarks/stream_impact.py build/pair-a control
```
