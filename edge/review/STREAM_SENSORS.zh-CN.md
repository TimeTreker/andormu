# 滚动激活和传感器输入核对

从 d7e0636 继续，仅在本机运行 [CPU Mock](../applications/autodrive/mock.yaml)。保持 [DAG](../applications/autodrive/dag.yaml) 的采样、冻结、端到端预算和失败策略，不补发丢失的数据。[封存与接管](STREAM_SEAL.zh-CN.md)单独计量。本页的滚动压力测试没有启用磁盘检查点。

## 方法

每对正反序批次覆盖 0、4、8 个竞争进程。每档在逻辑 CPU 12 至 19 上按 ABBA 运行 4 次，再在反向批次交换 A、B。每次 30 个 100 ms 窗口，每侧合计 12 次、360 窗。每次核对 2,392 项任务的预约、所属域、跨域和本地绑定，核对回执摘要及进程退出码。全部计时失败保留。sensor-a 前段与短回归有重叠，负载只控制指定竞争进程，各批不宜直接做因果比较。

- gap 比较 [spaced](../applications/autodrive/processes-spaced.yaml) 和 [gap](../applications/autodrive/processes-gap.yaml)。使用 d7e0636 程序，将内部交接点提前到第 97 ms，后续规划仍从整点后 2.5 ms 开始。后续三个对照使用 702fe09 对应的 Release 探针。
- sensor 比较 [默认布局](../applications/autodrive/processes.yaml) 和 [sensors](../applications/autodrive/processes-sensors.yaml)。后者组合分时规划、交接提前与同刻派发。
- rank 比较 gap 和 sensors。两者的差别是后者按禁入时刻排序，并在时限相同时优先交接 GNSS 和车辆状态。此批不能单独估计两个排序条件各自的贡献。
- wait 均采用 sensors，比较 [deployment](../applications/autodrive/deployment.yaml) 和 [deployment-activation](../applications/autodrive/deployment-activation.yaml)。后者同时调整线程定时器精度和自适应等待。其他三组均使用 deployment。

## 接受激活

跳过有额外启动提前量的首窗。每侧 348 次接受激活，三种传感器在每窗的首次预约都在相同的 100 ms 整点。表中偏差为采集进程接受授权并重新持锁的时刻减去该整点，用全部偏差计算最近秩 P99，负数表示提前。错槽按包含首窗的所有释放计，GNSS、车辆状态、IMU 的分母分别为 360、3,600、7,200。严格通过要求一次 30 窗运行无缺失或计时事件。

| 批次 | 配置 | 通过 / 12 | 激活偏差 P99 μs | 偏差 >0 / ≥500 μs | GNSS 错槽 | 车辆错槽 | IMU 错槽 | 控制缺输入 |
|---|---|---|---|---|---|---|---|---|
| gap | spaced | 1 | 37 | 4 / 2 | 2 | 56 | 35 | 307 |
| gap | gap | 2 | -535 | 1 / 0 | 1 | 46 | 20 | 246 |
| sensor | default | 1 | 6469 | 111 / 91 | 107 | 169 | 152 | 1561 |
| sensor | sensors | 2 | -63 | 1 / 1 | 4 | 16 | 91 | 262 |
| rank | gap | 0 | -87 | 3 / 3 | 6 | 51 | 30 | 370 |
| rank | sensors | 4 | -767 | 1 / 1 | 1 | 5 | 54 | 229 |
| wait | deployment | 1 | -418 | 1 / 1 | 2 | 14 | 63 | 209 |
| wait | activation | 2 | 1025 | 20 / 14 | 19 | 169 | 294 | 1032 |

## 直接输入

按下游每个跨进程输入端口的绑定逐个计，表内为未发布 / 超过可见时限才发布。统计实际发布，未把重复使用同一生产者的多个端口合并。三列分母分别是 7,200、11,064、7,200。GNSS 在本图每次供给 20 个定位任务。控制缺输入另按第一个失败端口回溯，一个源实例可能影响多次控制。这些都是 Mock 运行中的调度或传输结果，不能据此推断物理传感器丢包率。

| 批次 | 配置 | GNSS | 车辆状态 | IMU | 控制缺输入回溯到 GNSS / 车辆状态 / IMU |
|---|---|---|---|---|---|
| gap | spaced | 40 / 0 | 210 / 11 | 60 / 11 | 31 / 172 / 35 |
| gap | gap | 40 / 0 | 189 / 8 | 41 / 12 | 31 / 147 / 17 |
| sensor | default | 2180 / 0 | 557 / 8 | 169 / 7 | 1091 / 340 / 23 |
| sensor | sensors | 100 / 0 | 87 / 13 | 115 / 14 | 57 / 61 / 59 |
| rank | gap | 140 / 0 | 197 / 8 | 53 / 8 | 104 / 183 / 50 |
| rank | sensors | 20 / 0 | 59 / 14 | 77 / 8 | 16 / 48 / 68 |
| wait | deployment | 60 / 0 | 59 / 4 | 82 / 10 | 48 / 38 / 86 |
| wait | activation | 500 / 1 | 598 / 97 | 341 / 172 | 261 / 374 / 243 |

## 八个竞争进程

每侧 4 次、120 窗。前两列输入数据仍为未发布 / 迟到，分母分别为 2,400、3,688。P99.9 仅统计已经启动的任务，分别给出正序和反序各两次运行合并样本的分位。任务未启动时，分位数不能作为通过依据。

| 批次 | 配置 | GNSS | 车辆状态 | IMU 错槽 | 控制缺输入 | 全图启动偏差 P99.9 μs |
|---|---|---|---|---|---|---|
| gap | spaced | 0 / 0 | 186 / 11 | 24 | 222 | 872 / 885 |
| gap | gap | 40 / 0 | 164 / 6 | 14 | 198 | 334 / 950 |
| sensor | default | 180 / 0 | 203 / 8 | 38 | 367 | 980 / 910 |
| sensor | sensors | 60 / 0 | 62 / 13 | 60 | 199 | 929 / 1633 |
| rank | gap | 40 / 0 | 160 / 8 | 16 | 205 | 1765 / 917 |
| rank | sensors | 0 / 0 | 53 / 14 | 48 | 196 | 879 / 1120 |
| wait | deployment | 20 / 0 | 46 / 4 | 43 | 138 | 975 / 968 |
| wait | activation | 460 / 1 | 574 / 97 | 280 | 950 | 3129 / 3860 |

## 结论与复核

sensor 对照中，满载两批的 GNSS 未发布端口分别从 100 降至 0、从 80 降至 60，车辆状态从 114 降至 31、从 89 降至 31。车辆状态迟到合计从 8 增至 13。全图启动偏差尾部未稳定改善。

在同一交接点比较派发顺序，rank 的满载车辆状态错槽从 38 降到 3，IMU 从 16 增到 48。后者有 19 次在前一同刻命令结束时已越界，29 次在开始监督检查前已越界。wait 对照中，扩大轮询范围并降低定时器松弛度后，满载控制缺输入从 138 增至 950。以上均为观测区间，不能由此认定具体的内核抢占原因。

96 次运行里无竞争 12/32、半载 1/32、满载 0/32 严格通过。保持默认配置和生产封锁。下一步优先把等待返回、重新持锁和同刻通知的耗时分开，对照两次相邻监督检查之间的抢占，继续同时限制 IMU、车辆状态、GNSS 及控制的退化。

[逐批摘要](stream-sensors.json)包括程序与输入 SHA-256、结果文件和原始回执摘要、每次运行逐窗的有符号偏差、任务计数、控制缺失链、各档聚合与错槽分段。完整 txt 回执用于生成时重算，未随摘要入库。每组 a 批次按表内顺序，b 批次反向。以下从 Edge 目录复现 sensor-a，结果目录应为新路径。压力探针计时未通过返回 3，仍可重放核验。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes.yaml" build/sensor-a --processes-b "$p/processes-sensors.yaml" \
  --windows 30 --audit-waits --cpus 12,13,14,15,16,17,18,19
python3 -B benchmarks/stream_opening.py build/sensor-a gnss 500 --first-release
python3 -B benchmarks/stream_opening.py build/sensor-a vehicle_status 500 --first-release
python3 -B benchmarks/stream_impact.py build/sensor-a control
```
