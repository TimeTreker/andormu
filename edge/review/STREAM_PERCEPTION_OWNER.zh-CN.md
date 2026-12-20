# 三进程布局下的车辆状态发布

本机 CPU Mock，100 ms 主图，Release `712fce8`，普通调度，CPU 12–19。四批严格计时 **1/48**。仅 openb 的第一次无竞争运行通过，3,192 项任务完成，3,152 个远端绑定均按时可用。满载未通过。

[split](../applications/autodrive/processes-receipt-split.yaml) 由采集进程负责车辆状态。[perception](../applications/autodrive/processes-receipt-perception.yaml) 只将 `chassis_io` 移到已有感知进程。定位、规划和控制仍在驾驶进程，所有消费者仍从远端取值。两个布局的调度顺序、发布优先级、规划时刻、池上限和所有时限相同。

每次 40 窗，依次运行 0、4、8 个竞争进程，每档 ABBA，下一批交换两侧。open 复核域号和窗口激活，lock 增加派发、投递与重新持锁采样。两者均逐项核对预约、绑定和进程归属，主机背景负载未固定。

每行满载各有 800 个跨域绑定的车辆状态实例。回执和发布从工作线程持锁记录的完成时刻算起。计划至发布从原预约算起。P99 单位为微秒，仅含已发布的实例。迟交按最早消费时限计算，未发布另列。控制缺输入按控制实例计。

| 批次和侧 | 布局 | 回执 P99 | 发布 P99 | 计划至发布 P99 | 迟交 | 未发布 | 车辆错槽 | IMU 错槽 | GNSS 错槽 | 控制缺输入 0 / 4 / 8 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| opena A | split | 24 | 31 | 272 | 2 | 10 | 1 | 23 | 1 | 71 / 33 / 78 |
| opena B | perception | 37 | 42 | 289 | 2 | 12 | 6 | 19 | 1 | 76 / 77 / 110 |
| openb A | perception | 32 | 37 | 260 | 1 | 15 | 10 | 19 | 0 | 133 / 171 / 135 |
| openb B | split | 220 | 229 | 808 | 5 | 20 | 7 | 56 | 1 | 91 / 202 / 178 |
| locka A | split | 650 | 653 | 760 | 5 | 14 | 3 | 54 | 1 | 147 / 167 / 202 |
| locka B | perception | 36 | 38 | 294 | 0 | 10 | 7 | 14 | 0 | 132 / 220 / 102 |
| lockb A | perception | 1571 | 1576 | 1759 | 8 | 44 | 29 | 46 | 11 | 118 / 191 / 339 |
| lockb B | split | 63 | 67 | 422 | 4 | 16 | 6 | 36 | 5 | 432 / 151 / 142 |

满载合计，换进程后 IMU 错槽从 169 降到 98，车辆状态迟交从 16 降至 11，但车辆状态错槽从 17 增到 52，未发布从 60 增到 81，控制缺输入从 600 增到 686。轻载控制缺输入从 741 降到 459，半载从 553 升到 659。反序实验的回执与发布变化不一致。保持默认布局。

## 复核

[四批摘要](stream-perception-owner.json)包含程序和配置摘要、各次原始回执 SHA-256、退出码、事件及按负载聚合的发布和激活时刻。以下命令从 Edge 目录运行。反序时互换进程配置和域号，换用新的输出目录。lock 另加 `--audit-locks`。任一次计时不通过时批次返回 3。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-split.yaml" build/opena \
  --processes-b "$p/processes-receipt-perception.yaml" --windows 40 \
  --cpus 12,13,14,15,16,17,18,19 --move-owner vehicle_status 1 3
python3 -B benchmarks/stream_publication.py build/opena vehicle_status imu gnss --queue-threshold-us 50
python3 -B benchmarks/stream_opening.py build/opena vehicle_status 500 --first-release
```
