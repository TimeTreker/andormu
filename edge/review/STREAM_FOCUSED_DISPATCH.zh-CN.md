# 指定唤醒通道与未发布实例

Release `694fff4`，CPU Mock，100 ms 主图，普通调度，CPU 12–19。每批按 0、4、8 个竞争进程分档，每档 ABBA，反序批交换布局。每次 40 窗、3,192 项任务、3,152 个远端绑定。六批原时限通过 **0/72**。主机负载未固定，部分时段同时进行离线复算及其他构建，构建任务限制在 CPU 32–55。结果仅作本机对照。

所有配置均由采集进程负责车辆状态，优先发布规则相同。lead 比较[独立唤醒](../applications/autodrive/processes-receipt-split.yaml)和[仅车辆状态所在的发布时刻提前唤醒](../applications/autodrive/processes-receipt-focus.yaml)。scope 固定 100 微秒提前量，对照[全部通道](../applications/autodrive/processes-receipt-wide.yaml)与指定通道。post 只增加[交接后的 40 微秒回执轮询](../applications/autodrive/processes-receipt-focus-poll.yaml)。lead 和 post 记录投递和重新持锁，scope 只记录到等待阶段。表中各组使用同期对照。

每行满载各有 800 个跨域绑定的车辆状态实例。回执和发布从工作线程持锁记录的完成时刻算起。计划至发布从原预约算起。P99 单位为微秒，仅含已发布的实例。迟交按最早消费时限计算，未发布另列。控制缺输入按控制实例计。

| 批次和侧 | 布局 | 回执 P99 | 发布 P99 | 计划至发布 P99 | 迟交 | 未发布 | 车辆错槽 | IMU 错槽 | GNSS 错槽 | 控制缺输入 0 / 4 / 8 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| leada A | split | 874 | 880 | 963 | 7 | 23 | 8 | 52 | 2 | 17 / 173 / 244 |
| leada B | focus | 62 | 65 | 212 | 3 | 33 | 3 | 56 | 0 | 64 / 171 / 221 |
| leadb A | focus | 989 | 990 | 1073 | 8 | 41 | 7 | 69 | 3 | 81 / 141 / 220 |
| leadb B | split | 35 | 37 | 240 | 1 | 15 | 5 | 40 | 0 | 91 / 284 / 84 |
| scopea A | wide | 27 | 37 | 287 | 2 | 51 | 12 | 70 | 1 | 80 / 176 / 344 |
| scopea B | focus | 74 | 81 | 594 | 3 | 46 | 7 | 71 | 3 | 201 / 112 / 234 |
| scopeb A | focus | 49 | 66 | 228 | 4 | 47 | 6 | 70 | 2 | 33 / 185 / 314 |
| scopeb B | wide | 74 | 90 | 305 | 7 | 20 | 7 | 62 | 1 | 23 / 197 / 234 |
| posta A | focus | 95 | 100 | 300 | 3 | 23 | 4 | 57 | 4 | 50 / 248 / 183 |
| posta B | focus-poll | 66 | 68 | 173 | 2 | 74 | 14 | 89 | 2 | 75 / 70 / 253 |
| postb A | focus-poll | 76 | 78 | 231 | 3 | 54 | 6 | 78 | 3 | 56 / 207 / 254 |
| postb B | focus | 1261 | 1262 | 1271 | 8 | 27 | 5 | 52 | 2 | 120 / 87 / 179 |

- lead 满载两批，增加提前量后车辆状态错槽合计从 13 降至 10，未发布从 38 增至 74。回执 P99 的变化在两批方向相反。
- scope 限定通道后，满载控制缺输入合计从 578 降至 548，轻载从 103 增至 234。满载车辆状态未发布从 71 增至 93。
- post 增加轮询后，满载发布 P99 分别从 100 降至 68、从 1262 降至 78。未发布从 50 增至 128，控制缺输入从 362 增至 507。未采用为默认配置。

## 已启动却未发布

按每个被绑定的实例关联本进程、本窗、本任务的派发记录。取工作线程实际启动至持锁记录完成与唤醒通知起止时间的交集。两条通道共用一次通知时使用同窗同域同刻伙伴的实际信号。多个端口只计一次。未启动时没有执行区间。

| 竞争进程 | 车辆状态实例 | 未发布 | 已启动未发布 | 其中与通知重叠 ≥50 微秒 |
|---:|---:|---:|---:|---:|
| 0 | 9600 | 112 | 8 | 1 |
| 4 | 9600 | 215 | 20 | 11 |
| 8 | 9600 | 454 | 370 | 360 |

满载时 370 个已启动未发布实例中，360 个在派发线程记录的唤醒通知区间内已运行或等待至少 50 微秒。统计包含线程被抢占的时间。未发布者没有共享内存回执时间戳，无法仅凭重叠断定互斥锁等待时长。优先验证工作线程已主动等待时能否安全省略通知，保留阻塞回退与每次许可检查。

## 复核

[六批摘要](stream-focused-dispatch.json)记录原配置、程序和逐次回执 SHA-256、退出码、激活偏差和时序。以 leada 为例，反序需交换布局并另选输出目录。scope 使用 `--audit-waits`，post 使用 `--audit-locks`。在 Edge 目录执行。压力批次未满足原时限时退出 3。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-split.yaml" build/leada \
  --processes-b "$p/processes-receipt-focus.yaml" --windows 40 \
  --cpus 12,13,14,15,16,17,18,19 --audit-locks
python3 -B benchmarks/stream_publication.py build/leada vehicle_status imu gnss --queue-threshold-us 50
```

有完整派发记录且启用阈值时，`counts.absent_started` 和 `counts.absent_signal_threshold` 分别统计已启动未发布、其中重叠达到阈值的数量。只在观察到已启动未发布时输出两项。对应分布见 `latency.absent_claim_to_finish`、`latency.absent_during_signal`，均不并入成功发布者的回执或发布延迟。
