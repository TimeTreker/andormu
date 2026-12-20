# 其他源的邮箱开放时刻与车辆状态回执

**严格计时通过 24/96，满载 0/32。** 其他源在释放调度锁后再开放邮箱，缩短了本机两批满载投递等待，但出现了更慢的回执排队，半载完整审计与低采样的结果方向相反。保留默认立即开放。

## 方法与结果

本机普通调度，100 ms [Mock 图](../applications/autodrive/dag.yaml)，[部署](../applications/autodrive/deployment.yaml)和 [Mock](../applications/autodrive/mock.yaml)相同。CPU 12–19，分别增加 0、4、8 个竞争进程，每批各跑 ABBA，第二批交换布局。每组 24 次。与磁盘接管、编译和全量回归分开，期间有离线分析和文档操作。背景负载未固定，只在同组内比较。

- brieflocks 用 Release 探针 `0cec7de`，比较 [timer](../applications/autodrive/processes-receipt-timer.yaml) 和 [timer-brief](../applications/autodrive/processes-receipt-timer-brief.yaml)。后者在有 GNSS 预约的窗内时刻把派发器提前量下限设为 40 微秒。两侧车辆状态都用独立定时器，只有已登记同一条命令才能省略通知。
- 其余三组用 `11ce7ec` 的同一份 Release 探针。比较 timer-brief 和 [timer-peers](../applications/autodrive/processes-receipt-timer-peers.yaml)。只改 `peer_mailbox_release`，使同进程的独立源在派发器释放调度锁后再开放邮箱并通知。优先通道车辆状态自身仍沿用原设置。
- 两个 locks 组开启 `--audit-locks`，每次 20 窗。peersreceipts 只开 `--audit-receipts`，每次 40 窗。peersplain 关闭额外采样，每次 20 窗。汇总用 `fe7718a` 的分析工具复核原始记录、输入与探针哈希，保留[八批摘要](stream-peer-release-trials.json)。

| 组 | 每侧尝试 | 对照通过 | 实验通过 |
|---|---:|---:|---:|
| brieflocks | 12 | 3 | 2 |
| peerslocks | 12 | 4 | 3 |
| peersreceipts | 12 | 1 | 2 |
| peersplain | 12 | 4 | 5 |

零竞争 17/32，半载 7/32，满载 0/32。未通过的 72 次均保留原时限事件与退出码 3。

## 复核方法

以下为 peerslocks 正序批次的命令，在 Edge 根目录执行。反序交换两个进程配置的位置并使用新输出目录。每次重新运行均使用同一组可用 CPU。压力探针返回 3 代表计时未通过，保留原始目录用于复算。

```sh
p=applications/autodrive
out=$(mktemp -d build/peer-review-XXXXXXXX)
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-timer-brief.yaml" "$out/a" \
  --processes-b "$p/processes-receipt-timer-peers.yaml" --windows 20 \
  --cpus 12,13,14,15,16,17,18,19 --audit-locks
python3 -B benchmarks/stream_impact.py "$out/a" control --peer vehicle_status
python3 -B benchmarks/stream_publication.py "$out/a" vehicle_status imu gnss --queue-threshold-us 50
```

## 发布和缺输入

每行合并 4 次运行，40 窗组每行有 1,600 个车辆状态绑定，20 窗审计组为 800 个。未发、迟交、错槽均指车辆状态。迟交按最早消费时限去重。IMU、GNSS 两列是错槽数。斜线隔开正序与反序，最后两列为已发布实例完成至回执处理和发布的 P99，单位微秒。未采集用“—”表示。

| 组 | 布局 | 竞争 | 未发 | 迟交 | 错槽 | IMU | GNSS | 控制缺输入 | 合计 | 回执 | 发布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| brieflocks | timer | 0 | 4 | 0 | 4 | 5 | 1 | 31/0 | 31 | 56/45 | 81/52 |
| brieflocks | timer-brief | 0 | 3 | 0 | 3 | 2 | 0 | 4/10 | 14 | 83/44 | 111/52 |
| brieflocks | timer | 4 | 2 | 0 | 2 | 3 | 1 | 28/1 | 29 | 102/71 | 114/75 |
| brieflocks | timer-brief | 4 | 1 | 0 | 0 | 3 | 0 | 2/2 | 4 | 98/103 | 108/105 |
| brieflocks | timer | 8 | 6 | 2 | 4 | 10 | 0 | 38/15 | 53 | 80/60 | 81/61 |
| brieflocks | timer-brief | 8 | 3 | 1 | 1 | 7 | 1 | 43/47 | 90 | 36/34 | 36/34 |
| peerslocks | timer-brief | 0 | 1 | 0 | 1 | 1 | 1 | 17/0 | 17 | 43/57 | 56/62 |
| peerslocks | timer-peers | 0 | 1 | 0 | 1 | 1 | 1 | 0/17 | 17 | 31/35 | 35/41 |
| peerslocks | timer-brief | 4 | 0 | 0 | 0 | 0 | 0 | 0/0 | 0 | 88/88 | 93/92 |
| peerslocks | timer-peers | 4 | 7 | 1 | 7 | 19 | 4 | 74/13 | 87 | 118/69 | 122/73 |
| peerslocks | timer-brief | 8 | 7 | 1 | 5 | 16 | 3 | 66/44 | 110 | 42/38 | 43/40 |
| peerslocks | timer-peers | 8 | 6 | 1 | 6 | 10 | 2 | 52/38 | 90 | 794/38 | 794/38 |
| peersreceipts | timer-brief | 0 | 2 | 0 | 2 | 4 | 0 | 0/3 | 3 | 42/57 | 58/68 |
| peersreceipts | timer-peers | 0 | 4 | 0 | 4 | 2 | 1 | 1/29 | 30 | 57/156 | 69/170 |
| peersreceipts | timer-brief | 4 | 5 | 2 | 4 | 30 | 0 | 16/43 | 59 | 122/107 | 127/113 |
| peersreceipts | timer-peers | 4 | 2 | 2 | 2 | 11 | 0 | 26/2 | 28 | 97/66 | 103/73 |
| peersreceipts | timer-brief | 8 | 5 | 2 | 3 | 18 | 0 | 60/43 | 103 | 30/47 | 31/48 |
| peersreceipts | timer-peers | 8 | 7 | 1 | 4 | 13 | 1 | 57/41 | 98 | 30/29 | 31/30 |
| peersplain | timer-brief | 0 | — | — | 0 | 1 | 0 | 1/0 | 1 | — | — |
| peersplain | timer-peers | 0 | — | — | 0 | 0 | 0 | 0/0 | 0 | — | — |
| peersplain | timer-brief | 4 | — | — | 3 | 10 | 0 | 27/12 | 39 | — | — |
| peersplain | timer-peers | 4 | — | — | 2 | 9 | 0 | 7/2 | 9 | — | — |
| peersplain | timer-brief | 8 | — | — | 3 | 5 | 0 | 16/26 | 42 | — | — |
| peersplain | timer-peers | 8 | — | — | 2 | 8 | 0 | 18/7 | 25 | — | — |

只采回执时，半载发布 P99 从 127/113 到 103/73，满载从 31/48 到 31/30。零竞争从 58/68 到 69/170。关闭额外采样后，半载控制缺输入从 39 到 9，满载从 42 到 25。满载 IMU 错槽从 5 到 8。完整审计下，半载控制缺输入从 0 到 87，满载正序发布 P99 达到 794。未证明跨负载稳定改善。

## 首个缺失输入

完整审计共 48 次，156 个独立根实例对应 542 次控制缺输入。按运行编号和根实例去重，多个端口只追溯首个缺失输入。格内为独立根实例 / 受影响控制实例，同刻按相对车辆状态的绝对预约判断。

| 组 | 布局 | 竞争 | 车辆状态 | 同刻 IMU | 其他时刻 IMU | GNSS | 定位 | 其他 | 控制合计 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| brieflocks | timer | 0 | 3/13 | 0/0 | 2/2 | 1/16 | 0/0 | 0/0 | 31 |
| brieflocks | timer-brief | 0 | 3/3 | 0/0 | 1/1 | 0/0 | 1/10 | 0/0 | 14 |
| brieflocks | timer | 4 | 2/2 | 0/0 | 1/1 | 1/16 | 1/10 | 0/0 | 29 |
| brieflocks | timer-brief | 4 | 1/1 | 0/0 | 3/3 | 0/0 | 0/0 | 0/0 | 4 |
| brieflocks | timer | 8 | 6/6 | 0/0 | 10/10 | 0/0 | 8/8 | 3/29 | 53 |
| brieflocks | timer-brief | 8 | 3/3 | 1/2 | 6/6 | 1/16 | 16/53 | 1/10 | 90 |
| peerslocks | timer-brief | 0 | 1/1 | 0/0 | 0/0 | 1/16 | 0/0 | 0/0 | 17 |
| peerslocks | timer-peers | 0 | 1/1 | 0/0 | 0/0 | 1/16 | 0/0 | 0/0 | 17 |
| peerslocks | timer-brief | 4 | 0/0 | 0/0 | 0/0 | 0/0 | 0/0 | 0/0 | 0 |
| peerslocks | timer-peers | 4 | 6/6 | 1/9 | 6/6 | 4/55 | 3/11 | 0/0 | 87 |
| peerslocks | timer-brief | 8 | 7/26 | 0/0 | 8/8 | 3/39 | 8/17 | 2/20 | 110 |
| peerslocks | timer-peers | 8 | 6/16 | 0/0 | 8/8 | 2/17 | 12/39 | 1/10 | 90 |

两种完整审计合并用于确定采样位置。半载车辆状态有 6 次派发器错槽和 2 次工作线程错槽，后者从派发到领取均至少 100 微秒。满载车辆状态 13 次派发器错槽中有 7 次与 GNSS 同刻，另有 3 次工作线程错槽。这些都是影响控制的根实例。样本数与[上轮](STREAM_PEER.zh-CN.md)不同，不能直接比较总数。

## 从工作线程领取到发布

工作线程的回调路径包括参数和返回值处理及采样自身开销。投递从尝试取得调度锁前开始，完成时仍持锁。这段时间可能包括线程被抢占。完成后的排队另计。

| peerslocks | 竞争 | 已发布车辆状态投递至完成 P99 | 车辆状态 ≥50 | IMU ≥50 | GNSS ≥50 |
|---|---:|---:|---:|---:|---:|
| timer-brief | 4 | 158/173 | 274 | 87 | 52 |
| timer-peers | 4 | 104/70 | 39 | 6 | 6 |
| timer-brief | 8 | 45/41 | 4 | 8 | 2 |
| timer-peers | 8 | 15/13 | 0 | 0 | 0 |

最后三列统计投递至完成达到 50 微秒的绑定生产者，包含已启动但未发布的实例。50 微秒仅为分析阈值。两个完整审计组合并后，满载有 6 个车辆状态、7 个 IMU、8 个定位根实例超过截止。21 个实例的回调路径都在 1–6 微秒，投递到完成为 759–3,936 微秒。每个区间都与发生被动切换的一次通知重叠。车辆状态 6 个实例涉及 25 次控制缺输入，3 次与 IMU 通知重叠，3 次与自身通知重叠。

peerslocks 正序实验侧，车辆状态第 117、18 和 29 号实例分别排队 2,761、803、806 微秒，其中 2,759、801、804 微秒和释放调度锁后的 IMU 通知重叠。三次通知都有一次被动切换。反序实验侧最长交集仅 9 微秒。通知和切换数据只能说明时间重叠。下一步优先在有活跃优先通道时复核后续同刻通知，在相同期限下检查投递和发布两段，避免只缩短其中一段。
