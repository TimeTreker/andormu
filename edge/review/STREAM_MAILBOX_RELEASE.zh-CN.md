# 车辆状态邮箱释放与工作线程唤醒

**严格计时通过 2/96。** 两次都在零竞争、独立通知的反序锁采样批次，两侧各一次。满载时先释放调度锁缩短了工作线程取锁投递 P99，但独立通知的发布 P99 两批均升高。保留原交接顺序。

## 试验设计

Release 探针 `53dd607`，100 ms CPU Mock，普通调度，CPU 12–19。三档分别有 0、4、8 个竞争进程，每档 ABBA，第二批交换 A 和 B。各组串行，磁盘试验和全量回归另跑。部分时间另有 CPU 20–67 上的编译和 24–39 上的专项测试，主机背景负载未固定。只在同批内比较两侧。

- [timer](../applications/autodrive/processes-receipt-timer.yaml) 与 [timer-gated](../applications/autodrive/processes-receipt-timer-gated.yaml) 使用选定源通道的预约定时等待。仅在该命令已有定时等待者时省去通知。
- [split](../applications/autodrive/processes-receipt-split.yaml) 与 [split-gated](../applications/autodrive/processes-receipt-split-gated.yaml) 使用独立通知。
- 带 gated 后缀的配置仅改变 `receipt_mailbox_release`。提交命令仍持有调度锁和邮箱锁，在下一次监督检查前先释放调度锁，随后放开邮箱并按需通知。未开启投递重试或派发器回执轮询。

## 按批次比较

low 和 baseline 每次 40 窗，采样回执，每行 1,600 个车辆状态绑定。locks 和 place 每次 20 窗，增加锁采样，每行 800 个绑定。回执、发布 P99 为已发布实例从工作完成到相应阶段的微秒数，正序 / 反序。其余为两批合计。未发、迟交、错槽只统计车辆状态，迟交按最早消费时限去重，IMU 和 GNSS 列为错槽，控制列为缺输入。

| 组 | 竞争 | 布局 | 未发 | 迟交 | 错槽 | IMU | GNSS | 控制 | 回执 P99 | 发布 P99 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| low | 0 | split | 16 | 0 | 15 | 64 | 2 | 178 | 113/156 | 124/185 |
| low | 0 | split-gated | 54 | 1 | 52 | 130 | 8 | 388 | 215/145 | 224/159 |
| low | 4 | split | 31 | 0 | 26 | 99 | 6 | 303 | 176/139 | 196/160 |
| low | 4 | split-gated | 36 | 1 | 36 | 118 | 7 | 228 | 186/179 | 194/189 |
| low | 8 | split | 44 | 2 | 21 | 103 | 9 | 448 | 17/39 | 23/50 |
| low | 8 | split-gated | 16 | 13 | 12 | 60 | 4 | 295 | 62/373 | 63/375 |
| locks | 0 | split | 5 | 1 | 4 | 26 | 1 | 71 | 272/90 | 275/106 |
| locks | 0 | split-gated | 10 | 1 | 10 | 29 | 3 | 87 | 181/195 | 190/216 |
| locks | 4 | split | 25 | 0 | 19 | 72 | 5 | 217 | 183/149 | 187/156 |
| locks | 4 | split-gated | 5 | 0 | 4 | 37 | 2 | 92 | 206/140 | 215/144 |
| locks | 8 | split | 31 | 7 | 18 | 73 | 11 | 304 | 123/1631 | 125/1634 |
| locks | 8 | split-gated | 13 | 9 | 13 | 56 | 5 | 235 | 1158/2203 | 1158/2205 |
| baseline | 0 | timer | 8 | 0 | 7 | 6 | 1 | 52 | 114/117 | 132/121 |
| baseline | 0 | timer-gated | 5 | 0 | 4 | 16 | 1 | 73 | 105/118 | 122/151 |
| baseline | 4 | timer | 18 | 1 | 17 | 38 | 4 | 167 | 118/155 | 126/169 |
| baseline | 4 | timer-gated | 61 | 2 | 58 | 157 | 9 | 485 | 150/132 | 171/166 |
| baseline | 8 | timer | 9 | 4 | 8 | 30 | 2 | 226 | 64/34 | 65/35 |
| baseline | 8 | timer-gated | 12 | 5 | 10 | 24 | 0 | 156 | 54/38 | 55/39 |
| place | 0 | timer | 4 | 0 | 4 | 13 | 2 | 58 | 124/114 | 164/146 |
| place | 0 | timer-gated | 7 | 1 | 7 | 17 | 2 | 90 | 144/154 | 244/226 |
| place | 4 | timer | 18 | 1 | 18 | 41 | 3 | 169 | 177/218 | 191/226 |
| place | 4 | timer-gated | 13 | 0 | 13 | 47 | 4 | 140 | 159/200 | 171/206 |
| place | 8 | timer | 18 | 6 | 9 | 25 | 7 | 225 | 1779/82 | 1780/82 |
| place | 8 | timer-gated | 13 | 4 | 11 | 21 | 3 | 124 | 96/88 | 98/89 |

定时等待在满载回执采样下控制缺输入从 226 降至 156，但半载从 167 增至 485。独立通知在满载回执采样下未发布从 44 减至 16，迟交从 2 增至 13。单看成功发布的时间会漏掉未发布的绑定。

## 满载锁采样

授权计数包括最终没有发布的任务。投递从准备取锁到记下工作完成，位于上表两列延迟的起点之前。下表两列 P99 也仅统计已发布实例，单位为微秒。长排队指入队到派发器接收至少 1 ms。

| 布局 | 授权 | 省去通知 | 投递 P99 | 领取到发布 P99 | 长排队 |
|---|---:|---:|---:|---:|---:|
| timer | 793 | 523 | 140/43 | 1781/83 | 5 |
| timer-gated | 791 | 482 | 57/33 | 115/91 | 4 |
| split | 782 | 0 | 99/56 | 666/1640 | 7 |
| split-gated | 787 | 0 | 44/43 | 1159/2207 | 9 |

25 条长排队中，16 条入队时在监督路径，5 条在定时等待，4 条在观察回调。

- 原顺序有 6 条监督路径长排队，全部来自 split。入队至解锁返回读数为 1,628–2,652 微秒，解锁区间均有一次被动切换。
- 改变顺序后有 10 条监督路径长排队，其中 split-gated 占 9 条，timer-gated 有 1 条仍需独立通知。解锁返回均早于入队。派发器发出的工作线程通知与排队重叠 1,032–3,120 微秒，10 个通知区间各有一次被动切换。监督检查本身只用 0–3 微秒。
- 5 条定时等待中，4 条覆盖的区间有主动切换，另 1 条有被动切换。4 条观察回调区间均有被动切换。计数属于整个等待或回调区间，不能确定切换发生在入队的前后。采样包含计数开销。

下一步只在选定工作线程已经等待本次定时预约且确定无需通知时试验改变解锁顺序。必须保留其余命令的独立通知，复核半载缺输入和未发布实例。

## 复核

[分组与明细](stream-mailbox-trials.json)保存探针、配置和原始日志 SHA-256、选定节点汇总和锁采样下排队至少 50 微秒的车辆状态明细。归档前重算全部分组，核对每次选定交接的邮箱模式、控制解锁以及定时和观察区间。复跑使用新输出目录，反序批交换两个 processes 参数。回执采样改用 `--windows 40 --audit-receipts`。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-timer.yaml" build/placea \
  --processes-b "$p/processes-receipt-timer-gated.yaml" --windows 20 \
  --cpus 12,13,14,15,16,17,18,19 --audit-locks
python3 -B benchmarks/stream_publication.py build/placea vehicle_status imu gnss --queue-threshold-us 50
```
