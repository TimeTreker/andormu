# 车辆状态回执轮询的起点

**保留默认关闭。** [交接后轮询](../applications/autodrive/processes-receipt-timer-poll.yaml)和[领取后轮询](../applications/autodrive/processes-receipt-claimed.yaml)共用交接起算的 100 微秒上限。后者不等待领取提示，只有进入等待前已经看到当前命令的有效领取才轮询。[定时基线](../applications/autodrive/processes-receipt-timer.yaml)不轮询。三种布局使用相同的定时唤醒与通道优先级。

100 ms CPU Mock，Release 探针 `8692bc6`，普通调度。CPU 12–19，0、4、8 个竞争进程，各档 ABBA。每组跑两批，后缀 a 为表中第一侧用 A，后缀 b 为第一侧用 B。四组串行，部分时段有 20–67 上的编译和离线检查，系统背景负载未固定。low、baseline 每次 40 窗，记录回执。locks、place 每次 20 窗，增加锁与派发采样。每行分别 1,600 或 800 个车辆状态绑定。**严格计时通过 0/96**。全部退出 3，按原始门槛保留。

## 车辆状态与下游

迟交使用最早消费时限。回执与发布 P99 均从工作完成起算，只统计已发布实例。微秒，a 批 / b 批各自的 P99。其他列计两批合计次数。前五个计数列依次为车辆状态未发布、迟交及错槽，IMU、GNSS 错槽。控制列统计控制缺输入。

| 组 | 竞争 | 布局 | 未发 | 迟交 | 错槽 | IMU | GNSS | 控制 | 回执 P99 | 发布 P99 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| low | 0 | dispatch | 18 | 0 | 18 | 158 | 5 | 270 | 132/167 | 143/178 |
| low | 0 | claimed | 14 | 0 | 14 | 93 | 11 | 236 | 123/142 | 146/152 |
| low | 4 | dispatch | 38 | 0 | 36 | 100 | 3 | 325 | 175/156 | 186/177 |
| low | 4 | claimed | 45 | 0 | 43 | 137 | 8 | 306 | 149/142 | 168/155 |
| low | 8 | dispatch | 23 | 18 | 23 | 26 | 3 | 227 | 2264/1674 | 2264/1675 |
| low | 8 | claimed | 17 | 1 | 12 | 30 | 2 | 327 | 43/43 | 46/49 |
| locks | 0 | dispatch | 20 | 0 | 19 | 62 | 7 | 189 | 182/127 | 215/155 |
| locks | 0 | claimed | 6 | 1 | 6 | 18 | 4 | 104 | 123/121 | 134/145 |
| locks | 4 | dispatch | 84 | 1 | 82 | 116 | 12 | 396 | 172/186 | 179/223 |
| locks | 4 | claimed | 53 | 0 | 50 | 87 | 10 | 304 | 174/185 | 207/214 |
| locks | 8 | dispatch | 16 | 12 | 15 | 16 | 3 | 187 | 2421/1689 | 2423/1690 |
| locks | 8 | claimed | 9 | 5 | 8 | 13 | 2 | 139 | 81/90 | 90/94 |
| baseline | 0 | timer | 16 | 1 | 14 | 29 | 1 | 139 | 87/145 | 98/155 |
| baseline | 0 | claimed | 17 | 1 | 17 | 51 | 5 | 157 | 70/131 | 79/149 |
| baseline | 4 | timer | 22 | 1 | 21 | 58 | 6 | 219 | 166/209 | 198/222 |
| baseline | 4 | claimed | 34 | 2 | 31 | 92 | 6 | 292 | 126/128 | 138/134 |
| baseline | 8 | timer | 14 | 7 | 9 | 50 | 2 | 274 | 66/24 | 68/28 |
| baseline | 8 | claimed | 17 | 4 | 13 | 38 | 5 | 225 | 98/44 | 99/45 |
| place | 0 | timer | 23 | 1 | 21 | 55 | 5 | 219 | 146/193 | 158/208 |
| place | 0 | claimed | 9 | 0 | 9 | 25 | 3 | 100 | 157/139 | 205/171 |
| place | 4 | timer | 33 | 0 | 33 | 68 | 7 | 206 | 142/129 | 153/162 |
| place | 4 | claimed | 20 | 0 | 20 | 36 | 2 | 123 | 111/169 | 116/188 |
| place | 8 | timer | 12 | 4 | 12 | 34 | 7 | 223 | 72/50 | 73/60 |
| place | 8 | claimed | 10 | 6 | 6 | 18 | 2 | 186 | 1779/39 | 1780/47 |

满载 low 的车辆状态迟交从 18 降至 1，发布 P99 在两批均小于 50 微秒，控制缺输入从 227 增至 327。相对不轮询的 timer，满载 baseline 的两批发布 P99 均升高，半载控制缺输入由 219 增至 292。place 中同样的满载对照第一批出现 1,780 微秒的发布 P99，第二批只有 47 微秒。只比较同组同采样的两侧，不将不同批次的计数差归为策略收益。

## 同一逻辑 CPU 上的交接

锁采样按交接和领取两个读数分组，包含已交接但未发布的绑定。下面仅统计满载、两次读数相同的实例。长领取为交接到领取至少 50 微秒。跳过与轮询都按命令计，第一次跳过的命令在其他事件唤醒后仍有机会轮询。结束时刻取最后一次轮询。

| 组 | 布局 | 同 CPU | 不同 CPU | 同 CPU 领取中位数 a / b（微秒） | 长领取 | 至少跳过一次 | 曾轮询 | 在轮询结束后领取 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| locks | dispatch | 792 | 2 | 108 / 107 | 555 | 0 | 630 | 549 |
| locks | claimed | 776 | 19 | 26 / 25 | 175 | 745 | 59 | 0 |
| place | timer | 754 | 35 | 29 / 34 | 199 | 0 | 0 | 0 |
| place | claimed | 782 | 14 | 24 / 32 | 187 | 743 | 70 | 0 |

同 CPU 的三行轮询最后均以预算耗尽结束。两次读数不足以证明中间一直同核或发生抢占。下轮优先对照仅允许不同 CPU 轮询与完全关闭，另查回执线程从唤醒到重新取锁的延迟。不同 CPU 样本较少，不能外推收益。

## 复核

[归档](stream-claim-trials.json)保留每次退出码、输入和逐次日志摘要、各组节点计数、发布统计及两组锁采样中车辆状态排队至少 50 微秒的逐条明细。生成前逐次复算分组，核对轮询预算、起点与 CPU 范围。用以下命令从 Edge 目录复测 lowa。反序交换进程文件，baseline 改用 timer 对照，locks 与 place 分别在对应组改用 `--windows 20 --audit-locks`，各用新目录。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-timer-poll.yaml" build/lowa \
  --processes-b "$p/processes-receipt-claimed.yaml" --windows 40 \
  --cpus 12,13,14,15,16,17,18,19 --audit-receipts
python3 -B benchmarks/stream_publication.py build/lowa vehicle_status imu gnss --queue-threshold-us 50
```
