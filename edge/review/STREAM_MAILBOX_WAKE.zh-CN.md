# 车辆状态的独立通知和定时等待

本机 100 ms CPU Mock，普通调度，CPU 12–19，原时限 **0/120**。每次 40 窗，3,192 个任务、3,152 个远端绑定。每批分别用 0、4、8 个竞争进程，每档 ABBA，再交换布局重复。主机背景负载未固定，部分时段同时复核记录、执行定向测试、提交或构建，构建限制在 CPU 20–67。只作同期对照。

## 配置

基准 [split](../applications/autodrive/processes-receipt-split.yaml) 与 [focus](../applications/autodrive/processes-receipt-focus.yaml) 都给车辆状态发布优先级。focus 另在该通道有窗内预约时给调度器 100 微秒提前量。实际开始和截止时刻不变。新策略一次只作用于一个由 YAML 指定的独立源通道。

- Release `a07b7c0`，split 和 focus 批分别与 [unlock](../applications/autodrive/processes-receipt-unlock.yaml)、[focus-unlock](../applications/autodrive/processes-receipt-focus-unlock.yaml) 比较。light 批只采回执，仍测三档负载，复核关闭派发和锁采样后的表现。
- Release `15cc131`，time 和 lead 批分别与 [timer](../applications/autodrive/processes-receipt-timer.yaml)、[focus-timer](../applications/autodrive/processes-receipt-focus-timer.yaml) 比较。除 light 批以外都做了全窗派发和锁采样。所有批次核验原预约、绑定和发布上限。

## 满载结果

每行满载有 800 个跨域绑定的车辆状态实例。前四列延迟是已发布者的 P99，单位微秒。投递从尝试持锁到记录完成，回执和发布从记录完成算起。迟交按最早消费时限计。控制缺输入按控制实例计。

| 批次和侧 | 配置 | 投递 | 回执 | 发布 | 预约至发布 | 迟交 | 未发布 | 车辆错槽 | IMU 错槽 | GNSS 错槽 | 控制缺输入 0 / 4 / 8 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| splita A | split | 48 | 69 | 70 | 318 | 4 | 22 | 9 | 52 | 1 | 68 / 249 / 139 |
| splita B | unlock | 29 | 1706 | 1707 | 1790 | 8 | 10 | 10 | 41 | 2 | 30 / 82 / 145 |
| splitb A | unlock | 45 | 712 | 713 | 825 | 7 | 7 | 7 | 38 | 3 | 64 / 126 / 219 |
| splitb B | split | 43 | 38 | 44 | 269 | 5 | 9 | 2 | 46 | 1 | 106 / 336 / 91 |
| focusa A | focus | 156 | 91 | 102 | 479 | 3 | 40 | 15 | 81 | 7 | 88 / 92 / 340 |
| focusa B | focus-unlock | 111 | 2272 | 2275 | 2295 | 26 | 13 | 11 | 68 | 4 | 280 / 37 / 299 |
| focusb A | focus-unlock | 65 | 1848 | 1849 | 1855 | 12 | 1 | 1 | 47 | 1 | 90 / 77 / 130 |
| focusb B | focus | 155 | 66 | 77 | 780 | 3 | 45 | 17 | 76 | 3 | 187 / 75 / 271 |
| lighta A | split | — | 42 | 43 | 748 | 6 | 13 | 7 | 37 | 1 | 5 / 176 / 101 |
| lighta B | unlock | — | 1700 | 1701 | 1815 | 9 | 2 | 2 | 31 | 0 | 38 / 187 / 107 |
| lightb A | unlock | — | 777 | 779 | 836 | 6 | 4 | 4 | 28 | 2 | 97 / 71 / 103 |
| lightb B | split | — | 49 | 66 | 470 | 2 | 23 | 5 | 45 | 2 | 98 / 223 / 146 |
| timea A | split | 46 | 133 | 137 | 628 | 2 | 21 | 3 | 56 | 1 | 190 / 208 / 192 |
| timea B | timer | 65 | 38 | 51 | 347 | 1 | 12 | 7 | 18 | 2 | 205 / 351 / 209 |
| timeb A | timer | 39 | 67 | 68 | 307 | 1 | 8 | 6 | 17 | 1 | 189 / 152 / 128 |
| timeb B | split | 52 | 1661 | 1662 | 1730 | 8 | 20 | 7 | 54 | 2 | 276 / 106 / 158 |
| leada A | focus | 148 | 86 | 89 | 260 | 1 | 20 | 2 | 45 | 1 | 92 / 153 / 240 |
| leada B | focus-timer | 114 | 141 | 147 | 709 | 3 | 25 | 7 | 18 | 3 | 204 / 67 / 188 |
| leadb A | focus-timer | 58 | 113 | 115 | 272 | 1 | 26 | 7 | 11 | 0 | 83 / 136 / 144 |
| leadb B | focus | 131 | 741 | 744 | 842 | 5 | 20 | 3 | 63 | 3 | 107 / 147 / 174 |

## 取舍

锁外通知的六批满载发布 P99 全部上升。四批有锁采样的实验中，锁外通知侧回执入队后等待至少 50 微秒的 183 个实例，有 160 个与自身唤醒通知重叠至少 50 微秒。重叠可能包含调度器被抢占的时间。只看已启动未发布数量会漏掉这段延迟。

time 两批满载，工作线程按定时等待交接 998 次。车辆状态未发布从 41 降至 20，迟交从 10 降至 2，IMU 错槽从 110 降至 35，控制缺输入从 350 降至 337。但车辆状态错槽从 10 增至 13。半载控制缺输入从 314 增至 503，轻载两批预约至发布 P99 变化方向相反。

lead 两批满载有 1,553 次定时交接。IMU 错槽从 108 降至 29，控制缺输入从 414 降至 332。但车辆状态未发布从 40 增至 51，轻载从 9 增至 47。两批满载发布尾延迟改善方向不一致。保留默认锁内通知。下一轮先将 time 组合与原布局做低采样对照，核对半载等待和工作线程错槽。

## 半载控制缺输入

[48 次归因记录](stream-mailbox-misses.json)按逐次回执 SHA-256 对应 time 和 lead 两组。下表只取每批有四个竞争进程的观测。对每个缺输入的控制实例，从冻结时记录的第一个缺失端口追溯到源头，每次只计一个。不代表该实例只缺一个输入。

| 布局 | 控制缺输入 | GNSS | IMU | 车辆状态 | 定位 | 其他 |
|---|---:|---:|---:|---:|---:|---:|
| split | 314 | 146 | 67 | 65 | 36 | 0 |
| timer | 503 | 209 | 139 | 141 | 14 | 0 |
| focus | 300 | 99 | 90 | 60 | 32 | 19 |
| focus-timer | 203 | 73 | 54 | 75 | 1 | 0 |

timer 半载有 141 个控制实例首先追溯到车辆状态，其中 97 个涉及工作线程错槽。按源实例计，该布局的 49 个车辆状态错槽中有 21 个在派发时已经错槽，14 个由定时等待交接后错槽，14 个由独立通知交接后错槽。相同生产者可能影响多个控制预约。后续需同时检查工作线程领命、GNSS 与 IMU 输入。

复算时从每次 `results.json` 的 `runs` 取 `missing_bindings`，对 `control/` 开头的任务按 `root` 去除实例编号后和 `outcome` 合计。车辆状态错槽分别来自 `openings[].misses` 和 `missed_dispatches`。后者先以负的 `claimed_us` 区分派发错槽，其余按 `notified_us` 是否为 −3 分定时和普通通知。两组总数应分别等于该次控制缺输入和车辆状态错槽。

## 复核方法

[十批摘要](stream-mailbox-wake.json)记录程序和配置 SHA-256、各次退出码和回执摘要、激活（有采样时）、按实例计算的分布及四类节点结果。以 timea 为例，从 Edge 目录执行。反序批调换两个进程文件并使用新目录。light 批改为 `--audit-receipts`。压力未达标时返回 3。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-split.yaml" build/timea \
  --processes-b "$p/processes-receipt-timer.yaml" --windows 40 \
  --cpus 12,13,14,15,16,17,18,19 --audit-locks
python3 -B benchmarks/stream_publication.py build/timea vehicle_status imu gnss --queue-threshold-us 50
```
