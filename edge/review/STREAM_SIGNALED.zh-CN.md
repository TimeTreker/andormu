# 车辆状态回执、同刻派发和旧主退出

**保持既有调度顺序。** 显式通知前先释放调度锁，满载下两轮关闭额外审计的控制缺输入合计减少，但半载回退。慢回执也可能在通知期间排队。磁盘接管两种模式均未通过。以下只使用本机普通调度 CPU Mock。服务恢复和生产验收仍开放。

## 显式通知与定时等待

复核[上一轮压力摘要](stream-loaded-trials.json)的 21 条满载迟交车辆状态回执。它们在监督检查时入队，均有锁采样。用本轮分析器从相同 SHA-256 的逐次日志重建[同刻交接记录](stream-signaled-prior.json)。每条的交接和领取 CPU 读数相同。

- 13 条使用显式通知。工作线程到达回执投递点时，派发器都还没有记录通知返回，也没有开始释放调度锁。
- 8 条已有本命令的定时等待者，未发通知。8 条都有同域同窗同刻的其他命令记录到相同的解锁起止读数，涉及 IMU 6 次、相机和激光雷达各一次。时间区间重合不能证明是哪个线程造成的抢占。

据此增加 [signaled](../applications/autodrive/processes-receipt-signaled.yaml)，仅改变 [timer-brief](../applications/autodrive/processes-receipt-timer-brief.yaml) 的 `receipt_mailbox_release`。派发器在邮箱锁内确认匹配的定时等待已到期时仍立即开放邮箱。需要显式通知时先释放调度锁再开放邮箱并通知。工作线程仍须持有合法授权，派发器仍在锁外执行监督检查，后续命令须逐条授权。配置校验及恢复签名见[进程说明](../docs/PROCESSES.zh-CN.md)。

## 压力对照

使用 `71639ba` 的 Release 探针、[100 毫秒 DAG](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment.yaml)及 [Mock](../applications/autodrive/mock.yaml)。逻辑 CPU 12–19，每次 20 窗。竞争进程数为 0、4、8，分别对应无竞争、半载和满载。每批每种负载按 ABBA 运行，第二批交换 A、B 顺序。各批与编译、主机回归、磁盘试验串行，期间有离线核对与 Git 操作，背景负载未固定。

[十二批摘要](stream-signaled-trials.json)中 locks 开启锁与激活审计，activation 开启激活审计，receipts 开启回执审计，plain 关闭额外审计。repeat 复测 plain，relocks 复测 locks。**严格计时 2/144**，只有 receipts 反序和 plain 正序各一次 signaled 在无竞争时通过。全部失败样本保留。

每行四次运行，绑定的车辆状态生产实例共 800 个。按实例去重，迟交按最早消费时限判断，源错槽和控制缺输入分别按各自实例计。回执与发布两列为已发布车辆状态从完成至处理回执、完成至发布的 P99 微秒数，正序/反序分列。“—”为没有该项审计。

| 采样 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU | GNSS | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | 0 | timer-brief | 8 | 0 | 8 | 8 | 3 | 111 | 96/141 | 107/148 |
| locks | 0 | signaled | 19 | 0 | 19 | 53 | 11 | 221 | 123/189 | 148/198 |
| locks | 4 | timer-brief | 46 | 2 | 45 | 74 | 11 | 318 | 213/182 | 230/193 |
| locks | 4 | signaled | 37 | 1 | 35 | 72 | 6 | 234 | 221/246 | 243/254 |
| locks | 8 | timer-brief | 47 | 6 | 41 | 97 | 23 | 552 | 103/880 | 104/882 |
| locks | 8 | signaled | 59 | 2 | 56 | 116 | 32 | 508 | 174/123 | 212/125 |
| activation | 0 | timer-brief | 12 | 1 | 12 | 121 | 7 | 258 | 149/162 | 153/167 |
| activation | 0 | signaled | 11 | 2 | 11 | 44 | 8 | 202 | 188/240 | 201/254 |
| activation | 4 | timer-brief | 9 | 1 | 9 | 36 | 0 | 87 | 189/180 | 202/185 |
| activation | 4 | signaled | 10 | 1 | 10 | 39 | 1 | 140 | 150/179 | 208/187 |
| activation | 8 | timer-brief | 30 | 3 | 25 | 76 | 13 | 370 | 31/727 | 37/734 |
| activation | 8 | signaled | 33 | 8 | 31 | 81 | 20 | 438 | 1805/139 | 1807/159 |
| receipts | 0 | timer-brief | 1 | 0 | 1 | 7 | 1 | 61 | 127/133 | 135/138 |
| receipts | 0 | signaled | 5 | 0 | 5 | 5 | 1 | 35 | 98/84 | 115/93 |
| receipts | 4 | timer-brief | 25 | 0 | 24 | 62 | 3 | 210 | 192/165 | 211/172 |
| receipts | 4 | signaled | 17 | 0 | 17 | 63 | 6 | 205 | 204/152 | 212/167 |
| receipts | 8 | timer-brief | 30 | 3 | 24 | 69 | 9 | 371 | 62/65 | 64/67 |
| receipts | 8 | signaled | 18 | 6 | 16 | 56 | 6 | 262 | 1831/90 | 1832/94 |
| plain | 0 | timer-brief | — | — | 19 | 72 | 8 | 149 | — | — |
| plain | 0 | signaled | — | — | 8 | 15 | 2 | 68 | — | — |
| plain | 4 | timer-brief | — | — | 9 | 41 | 2 | 75 | — | — |
| plain | 4 | signaled | — | — | 16 | 67 | 1 | 140 | — | — |
| plain | 8 | timer-brief | — | — | 11 | 61 | 7 | 304 | — | — |
| plain | 8 | signaled | — | — | 4 | 45 | 2 | 212 | — | — |
| repeat | 0 | timer-brief | — | — | 3 | 19 | 1 | 37 | — | — |
| repeat | 0 | signaled | — | — | 4 | 11 | 0 | 37 | — | — |
| repeat | 4 | timer-brief | — | — | 9 | 23 | 1 | 89 | — | — |
| repeat | 4 | signaled | — | — | 13 | 36 | 2 | 104 | — | — |
| repeat | 8 | timer-brief | — | — | 11 | 79 | 0 | 282 | — | — |
| repeat | 8 | signaled | — | — | 11 | 43 | 2 | 224 | — | — |
| relocks | 0 | timer-brief | 55 | 2 | 52 | 186 | 8 | 271 | 116/213 | 128/225 |
| relocks | 0 | signaled | 21 | 0 | 21 | 81 | 7 | 140 | 94/174 | 116/183 |
| relocks | 4 | timer-brief | 45 | 1 | 42 | 83 | 5 | 265 | 195/201 | 202/222 |
| relocks | 4 | signaled | 40 | 0 | 39 | 63 | 7 | 194 | 169/219 | 198/241 |
| relocks | 8 | timer-brief | 30 | 9 | 28 | 82 | 24 | 457 | 108/1370 | 278/1371 |
| relocks | 8 | signaled | 39 | 13 | 35 | 96 | 24 | 553 | 2305/871 | 2306/873 |

- 满载 plain 与 repeat 合计，车辆状态错槽 22 → 15，IMU 错槽 140 → 88，控制缺输入 586 → 436。四个顺序中有一次控制缺输入反向增加，plain 反序为 79 → 129。半载两轮合计控制缺输入 164 → 244，车辆状态错槽 18 → 29。
- 满载 receipts 的车辆状态未发从 30 降至 18，迟交从 3 增至 6。两次发布 P99 分别从 64 升至 1832、从 67 升至 94 微秒。已发布样本和未发数量须一起看。
- 满载 locks、activation、relocks 各组每侧有 76 个后续窗。采集域确认激活时 GNSS 已无法启动的次数分别为 21 → 29、11 → 18 和 21 → 23。先释放调度锁没有消除跨窗激活延迟。

### 慢回执发生在哪里

用 `4f87b27` 的分析器按同一域、同一窗、相同预约时刻关联命令，记录真实通知和定时等待。按入队时派发器状态分类。下表是两轮锁采样的满载车辆状态，慢回执指已发布且从入队至派发器重新持锁至少 500 微秒。最后两列只计算排队与相应操作的交集达到 500 微秒的监督路径。

| 采样 | 布局 | 未交接 | 定时 | 显式通知 | 慢回执 | 监督 | 定时等待 | 回调 | 解锁 | 自身通知 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | timer-brief | 32 | 512 | 256 | 8 | 2 | 5 | 1 | 2 | 0 |
| locks | signaled | 38 | 474 | 288 | 3 | 1 | 2 | 0 | 0 | 1 |
| relocks | timer-brief | 25 | 528 | 247 | 9 | 4 | 4 | 1 | 4 | 0 |
| relocks | signaled | 28 | 564 | 208 | 14 | 8 | 3 | 3 | 1 | 7 |

每侧各 17 条慢回执。基线 6 条监督路径都与调度锁释放重叠。signaled 的 9 条中，8 条排队与自身显式通知重叠 694–2347 微秒，通知观测区间均记录到非自愿切换。另 1 条与 IMU 的回执记录到相同解锁区间。这 15 条交接和领取的 CPU 读数均相同。两处采样不能证明期间一直在同一 CPU 上运行。

## 车辆状态工作线程的 CPU 位置

为核对交接与领取记录到相同 CPU 的现象，追加[四批对照](stream-chassis-cpu-trials.json)。进程配置两侧均固定为 timer-brief，关闭新的邮箱选项。比较默认 Deployment 与[仅将 chassis_io 工作线程限制在 CPU 18 的试验配置](../applications/autodrive/deployment-chassis-cpu.yaml)。只对测试子线程生效，派发器仍可使用 CPU 12–19。半载竞争进程在 12–15，满载覆盖 12–19，CPU 18 也有竞争。保持普通调度，不独占 CPU，不改变系统设置。

pin 开启锁与激活审计，pinplain 不开额外审计。使用上述相同的探针、顺序与负载，反序交换两个 Deployment。复测时将下文压力命令的第二个部署参数改为 `deployment-chassis-cpu.yaml`，去掉 `--processes-b` 及其值。

| 采样 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU | GNSS | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| pin | 0 | default | 19 | 0 | 18 | 40 | 7 | 155 | 154/173 | 172/181 |
| pin | 0 | pinned | 139 | 0 | 72 | 58 | 6 | 391 | 143/148 | 149/162 |
| pin | 4 | default | 25 | 1 | 22 | 56 | 5 | 196 | 199/181 | 221/199 |
| pin | 4 | pinned | 270 | 1 | 241 | 59 | 7 | 452 | 219/273 | 229/276 |
| pin | 8 | default | 43 | 3 | 35 | 71 | 18 | 488 | 112/77 | 113/79 |
| pin | 8 | pinned | 70 | 9 | 55 | 93 | 26 | 538 | 2640/1468 | 2646/1470 |
| pinplain | 0 | default | — | — | 6 | 95 | 3 | 118 | — | — |
| pinplain | 0 | pinned | — | — | 6 | 17 | 0 | 76 | — | — |
| pinplain | 4 | default | — | — | 24 | 63 | 1 | 236 | — | — |
| pinplain | 4 | pinned | — | — | 241 | 62 | 0 | 478 | — | — |
| pinplain | 8 | default | — | — | 22 | 47 | 12 | 363 | — | — |
| pinplain | 8 | pinned | — | — | 23 | 57 | 10 | 386 | — | — |

追加对照严格计时 0/48。与前十二批合计 2/192，无竞争 2/64、半载和满载各 0/64。半载关闭额外审计，车辆状态错槽从 24 增至 241，控制缺输入从 236 增至 478。满载锁审计的两次发布 P99 也都升高。

锁审计逐条核对 pinned 中已交接任务的领取 CPU，车辆状态均在 18。按交接时派发器与领取时工作线程的 CPU 读数分类。慢领取为交接到领取至少 500 微秒，工作线程错槽还包括交接较晚、领取延迟不足 500 微秒但已到启动上限的情形。

| 竞争 | 布局 | CPU 相同 / 已交接 | 慢领取 | 工作线程错槽 | 慢回执 |
|---:|---|---:|---:|---:|---:|
| 0 | default | 109/792 | 2 | 10 | 0 |
| 0 | pinned | 55/794 | 51 | 66 | 0 |
| 4 | default | 338/793 | 6 | 15 | 1 |
| 4 | pinned | 191/790 | 102 | 231 | 1 |
| 8 | default | 733/772 | 4 | 7 | 3 |
| 8 | pinned | 588/763 | 14 | 18 | 11 |

三档均减少了交接和领取 CPU 相同的次数，却增加了慢领取和工作线程错槽。保持默认继承 CPU 集。下一步先分离显式通知前后、定时等待撤销和工作线程取得邮箱的延迟，按交接时剩余启动时间核对 IMU 与车辆状态的竞争。

## 磁盘接管

用 `080a971` 的接管探针、同一 100 毫秒 DAG 和 Mock、[启动部署](../applications/autodrive/deployment-startup.yaml)做[四批试验](stream-master-wait-trials.jsonl)。仍限 CPU 12–19，使用工作区磁盘，不加人工竞争进程。只在临时目录中注入测试主进程退出。新旧进程按同一时钟判断，首条任务启动延迟仍限 1000 微秒。每批 64 次，两批对调配置。对比[默认实例顺序](../applications/autodrive/processes-page-hint-seal.yaml)和[最早启动上限优先](../applications/autodrive/processes-page-start-limit.yaml)。只改变 `stream_order`，所有提交、回收、独占、对账、同步和逐域授权检查保留。

| 模式 | 顺序 | 尝试 | 首窗失败 | 首窗 IMU 错槽 | 首窗车辆状态错槽 | 首窗 GNSS 错槽 | 到达目标提交 | 通过 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 双备组交替跟随 | 默认 | 64 | 36 | 19 | 17 | 8 | 0 | 0 |
| 双备组交替跟随 | 最早上限 | 64 | 27 | 7 | 16 | 3 | 1 | 0 |
| 首窗后单备组 | 默认 | 64 | 37 | 13 | 23 | 6 | 27 | 0 |
| 首窗后单备组 | 最早上限 | 64 | 37 | 20 | 19 | 3 | 27 | 0 |

首窗错槽按出现该类事件的试验数统计，同一试验可能涉及多种源。交替跟随选择第三至第六窗，按相同目标相邻比较。单备组只在首窗提交后接管，两个二进制参数指向同一个文件，用于交替布局顺序。两种模式都没有通过。单备组中优先处理早截止源时 IMU 仍有退化。

### 规划和目录同步

交替跟随有 127 次在目标前计时失败。63 次在首窗，另 64 次中有 42 次在第二窗失败。后者中按最后一次交接累计，保存结束时已过期 12 次，至开始持久化意图再耗尽 6 次，持久化期间 22 次，此后至授权检查 5 次，其余 19 次检查时仍有余量。持久化期间越界的 22 次中有 16 次已在截止前收齐 Ready。

| 顺序 | 已记录交接 | 规划排队中位 / 最大 | 上一窗文件同步中位 / 最大 | 意图目录同步中位 / 最大 | 意图目录同步至少 2 毫秒 |
|---|---:|---:|---:|---:|---:|
| 默认 | 38 | 19 / 1143 | 449.5 / 851 | 774 / 1736 | 0 |
| 最早上限 | 58 | 2 / 1427 | 435 / 1389 | 826 / 4442 | 3 |

时长单位为微秒。每次成功推进一窗才会增加一条可测交接，交接数量不同。不能据此认定调度顺序改善了规划耗时。唯一到达目标的交替跟随试验在旧主回收时已超时。

### 等待旧主退出

同时启用 `--audit-stops --audit-wait`。测试父进程在原有 `wait4` 前调用 `waitid`，只观察旧主，不消耗退出状态。两次系统调用的子进程身份、退出方式和状态必须相符。仍须回收旧组所有工作进程。额外调用的时间计入实测，父进程观察到退出还包含自身调度延迟。

单备组 54 次提交后都拒绝接管。按首个耗尽余量的观测阶段，保存 3 次、等待旧主退出并回收 35 次、回收工作进程 3 次、身份核验 1 次、接管校验的目录同步 10 次、加载镜像 1 次。还有 1 次在加载结束时只余 14 微秒，未记录校验完成，单列为校验未完成。两种模式都未获得备组新意图的目录同步记录。

| 单备组顺序 | 提交数 | 退出前采样至父进程观察到退出 | 观察到退出至 wait4 回收 | 旧主退出总时间 | 工作进程回收 |
|---|---:|---:|---:|---:|---:|
| 默认 | 27 | 2360 | 17 | 2369 | 30 |
| 最早上限 | 27 | 2390 | 16 | 2400 | 38 |

各列为独立中位数，单位微秒。54 次父进程均在旧主退出前已开始等待。42 次从旧主退出前采样到父进程观察到退出至少 2 毫秒，观察后到 `wait4` 返回最多 100 微秒。下一步优先核对旧主退出期间的资源释放与父进程重新获得 CPU 的延迟，保持退出确认和旧组回收。

## 复核

在 Edge 根目录使用对应的 Release 探针。压力对照每次指定新目录，反序交换两份进程配置。activation 只保留 `--audit-activation`，receipts 改为 `--audit-receipts`，plain 和 repeat 去掉两个审计开关。复测 relocks 使用相同的两个开关。各批保留输入、探针、逐次输出的 SHA-256 和分组统计。锁审计另保留各次车辆状态交接计数和排队至少 500 微秒的同刻命令。全量逐任务日志未入库。退出码 3 表示有计时或接管试验未通过。

```sh
p=applications/autodrive
out=$(mktemp -d build/signaled-XXXXXXXX)
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-timer-brief.yaml" "$out/locks" \
  --processes-b "$p/processes-receipt-signaled.yaml" \
  --cpus 12,13,14,15,16,17,18,19 --windows 20 --audit-locks --audit-activation
python3 -B benchmarks/stream_publication.py "$out/locks" vehicle_status --queue-threshold-us 500
python3 -B benchmarks/stream_activation.py "$out/locks" gnss 500 --consumer control --worker 2
mkdir "$out/checkpoints"
taskset -c 12-19 python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$p/dag.yaml" "$p/deployment-startup.yaml" "$p/mock.yaml" \
  "$p/processes-page-hint-seal.yaml" --alternate-processes "$p/processes-page-start-limit.yaml" \
  --mode paired-layout --directory "$out/checkpoints" --rounds 64 \
  --max-first-start-us 1000 --audit-stops --audit-wait > "$out/paired.jsonl"
python3 -B benchmarks/stream_boundary.py review/stream-master-wait-trials.jsonl \
  --slack --exits --timing --sync-threshold-us 2000
```

磁盘反序交换两份进程配置。单备组改用 `--mode hot --binary-b build/test_stream_takeover`。旧主退出分段在 `exits` 中，按原有 `master_exit_us` 只计一次。

本机主机回归排除 CUDA 设备用例。未验证目标负载的长期时限、真实业务对账、独立见证、设备隔离、掉电恢复及正式发布。
