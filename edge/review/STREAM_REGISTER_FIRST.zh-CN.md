# 登记轮询起点与跨窗激活

**保留默认阻塞等待，生产验收未通过。** 从首条有效登记起轮询 500 微秒，关闭额外采样时，满载控制缺输入从 191 增至 255。独立的 50 微秒对照合计从 255 减至 249，但正反向结果相反。严格计时通过 1/192，唯一一次为半载的阻塞基线。磁盘交替跟随按原时限接管 0/256，只有 6 次达到目标提交。

## 试验范围

[上轮](STREAM_LOAD_SCOPE.zh-CN.md)满载时，在 380 份启用了 Load 轮询的后继域记录中，260 次在 Master 受理 Register 时就已耗尽工作进程的轮询预算。重看全体 456 个满载后继窗，403 个分多批受理登记。工作进程发送返回至 Master 受理达到 500 微秒的后续批次登记有 103 次，其中 97 次对应的 Master 运行队列增量至少 500 微秒。由此检查能否减少 Master 受理后续登记时的唤醒延迟。

[进程配置](../docs/PROCESSES.zh-CN.md)新增 `stream_register_poll_start: first`。从主进程核验第一条 Register 的同一时戳起算，仅在后继窗使用。首批仍阻塞，其余登记共享一次预算。处理第一批和发送 Load 也占用预算。收齐立即停止，不依赖业务名称。不改变原有进展期限、凭据校验、全域 Ready 屏障、激活上限、存储同步与故障封锁。选择 `first` 必须配置正的 `stream_register_poll_us`。仅配置预算时仍从监督入口算起，两个字段均省略时不轮询。

- 使用 `9fa1c45` 对应的 Release 探针、[100 毫秒 DAG](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment.yaml)和 [CPU Mock](../applications/autodrive/mock.yaml)。所有节点均使用测试数据。普通调度，逻辑 CPU 12–19。保留车辆状态回执定时器和 GNSS 窗内提前量下限 40 微秒。
- 无前缀的批次比较[阻塞](../applications/autodrive/processes-receipt-timer-brief.yaml)与[首条登记起 500 微秒](../applications/autodrive/processes-receipt-register-first.yaml)。前缀 p 用[监督入口起 500 微秒](../applications/autodrive/processes-receipt-register-supervision.yaml)作独立对照。前两组满载的首条登记方案共有 227 条后续登记。以首条受理为零点，工作进程发送返回偏移不超过 50 微秒的有 33 条，不超过 500 微秒的有 57 条，均含负偏移。为检查长轮询的影响，追加前缀 s 的[首条登记起 50 微秒](../applications/autodrive/processes-receipt-register-brief.yaml)与阻塞的独立对照。未跨组拼接基线。
- 每批顺序使用 0、4、8 个竞争进程，分别代表无额外竞争、半载、满载，固定在从 CPU 12 起的对应数量的核上。每档 ABBA 四次，每次 20 窗。每组有正向和反向两批，反向交换 A 与 B。压力试验和磁盘试验串行执行，原始数据离线复核使用其他 CPU。主机背景负载未固定。

### 复测

从 Edge 目录显式构建 `edge_process_receipts` 和 `test_stream_takeover`。以下为正向锁审计批次。仅开启回执审计时将三个审计开关换成 `--audit-receipts`，关闭额外审计时省略。计时未通过保留退出码 3。

```sh
p=applications/autodrive
a=$p/processes-receipt-timer-brief.yaml
b=$p/processes-receipt-register-first.yaml
out=$(mktemp -d build/check-register-XXXXXXXX)/locksa
taskset -c 12-19 python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" "$a" "$out" \
  --processes-b "$b" --cpus 12,13,14,15,16,17,18,19 --windows 20 \
  --audit-locks --audit-master-queue --audit-worker-queue
python3 -B benchmarks/stream_placement.py "$out" "$a" "$b" --slow-us 500
python3 -B benchmarks/stream_impact.py "$out" control --start-limits
python3 -B benchmarks/stream_waits.py "$out" control "$p/deployment.yaml" "$a" "$p/deployment.yaml" "$b"
```

## 车辆状态和控制输入

[压力记录](stream-register-first-trials.json)保留输入和回执的哈希、各次结果及逐窗观测。locks 组启用锁、主进程与域调度线程排队、激活等审计，receipts 仅开启回执审计，plain 关闭额外审计。每行共 4 次运行。未发与迟交按绑定的 800 个车辆状态实例去重，按最早消费上限计。错槽和缺输入按节点实例统计。回执和发布为已发布车辆状态从完成到回执处理、从完成到发布的 P99 微秒，按正向/反向列出。“—”表示未采样。

| 采样 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU | GNSS | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | 0 | timer-brief | 9 | 0 | 9 | 17 | 8 | 142 | 103/106 | 124/203 |
| locks | 0 | register-first | 11 | 1 | 11 | 24 | 4 | 106 | 102/186 | 134/198 |
| locks | 4 | timer-brief | 15 | 1 | 14 | 58 | 6 | 184 | 209/170 | 237/178 |
| locks | 4 | register-first | 53 | 2 | 50 | 107 | 12 | 309 | 240/275 | 253/349 |
| locks | 8 | timer-brief | 43 | 5 | 37 | 72 | 23 | 544 | 103/56 | 112/65 |
| locks | 8 | register-first | 52 | 4 | 40 | 57 | 30 | 557 | 70/85 | 72/93 |
| receipts | 0 | timer-brief | 11 | 0 | 11 | 28 | 1 | 78 | 160/109 | 168/141 |
| receipts | 0 | register-first | 5 | 0 | 5 | 26 | 1 | 63 | 172/113 | 184/145 |
| receipts | 4 | timer-brief | 6 | 1 | 6 | 32 | 0 | 51 | 206/193 | 214/210 |
| receipts | 4 | register-first | 10 | 0 | 10 | 48 | 3 | 95 | 203/140 | 209/147 |
| receipts | 8 | timer-brief | 38 | 3 | 30 | 49 | 13 | 462 | 632/43 | 635/48 |
| receipts | 8 | register-first | 33 | 5 | 26 | 90 | 17 | 442 | 79/54 | 86/56 |
| plain | 0 | timer-brief | — | — | 25 | 152 | 12 | 262 | — | — |
| plain | 0 | register-first | — | — | 15 | 96 | 2 | 166 | — | — |
| plain | 4 | timer-brief | — | — | 17 | 51 | 1 | 141 | — | — |
| plain | 4 | register-first | — | — | 14 | 38 | 1 | 137 | — | — |
| plain | 8 | timer-brief | — | — | 8 | 36 | 3 | 191 | — | — |
| plain | 8 | register-first | — | — | 10 | 45 | 5 | 255 | — | — |
| plocks | 0 | register-supervision | 18 | 0 | 16 | 22 | 2 | 75 | 116/119 | 139/164 |
| plocks | 0 | register-first | 10 | 0 | 10 | 18 | 3 | 96 | 143/140 | 196/151 |
| plocks | 4 | register-supervision | 34 | 0 | 32 | 91 | 14 | 364 | 210/184 | 281/200 |
| plocks | 4 | register-first | 29 | 0 | 26 | 51 | 7 | 163 | 143/124 | 154/134 |
| plocks | 8 | register-supervision | 60 | 6 | 50 | 89 | 38 | 592 | 131/91 | 145/95 |
| plocks | 8 | register-first | 62 | 7 | 54 | 130 | 44 | 656 | 338/839 | 341/848 |
| preceipts | 0 | register-supervision | 5 | 0 | 5 | 20 | 0 | 37 | 134/111 | 150/136 |
| preceipts | 0 | register-first | 18 | 1 | 16 | 48 | 9 | 199 | 166/196 | 188/225 |
| preceipts | 4 | register-supervision | 9 | 0 | 8 | 25 | 0 | 81 | 180/139 | 188/151 |
| preceipts | 4 | register-first | 8 | 0 | 8 | 21 | 1 | 109 | 163/125 | 177/132 |
| preceipts | 8 | register-supervision | 27 | 3 | 24 | 63 | 15 | 393 | 71/55 | 73/58 |
| preceipts | 8 | register-first | 41 | 8 | 31 | 52 | 13 | 412 | 1700/63 | 1705/66 |
| pplain | 0 | register-supervision | — | — | 13 | 63 | 6 | 186 | — | — |
| pplain | 0 | register-first | — | — | 27 | 139 | 13 | 324 | — | — |
| pplain | 4 | register-supervision | — | — | 20 | 39 | 5 | 138 | — | — |
| pplain | 4 | register-first | — | — | 20 | 49 | 3 | 167 | — | — |
| pplain | 8 | register-supervision | — | — | 11 | 51 | 7 | 400 | — | — |
| pplain | 8 | register-first | — | — | 12 | 37 | 6 | 331 | — | — |
| slocks | 0 | timer-brief | 3 | 1 | 3 | 21 | 2 | 58 | 169/136 | 181/142 |
| slocks | 0 | register-brief | 15 | 0 | 15 | 46 | 5 | 125 | 123/129 | 137/143 |
| slocks | 4 | timer-brief | 25 | 0 | 24 | 68 | 12 | 255 | 226/173 | 254/203 |
| slocks | 4 | register-brief | 38 | 0 | 35 | 77 | 6 | 267 | 205/185 | 247/191 |
| slocks | 8 | timer-brief | 29 | 8 | 25 | 105 | 19 | 503 | 2254/794 | 2258/796 |
| slocks | 8 | register-brief | 35 | 7 | 32 | 83 | 26 | 501 | 941/79 | 944/83 |
| splain | 0 | timer-brief | — | — | 5 | 13 | 2 | 92 | — | — |
| splain | 0 | register-brief | — | — | 6 | 17 | 0 | 55 | — | — |
| splain | 4 | timer-brief | — | — | 19 | 50 | 4 | 160 | — | — |
| splain | 4 | register-brief | — | — | 14 | 57 | 5 | 161 | — | — |
| splain | 8 | timer-brief | — | — | 11 | 67 | 3 | 255 | — | — |
| splain | 8 | register-brief | — | — | 10 | 64 | 7 | 249 | — | — |

- 未开额外审计，从阻塞改到首条起 500 微秒后，满载控制缺输入正向从 59 增至 98，反向从 132 增至 157，合计从 191 增至 255。无额外竞争时合计从 262 降至 166，但一批增加 17，另一批减少 113。半载合计从 141 减至 137，两批变化方向也相反。
- 同为 500 微秒预算，未开额外审计，改为从首条登记起算后，满载控制缺输入从 400 降至 331。无额外竞争时从 186 增至 324，半载从 138 增至 167。满载锁审计中控制缺输入从 592 增到 656，IMU 错槽从 89 增到 130。
- 对照阻塞，仅开回执审计，首条起 500 微秒的满载车辆状态未发布从 38 降至 33，迟交从 3 增至 5。发布 P99 正向从 635 降到 86 微秒，反向从 48 增到 56 微秒。控制缺输入从 462 降至 442，但分别为 192 → 264 和 270 → 178。每侧只有四次运行，背景负载及采样会改变结果。
- 追加的 50 微秒对照在无额外审计时，满载控制缺输入正向从 145 降到 58，反向从 110 增到 191，合计从 255 减到 249。半载从 160 增到 161，无额外竞争从 92 减到 55。满载锁审计的车辆状态发布 P99 两批均下降，但未发布从 29 增到 35，车辆状态错槽从 25 增到 32。

## 首批和后续登记

每行 76 个后继窗，各有 3 个域登记。“一次收齐”统计只用一批就收齐登记的窗口。尝试数、首次受理和首末间隔列为中位数，首次受理由进入监督算起，耗时单位微秒。间隔慢指首末受理相距至少 500 微秒。首批及后续慢登记均从发送返回算到受理，阈值 500 微秒。后续非阻塞是由非阻塞轮询受理的后续登记数。伴排队指后续慢登记中对应 poll 的主线程排队增量至少 500 微秒。非阻塞调用没有该计数。Ready 越界和激活越界分别为 GNSS 等齐就绪时首次越界、受理激活时已经越界的窗口数。

| 采样 | 竞争 | 布局 | 一次收齐 | 尝试数 | 首次受理 | 首末间隔 | 间隔慢 | 首批慢 | 后续登记 | 后续非阻塞 | 后续慢 | 伴排队 | Ready 越界 | 激活越界 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | 0 | register-first | 18 | 1 | 97.5 | 53.5 | 0 | 0 | 89 | 89 | 0 | 0 | 2 | 4 |
| locks | 4 | register-first | 35 | 1 | 64 | 308 | 23 | 5 | 74 | 47 | 0 | 0 | 4 | 8 |
| locks | 8 | register-first | 5 | 362 | 32 | 1426 | 67 | 9 | 115 | 25 | 27 | 23 | 25 | 27 |
| locks | 0 | timer-brief | 17 | 0 | 96 | 62 | 0 | 0 | 93 | 0 | 0 | 0 | 4 | 7 |
| locks | 4 | timer-brief | 28 | 0 | 60.5 | 179.5 | 0 | 1 | 84 | 0 | 0 | 0 | 3 | 4 |
| locks | 8 | timer-brief | 6 | 0 | 32 | 351.5 | 23 | 13 | 120 | 0 | 7 | 7 | 15 | 22 |
| plocks | 0 | register-first | 13 | 2 | 69.5 | 70 | 12 | 1 | 98 | 86 | 1 | 0 | 0 | 1 |
| plocks | 4 | register-first | 31 | 1 | 65 | 247.5 | 21 | 1 | 74 | 51 | 1 | 0 | 4 | 6 |
| plocks | 8 | register-first | 5 | 332 | 39 | 1673.5 | 62 | 14 | 112 | 33 | 29 | 28 | 37 | 42 |
| plocks | 0 | register-supervision | 2 | 27.5 | 46.5 | 110 | 11 | 0 | 143 | 133 | 0 | 0 | 1 | 2 |
| plocks | 4 | register-supervision | 20 | 144.5 | 50 | 481.5 | 36 | 5 | 101 | 49 | 0 | 0 | 9 | 10 |
| plocks | 8 | register-supervision | 6 | 351 | 25 | 1793.5 | 64 | 18 | 128 | 29 | 30 | 30 | 29 | 34 |
| slocks | 0 | register-brief | 8 | 6 | 54.5 | 183 | 0 | 0 | 107 | 43 | 0 | 0 | 0 | 3 |
| slocks | 4 | register-brief | 23 | 3 | 57 | 232 | 2 | 4 | 91 | 22 | 0 | 0 | 4 | 5 |
| slocks | 8 | register-brief | 3 | 28.5 | 59.5 | 403.5 | 31 | 4 | 126 | 12 | 13 | 12 | 23 | 25 |
| slocks | 0 | timer-brief | 5 | 0 | 52.5 | 161.5 | 1 | 1 | 116 | 0 | 0 | 0 | 0 | 0 |
| slocks | 4 | timer-brief | 35 | 0 | 123 | 176.5 | 5 | 3 | 72 | 0 | 0 | 0 | 6 | 8 |
| slocks | 8 | timer-brief | 9 | 0 | 64.5 | 388.5 | 24 | 16 | 123 | 0 | 11 | 9 | 13 | 16 |

- 首条起 500 微秒相对阻塞，满载首末受理间隔中位从 351.5 增至 1426 微秒，后续慢登记从 7 增至 27，其中伴排队从 7 增至 23。首条起算时如果所有域在初次阻塞调用中同时就绪，轮询尝试为零。首次受理时刻和域顺序均未预设。
- 相对监督入口起 500 微秒，首条起算在满载时把首末间隔中位从 1793.5 降至 1673.5 微秒，等齐 Ready 时越界却从 29 增至 37。后续慢登记只从 30 减到 29。不能只按单段等待选取策略。
- 追加的 50 微秒对照中，满载首批慢登记从 16 减到 4，后续慢登记从 11 增到 13，激活越界从 16 增至 25。只有 12/126 条后续登记由非阻塞轮询受理。
- 满载共 456 个后继窗。GNSS 错槽 176 次，其中 166 次在受理激活时已越界，这 166 次车辆状态和 IMU 也同时错槽。等齐 Ready 时越界 142 次，其中最后就绪域有 77 次还在等 Load，37 次仍在准备。77 次中有 56 次 Master 还在受理登记，21 次已进入 Ready 阶段。

## 车辆状态回执与缺失链

- 满载锁审计的 3353 个控制缺输入中，首条缺失链可追溯到 GNSS 的有 2170 个，其中 1877 个在激活时已越界。422 个追溯到车辆状态，其中 166 个在激活时越界，101 个在监督检查时越界，37 个在领取时越界。此处计入首窗，同一源实例可影响多个控制实例。
- 4800 个车辆状态绑定实例中 281 个未发布，37 个迟交。41 个已发布实例的回执排队至少 500 微秒，包含全部 37 个迟交。最长排队 3658 微秒。
- 41 次慢排队中，入队时调度线程处于监督阶段的有 25 次，定时等待 14 次，观察回调 2 次。监督阶段中 24 次的回执等待区间与调度锁解锁调用重叠至少 500 微秒。这 25 次的派发与领取 CPU 端点均相同。该时段包括调用返回前的抢占，无法由此推定锁被持有的实际时长。后续应对照同刻 IMU 信号、工作线程领取位置和解锁后调度线程恢复时刻。

## 磁盘检查点与交替跟随

[四批原始记录](stream-register-first-takeover.jsonl)使用同一 DAG、Mock 和 [启动部署](../applications/autodrive/deployment-startup.yaml)。每批 64 次。以[阻塞](../applications/autodrive/processes-page-start-limit.yaml)、[监督入口起 500 微秒](../applications/autodrive/processes-page-register-supervision.yaml)为两个独立基线，分别与[首条登记起 500 微秒](../applications/autodrive/processes-page-register-first.yaml)对照。后两批倒序交换两侧。目标第 3–6 窗，首窗不启用登记轮询。按原激活边界及首启动 1000 微秒上限验收。2 毫秒只作慢同步诊断。未重复单备组首窗对照，该路径不使用后继登记策略。

```sh
p=applications/autodrive
taskset -c 12-19 python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$p/dag.yaml" "$p/deployment-startup.yaml" "$p/mock.yaml" "$p/processes-page-start-limit.yaml" \
  --alternate-processes "$p/processes-page-register-first.yaml" \
  --directory "$(mktemp -d build/check-takeover-XXXXXXXX)" --mode paired-layout \
  --audit-stops --audit-wait --audit-parent --rounds 64 --max-first-start-us 1000
python3 -B benchmarks/stream_boundary.py review/stream-register-first-takeover.jsonl \
  --slack --exits --timing --sync-threshold-us 2000
```

前两列次数按尝试统计，每行 64 次。后继交接包含目标前所有实际记录的交接，同一尝试可贡献多次。其后各列只计对应阶段余量为正的交接。两项齐备要求意图完成且 Ready 到齐。

| 对照 | 布局 | 首窗失败 | 目标提交 | 后继交接 | 持久化后 | 观察后 | 准备前 | 发送后 | 入队 | 意图开始 | 目录同步前 | 同步后 | 两项齐备 | 放行检查 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 阻塞 | 阻塞 | 26 | 4 | 52 | 49 | 47 | 47 | 45 | 45 | 44 | 44 | 30 | 29 | 24 |
| 阻塞 | 首条 | 28 | 1 | 50 | 43 | 42 | 42 | 41 | 41 | 39 | 37 | 32 | 28 | 25 |
| 同预算 | 监督入口 | 32 | 0 | 39 | 36 | 35 | 35 | 35 | 35 | 33 | 31 | 22 | 22 | 18 |
| 同预算 | 首条 | 35 | 1 | 46 | 41 | 40 | 40 | 40 | 40 | 40 | 38 | 26 | 25 | 22 |

- 256 次中只有 6 次到达目标提交。分别有 1 次在保存、1 次在观察、2 次在旧主退出、2 次在工作进程回收时越界。没有一次通过原接管时限。其余 250 次没有执行到目标故障点，不能全部归因于备组。
- 121 次在首窗就因计时或完成条件未通过而退出。此时新策略尚未启用。120 次有计时事件，另 1 次仅缺一份输入。按最早观察时刻并列计，82 次涉及车辆状态或 IMU，其中 15 次两者都在最早一组。22 次试验中共 33 对车辆状态和 IMU 在相同计划时刻、相同观察时刻发生错槽。
- 187 次后继交接中，89 次放行检查时仍有余量。沿意图分支优先统计首次越界，18 次在前窗持久化结束时已经越界，5 次在观察、3 次在发送 Prepare、5 次在规划排队、6 次在意图开始至目录同步前、40 次在目录同步、6 次在等齐 Ready、15 次在后续检查期间越界。两条分支分别统计，42 次都超时，35 次仅意图超时，6 次仅 Ready 超时，104 次均按时。
- 规划排队中位 2 微秒，最长 2193 微秒。最长一次入队时已经晚 66 微秒。5 次排队期间首次越界均在交接到第二窗时发生，入队余量 534–765 微秒，规划线程实际开始工作时晚 13–17 微秒。即使提示状态是正在轮询，也不能保证及时取得锁。
- 前窗正文同步中位 413 微秒，最长 2806 微秒。意图目录同步中位 868 微秒，最长 6224 微秒。跨过放行上限的 40 次目录同步中，开始时余量中位为 779.5 微秒，只有 3 次同步达到 2 毫秒。后续应同时检查进入屏障前的余量和存储延迟，不能省略同步或延后放行上限。

## 回归与验收状态

- Release 和启用 CUDA 编译的主机回归各 70/70，排除硬件用例。首轮 ASan + UBSan 69/70，`stream_coverage` 的单线程观察断言失败。约 2496 微秒内读取 6 次，最后仍是两个线程，随后枚举只看到了主线程。没有同时刻证据可以判定根因。停止并行编译后同配置全套复跑 70/70。此项保留为未解决问题。
- 补充失败诊断后，三套构建的 `stream_cut`、`stream_coverage`、`stream_seal` 分别复跑 3/3。负例主动保留一个辅助线程，确认检查仍须失败。未放宽 2 毫秒观察期，未更改运行时 join 和收集前检查。
- 两种 500 微秒触发时刻在回执和磁盘配置中各运行三窗，4 次均通过，核对 888 个 CPU 端点字段。首窗不轮询，8 个后继窗均按清单触发。六批锁审计共复核 111456 个 CPU 端点、1368 个后继窗和 4104 条登记。每个后继窗将登记等待与主线程实际 poll、工作线程登记发送和受理时刻交叉核对。
- 仅为主机 CPU Mock 验证，未改变系统设置，未使用特权调度，未对设备或机器复位、断电。第 5、6 项仍未通过。服务管理、备组重建、连续故障、真实业务对账、目标负载长测、独立见证、GPU 隔离和物理掉电验证仍见[交付清单](../docs/DELIVERY.zh-CN.md)。
