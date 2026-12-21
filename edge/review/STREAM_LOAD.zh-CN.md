# 三域激活、车辆状态发布与热备接管

**严格计时通过 4/72，满载 0/24。维持默认阻塞等待 Load。** 满载关闭额外采样时，短轮询两种顺序的控制缺输入都减少。完整审计下 GNSS 迟激活反而从 19/76 升至 35/76。两个信号都值得复测，不能据此变更默认策略。

## 本机对照

- 本机普通调度 CPU 12–19，使用 [100 毫秒 DAG](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment.yaml)、[CPU Mock](../applications/autodrive/mock.yaml)。保持原时限、进程布局和预约，未修改系统或重置设备。
- 先用 Release `82039c2` 跑同配置 [timer-brief](../applications/autodrive/processes-receipt-timer-brief.yaml) 完整审计，严格通过 0/12。满载有 12 次 GNSS 迟激活，其中 9 次在 Ready 到齐时已过启动界限。尝试减少 Register 后的休眠唤醒。
- Release `2772c4d` 对照 [load](../applications/autodrive/processes-receipt-load.yaml)，仅增加 `stream_load_poll_us: 100`。从后续窗发 Register 起最多轮询 100 微秒，预算到期回到原等待。首窗、恢复首窗、原握手截止时刻、授权条件不变。基线不轮询。
- 每次 20 窗，0、4、8 个竞争进程各跑 ABBA，再调换布局重复。依次做完整审计（locks 加 activation）、只采回执（receipts）、关闭额外采样（plain）。六批串行，与编译、回归分开。后台负载未固定，期间有离线分析和 Git 操作。完整审计在回调中输出更多字段，可能影响下一窗。
- 72 次中通过 4 次。零竞争 3/24，半载 1/24，满载 0/24。两种布局各通过 2 次。其余均保留退出码 3。同配置预试验单列。

## 车辆状态和控制

按四次运行合计。每行有 800 个跨进程绑定的车辆状态实例，未发和迟交按生产实例去重，以最早消费时限判迟交。三列错槽只统计对应源。缺输入按控制实例计。回执和发布是已发布车辆状态从完成到处理回执和发布的 P99 微秒，正序与反序分列在斜线两侧。未采样记作“—”。

| 采样 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU | GNSS | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | 0 | timer-brief | 4 | 0 | 4 | 11 | 2 | 49 | 178/121 | 191/125 |
| locks | 0 | load | 7 | 0 | 7 | 11 | 3 | 61 | 118/109 | 128/119 |
| locks | 4 | timer-brief | 24 | 0 | 24 | 87 | 5 | 208 | 205/209 | 220/238 |
| locks | 4 | load | 16 | 0 | 15 | 32 | 4 | 156 | 175/239 | 184/258 |
| locks | 8 | timer-brief | 46 | 7 | 36 | 89 | 24 | 495 | 2072/122 | 2076/124 |
| locks | 8 | load | 43 | 8 | 41 | 75 | 37 | 574 | 67/1735 | 90/1736 |
| receipts | 0 | timer-brief | 10 | 0 | 9 | 10 | 1 | 43 | 150/156 | 173/167 |
| receipts | 0 | load | 6 | 0 | 6 | 13 | 0 | 31 | 129/84 | 143/106 |
| receipts | 4 | timer-brief | 7 | 0 | 7 | 23 | 1 | 56 | 168/206 | 174/220 |
| receipts | 4 | load | 10 | 0 | 10 | 23 | 3 | 151 | 140/139 | 147/266 |
| receipts | 8 | timer-brief | 19 | 7 | 14 | 49 | 8 | 373 | 963/548 | 966/553 |
| receipts | 8 | load | 22 | 3 | 17 | 54 | 17 | 334 | 88/153 | 89/193 |
| plain | 0 | timer-brief | — | — | 3 | 13 | 1 | 37 | — | — |
| plain | 0 | load | — | — | 5 | 15 | 0 | 32 | — | — |
| plain | 4 | timer-brief | — | — | 7 | 17 | 1 | 86 | — | — |
| plain | 4 | load | — | — | 12 | 33 | 1 | 109 | — | — |
| plain | 8 | timer-brief | — | — | 18 | 63 | 11 | 344 | — | — |
| plain | 8 | load | — | — | 12 | 47 | 4 | 259 | — | — |

满载 plain 的控制缺输入正序 157 → 131、反序 187 → 128，但半载合计从 86 增到 109。满载 receipts 的发布 P99 两次都降低，控制缺输入反序却从 201 增到 259。满载 locks 的发布 P99 正反方向相反。未把缺失的发布算成零延迟。

## 首个越界位置

每个满载布局取 4 次运行的 76 个后续窗。GNSS 首个预约在窗起点后 3000 微秒，槽长 500 微秒，最少执行 1 微秒。采集域接受激活时达到预约加 500 微秒即无法启动。先按主进程的时序检查上窗排空、回调、下窗准备、计划、监督和全部 Ready，再检查目标域 Activate 的发送、接收与确认。表内为首次观察到越界的次数。控制关联数只沿每个缺输入实例记录的首个缺失端口回溯，按运行隔离。

| 布局 | 上窗回调结束 | 准备命令发完 | Ready 到齐 | 收到 Activate | 迟激活合计 | 关联控制缺输入 | 监督开始至 Ready 中位，按时/迟激活，微秒 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 预试验 | 0 | 0 | 9 | 3 | 12 | 147 | 553/3433 |
| timer-brief | 0 | 1 | 17 | 1 | 19 | 228 | 780/3484 |
| load | 3 | 1 | 28 | 3 | 35 | 362 | 420/3637 |

- 对照组和试验组在 Ready 到齐时首次越界的 45 窗关联 494 条控制缺输入。最后 Ready 来自 driving 的有 30 窗，perception 10 窗，capture 5 窗。45 个最后到达分支中，最长区间为发 Load 到收到 Load 的有 15 个，开始准备到收到准备命令 10 个，发 Register 到主进程收到 8 个，收到 Load 到发 Ready 8 个，Ready 传递 3 个，收到准备到发 Register 1 个。这些分支与主进程并行，不能直接累加。接收时间包括调度和校验，无法单凭它判断内核抢占。
- 满载每个布局有 228 次域握手。Register 到收到 Load 不超过 100 微秒的从 168 次减到 111 次，发 Load 到接收至少 500 微秒的从 17 次变为 16 次。前者包含发送时间和调度等待，不代表轮询命中数。缩短这一段的效果不足以覆盖整体回退。
- 两布局发完准备命令至主进程取得计划的最大值为 30 和 29 微秒，仅适用于本组普通滚动窗。磁盘接管另行评估。下一步优先分解 driving 域准备命令和 Register 往返，在相同采样开销下复测。保留所有域 Ready 屏障。

## 旧主退出与备组目录同步

仅复算[既有接管记录](STREAM_PAIRED_INTENT.zh-CN.md)，未增加接管次数。先复核四份归档的 1760 次试验。选取主组提交后剩余 2501–2750 微秒且有备组标记记录的样本，分别列出在备组目录同步期间越界和最终通过的子集。开始时已经越界、目录同步后才失败或缺少标记的样本不进入这两列，原验收分母不变。

| 归档 | 同步越界/通过 | 等到丢主通知 | 通知后至收回旧主 | 收回工作进程 | 同步开始时余量 | 目录同步 |
|---|---:|---:|---:|---:|---:|---:|
| retiring-hint | 22/5 | 1210.5/923 | 33/31 | 407.5/676 | 287.5/696 | 548/495 |
| paired-intent | 100/7 | 1178/1056 | 36/30 | 468.5/241 | 313.5/668 | 563.5/497 |
| prelink | 26/1 | 1315.5/1104 | 41/33 | 326/267 | 241/684 | 551/543 |
| planner-park | 64/12 | 1162.5/1004 | 28.5/41 | 464/429.5 | 332.5/636.5 | 542/490 |

时间均为各列中位微秒。通知发生在等旧主退出期间，不能重复计时。越界组在四份记录中等到通知均更晚，工作进程回收方向不一致。通过组很小，不能当成因果证明。接下来分解提交后至丢主通知前的工作，检查可移出该时段的清理开销。保留旧组清空、独占、对账、持久化屏障和逐域授权。

## 复核方法

在 Edge 根目录使用新目录。反序交换两个配置，只采回执时把两个审计参数换成 `--audit-receipts`，关闭额外采样时去掉两个参数。计时失败返回 3，仍需复核。使用 `c78373b` 的分析脚本核对原始输出。[摘要](stream-load-trials.json)含配置、探针和各次输出的 SHA-256、退出码、统计及逐窗激活分段，未包含全量逐任务日志。

```sh
p=applications/autodrive
out=$(mktemp -d build/load-XXXXXXXX)
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-timer-brief.yaml" "$out/a" \
  --processes-b "$p/processes-receipt-load.yaml" \
  --cpus 12,13,14,15,16,17,18,19 --windows 20 --audit-locks --audit-activation
python3 -B benchmarks/stream_activation.py "$out/a" gnss 500 --consumer control
python3 -B benchmarks/stream_publication.py "$out/a" vehicle_status
```

复算退出分段时使用 `benchmarks/stream_boundary.py` 的 `summarize(lines, trace_slack=True, exits=True)` 做完整校验。对每条有 `standby_intent` 的到达记录取 `p = slack_path(row)` 和 `x = exit_sample(row)[1]`。要求 `2500 < p["save"] <= 2750`。同步越界满足标记的 `directory_begin_us < p["restore"] <= directory_end_us`。通过组取 `row["passed"]` 为真的样本。分别统计 `x` 的 `master_to_notice_us`、`notice_to_reap_us`、`worker_reap_us`、恢复余量减目录开始和目录结束减开始。
