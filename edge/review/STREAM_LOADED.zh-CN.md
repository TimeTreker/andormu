# 工作进程接收 Load、车辆状态回执和热备接管

**压力严格计时通过 4/192，半载和满载均为 0/64。保持默认阻塞等待。** 等各域处理 Load 后再轮询，在共享 CPU 的两种激活审计下把 200 微秒内全域收到 Load 的窗口从 17/152 提高到 130/152。但关闭额外审计后，相对阻塞等待，满载控制缺输入从 296 增至 452。生产验收未通过。

## 可选的 Ready 等待

[上一轮](STREAM_READY_POLL.zh-CN.md)发现主进程收齐登记后立刻轮询时，工作进程常在轮询预算用尽后才记录收到 Load。本轮加入 [loaded](../applications/autodrive/processes-receipt-loaded.yaml)。仅在普通滚动后续窗内，各域核对 Load 后才写当前版本。主进程在监督循环中看到全部匹配的版本才可使用零超时 poll。提示不会唤醒阻塞中的主进程，仍须收到并核验每一条 Ready。200 微秒上限始终从最后一次受理 Register 算起，预算用完恢复阻塞等待。首窗和接管首窗不轮询。可选项和恢复签名见[部署说明](../docs/PROCESSES.zh-CN.md)。

使用 `ae65a3a` 的 Release 探针、[100 毫秒 DAG](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment.yaml)与 [CPU Mock](../applications/autodrive/mock.yaml)。普通用户调度，逻辑 CPU 12–19，0、4、8 个竞争进程分别表示无竞争、半载和满载。每次 20 窗，每批在每个负载下按 ABBA 运行，随后对调配置再测。各批串行，和主机回归、构建及磁盘试验分开。离线核对和 Git 操作可能并行，背景负载未固定。

- locks、activation、receipts、plain 对比 [ready](../applications/autodrive/processes-receipt-ready.yaml) 和 loaded。依次启用锁与激活审计、激活审计、回执审计、关闭额外审计。
- fixed 与 fixedplain 使用 [separate-ready](../applications/autodrive/processes-receipt-separate-ready.yaml) 和 [separate-loaded](../applications/autodrive/processes-receipt-separate-loaded.yaml)，主进程调度线程固定在 19，工作进程调度线程避开 19，算子线程和竞争进程仍可使用 19。分别启用锁与激活审计、关闭额外审计。
- base 与 baseplain 使用[不轮询的 timer-brief](../applications/autodrive/processes-receipt-timer-brief.yaml) 和 loaded，分别启用锁与激活审计、关闭额外审计。三对配置都保留原始时限。
- 通过的四次均为无竞争且关闭额外审计，plain 的 loaded 一次，fixedplain 两侧各一次，baseplain 的 timer-brief 一次。保留全部 188 次退出码 3 的记录。

## 满载激活

每行 76 个后续窗。Load 和 Ready 列分别统计自最后一次受理 Register 起 200 微秒内，所有域已记录收到 Load、已记录开始发送 Ready 的窗数。轮询窗按实际发起过检查计，命中按非阻塞收到的 Ready 条数计，每行最多 228 条。主进程和工作进程均可能被抢占。早于截止发起检查不保证早于截止返回。采集域确认激活达到窗起点后 3500 微秒时 GNSS 已错过首次预约。按首个越界的阶段归因，控制按首个缺失端口追到该 GNSS 实例。

| 采样 | 布局 | Load | Ready | 轮询窗 | 命中 | GNSS 迟激活 | 等齐 Ready 时越界 | 迟激活关联控制缺输入 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| locks | ready | 10 | 7 | 76 | 26 | 18 | 15 | 231 |
| locks | loaded | 69 | 60 | 20 | 19 | 11 | 10 | 152 |
| activation | ready | 7 | 5 | 76 | 19 | 16 | 12 | 181 |
| activation | loaded | 61 | 50 | 13 | 18 | 9 | 7 | 110 |
| fixed | separate-ready | 72 | 58 | 76 | 180 | 26 | 23 | 345 |
| fixed | separate-loaded | 75 | 63 | 18 | 24 | 31 | 29 | 360 |
| base | timer-brief | 63 | 52 | 0 | 0 | 20 | 14 | 247 |
| base | loaded | 66 | 51 | 15 | 14 | 24 | 19 | 252 |

共享 CPU 的 locks 和 activation 中，200 微秒内全域开始发送 Ready 的窗口合计 12 → 110。最后发送 Ready 超过该时刻且能唯一确定发送域的窗口中，该域收到 Load 时已超出 200 微秒的次数为 128 → 22。其中该域发送 Register 返回和主进程受理时记录的 CPU 相同的次数为 120 → 13。两个端点不能证明中间持续同核运行。分开调度线程时非阻塞命中下降，迟激活次数反而增加。对照阻塞等待时也没有稳定收益。

## 车辆状态、IMU 与控制

每行四次运行。开启回执审计时每行有 800 个跨进程绑定的车辆状态生产实例，按生产实例去重，迟交按最早消费时限判断。源错槽按各源实例计，控制缺输入按控制实例计。回执和发布两列是车辆状态已发布实例从完成到处理回执、从完成到发布的 P99 微秒数，正序/反序分别列出。“—”表示没有相应采样。

| 采样 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU | GNSS | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | 0 | ready | 26 | 1 | 24 | 45 | 9 | 150 | 118/189 | 134/213 |
| locks | 0 | loaded | 12 | 0 | 12 | 18 | 6 | 128 | 128/169 | 143/190 |
| locks | 4 | ready | 17 | 1 | 16 | 46 | 7 | 202 | 166/219 | 174/230 |
| locks | 4 | loaded | 20 | 0 | 19 | 42 | 3 | 173 | 186/277 | 249/306 |
| locks | 8 | ready | 38 | 4 | 31 | 81 | 20 | 492 | 46/104 | 47/105 |
| locks | 8 | loaded | 33 | 6 | 23 | 56 | 13 | 408 | 472/756 | 473/761 |
| activation | 0 | ready | 6 | 1 | 6 | 48 | 3 | 102 | 166/138 | 208/144 |
| activation | 0 | loaded | 5 | 0 | 5 | 22 | 4 | 107 | 140/164 | 161/180 |
| activation | 4 | ready | 8 | 0 | 8 | 36 | 1 | 91 | 125/162 | 146/174 |
| activation | 4 | loaded | 14 | 2 | 14 | 38 | 2 | 144 | 150/210 | 165/217 |
| activation | 8 | ready | 37 | 3 | 34 | 103 | 17 | 410 | 56/89 | 59/93 |
| activation | 8 | loaded | 21 | 4 | 18 | 69 | 11 | 356 | 47/225 | 56/228 |
| receipts | 0 | ready | 13 | 2 | 12 | 136 | 6 | 219 | 194/163 | 214/176 |
| receipts | 0 | loaded | 7 | 1 | 7 | 37 | 0 | 72 | 149/205 | 156/242 |
| receipts | 4 | ready | 16 | 0 | 15 | 49 | 3 | 146 | 153/165 | 175/189 |
| receipts | 4 | loaded | 15 | 1 | 15 | 50 | 3 | 179 | 169/156 | 191/169 |
| receipts | 8 | ready | 6 | 4 | 6 | 55 | 1 | 152 | 89/104 | 91/105 |
| receipts | 8 | loaded | 10 | 0 | 6 | 49 | 2 | 229 | 38/53 | 47/55 |
| plain | 0 | ready | — | — | 10 | 30 | 4 | 134 | — | — |
| plain | 0 | loaded | — | — | 9 | 46 | 4 | 121 | — | — |
| plain | 4 | ready | — | — | 25 | 70 | 1 | 262 | — | — |
| plain | 4 | loaded | — | — | 20 | 80 | 0 | 134 | — | — |
| plain | 8 | ready | — | — | 25 | 59 | 10 | 400 | — | — |
| plain | 8 | loaded | — | — | 21 | 61 | 8 | 407 | — | — |
| fixed | 0 | separate-ready | 26 | 1 | 26 | 40 | 16 | 295 | 200/180 | 215/209 |
| fixed | 0 | separate-loaded | 34 | 0 | 33 | 49 | 22 | 350 | 201/262 | 208/286 |
| fixed | 4 | separate-ready | 39 | 3 | 39 | 70 | 15 | 279 | 432/420 | 437/426 |
| fixed | 4 | separate-loaded | 13 | 0 | 13 | 34 | 7 | 153 | 106/315 | 112/329 |
| fixed | 8 | separate-ready | 44 | 7 | 37 | 71 | 29 | 606 | 29/1574 | 35/1577 |
| fixed | 8 | separate-loaded | 42 | 4 | 34 | 65 | 33 | 560 | 840/34 | 842/44 |
| fixedplain | 0 | separate-ready | — | — | 2 | 13 | 1 | 42 | — | — |
| fixedplain | 0 | separate-loaded | — | — | 1 | 5 | 1 | 28 | — | — |
| fixedplain | 4 | separate-ready | — | — | 5 | 25 | 0 | 62 | — | — |
| fixedplain | 4 | separate-loaded | — | — | 4 | 17 | 0 | 28 | — | — |
| fixedplain | 8 | separate-ready | — | — | 25 | 45 | 10 | 394 | — | — |
| fixedplain | 8 | separate-loaded | — | — | 27 | 62 | 15 | 476 | — | — |
| base | 0 | timer-brief | 4 | 1 | 3 | 16 | 1 | 51 | 112/156 | 145/170 |
| base | 0 | loaded | 23 | 0 | 22 | 41 | 6 | 150 | 98/179 | 117/227 |
| base | 4 | timer-brief | 45 | 1 | 44 | 97 | 14 | 335 | 224/251 | 237/268 |
| base | 4 | loaded | 52 | 0 | 52 | 103 | 18 | 337 | 164/173 | 208/198 |
| base | 8 | timer-brief | 30 | 9 | 27 | 68 | 21 | 472 | 1245/1256 | 1247/1258 |
| base | 8 | loaded | 50 | 9 | 42 | 85 | 25 | 531 | 1699/1188 | 1701/1190 |
| baseplain | 0 | timer-brief | — | — | 1 | 2 | 0 | 21 | — | — |
| baseplain | 0 | loaded | — | — | 2 | 14 | 2 | 63 | — | — |
| baseplain | 4 | timer-brief | — | — | 26 | 54 | 3 | 172 | — | — |
| baseplain | 4 | loaded | — | — | 25 | 71 | 4 | 230 | — | — |
| baseplain | 8 | timer-brief | — | — | 22 | 72 | 4 | 296 | — | — |
| baseplain | 8 | loaded | — | — | 24 | 58 | 12 | 452 | — | — |

- 满载 receipts 中，两种顺序下的发布 P99 均下降，迟交 4 → 0，但未发 6 → 10，控制缺输入 152 → 229。locks 中两种顺序的发布 P99 均上升。仅看已发布实例会漏掉未发带来的损失。
- 满载 plain 的控制缺输入正序 227 → 276、反序 173 → 131。fixedplain 同样方向不一致。baseplain 正序 185 → 264、反序 111 → 188，两次均高于阻塞等待。base 中控制缺输入追到车辆状态的次数 39 → 91，追到 GNSS 的次数 286 → 282。
- 合并五种有回执采样的满载对照只用于定位等待。50 条车辆状态迟交均在消费时限前完成执行，43 条排队至少 1 毫秒。按入队时派发器状态分，监督检查 25 条、定时等待 20 条、观察回调 5 条。三组排队中位分别为 2016、1716.5、1251 微秒。所有 50 条从重新持锁到发布最多 29 微秒。
- 其中监督检查的 21 条有锁采样。入队到派发器记录解锁返回为 901–3271 微秒，中位 2012 微秒。21 次解锁观测区间均有非自愿切换，线程 CPU 时间中位 5205 纳秒。之后的重取锁仅 2–4 微秒。定时等待 16 条有锁采样，15 次区间内有自愿切换。下一步按同刻源和实际等待者区分调度锁交接与通知的开销，检查是否可减少解锁期间的抢占。保留独立监督与逐项授权，复测未发、迟交和缺输入。

## 磁盘提交、旧组回收与备组激活

使用 `421d509` 的测试探针、同一 DAG 与 Mock、[启动部署](../applications/autodrive/deployment-startup.yaml)。限制在 CPU 12–19，本机工作区磁盘，未加人工竞争进程。只在私有测试目录中注入主进程退出，首个新任务允许的启动延迟仍为 1000 微秒。启用 `--audit-stops`，计入采样开销。[三批逐次记录](stream-load-stop-trials.jsonl)保留未到目标和拒绝接管的尝试。两种模式分别计数。

### 两个备组交替跟随

在第三至第六窗分别比较[单标记](../applications/autodrive/processes-page-hint-seal.yaml)和[双标记](../applications/autodrive/processes-page-paired-intent.yaml)，同目标相邻测量，两批交换顺序，每批 64 次。**按原条件 0/128**。单标记 64 次均未到目标，双标记只有 1 次到达。这次提交后，观察耗时 98 微秒，旧主回收 2817 微秒，至此已超时。旧组工作进程回收另用 4099 微秒。不能据此比较两种预写策略。

- 127 次未到目标均因计时失败。其中 70 次首窗失败，至少一次错槽涉及 IMU、车辆状态和 GNSS 的分别有 51、49 和 20 次，可重叠。其余 57 次有 42 次止于第二窗。57 次中 37 次在授权检查时余量已耗尽。按先后分解，保存结束前耗尽 4 次，至开始持久化意图再耗尽 7 次，持久化期间 19 次，此后至检查时 7 次。19 次中 16 次已在截止前收到全部 Ready。
- 逐个复核主组已经记录的 81 次窗口交接。单标记 40 次、双标记 41 次，规划线程从入队到开始处理意图的中位均为 2 微秒，最大分别 823 和 713 微秒。意图目录同步中位 1094 和 961 微秒，最大 1463 和 3588 微秒，其中达到 2 毫秒的分别为 0 和 3 次。未到目标导致可观察交接数不同，不能用这些中位数推断接管成功率。

### 首窗后单备组接管

交替跟随只有一条完整退出记录，另用 `--mode hot`、单标记配置单独测 64 次，去掉 `--alternate-processes` 参数。单备组没有交替跟随的目录预同步。**通过 0/64**。34 次在提交前计时失败，30 次提交后拒绝。按原边界首次耗尽余量的阶段分，保存 4 次，旧主退出至观察到回收 15 次，回收工作进程 5 次，接管校验时同步目录 6 次。后 6 次进入同步前只余 163–471 微秒，同步需要 600–1133 微秒。三批均未获得备组新意图的目录同步样本，这一项仍开放。

对 30 次到达目标的试验，旧主回收中位 1878 微秒，工作进程回收中位 321.5 微秒。90 个旧工作进程退出状态均为 −9。下表按域号而非回收顺序配对，时间均为微秒中位数。最后一列截至父进程观察到该进程被回收。

| 域号 | Stop 送达 | Stopped 发送返回减主进程受理 | 返回至关闭副本 | 关闭至收到检查点请求 | 关闭至提交 | 关闭至回收 |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 41 | −18.5 | 3 | 1569 | 2889.5 | 5272 |
| 2 | 43.5 | −27 | 2 | 392 | 1565.5 | 4126 |
| 3 | 40 | −22 | 2 | 19867.5 | 20924 | 23477 |

4 条 Stopped 直到主进程受理后才记录到发送返回。所有副本都在检查点请求前关闭，返回至关闭副本最多 6 微秒。副本关闭和会话结束是不同事件。父进程的回收记录不能确定实际死亡时刻。下一步先查首窗错槽与旧主退出到回收的耗时，再复测备组目录同步。保持旧组清空、独占检查、对账、持久化和逐域授权。

## 复核

[压力摘要](stream-loaded-trials.json)保留探针、输入和每份运行输出的 SHA-256、192 次结果、按负载分组的工作流统计和发布分位数，以及 1824 个开启激活审计的后续窗。每窗的 `from_last_register` 按最后登记时刻对齐。负数表示该域已提前进入对应步骤。仅 loaded 模式有 `ready_poll.first_attempt_us`，使用原日志时钟，没有检查时为 null。`slow_batches` 保留至少一条从开始等待到受理达到 500 微秒的握手批次。满载下车辆状态已发布且迟交或完成到发布至少 1 毫秒的样本保留在 `vehicle_tail`。通过批内运行下标和实例号定位。发布全量明细未入库。

在 Edge 根目录用对应版本的 Release 探针复测 locks 和磁盘第一批。反序互换配置，每次使用新目录。activation、receipts、plain 用 `--audit-activation`、`--audit-receipts` 或省略两个审计选项。fixed 和 base 分别使用上文两对配置，fixedplain 与 baseplain 同时关掉两个审计选项。退出码 3 表示有试验未通过，保留这些记录。

```sh
p=applications/autodrive
out=$(mktemp -d build/loaded-XXXXXXXX)
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-ready.yaml" "$out/a" \
  --processes-b "$p/processes-receipt-loaded.yaml" \
  --cpus 12,13,14,15,16,17,18,19 --windows 20 --audit-locks --audit-activation
python3 -B benchmarks/stream_activation.py "$out/a" gnss 500 --consumer control --worker 2
python3 -B benchmarks/stream_publication.py "$out/a" vehicle_status --queue-threshold-us 1000
mkdir "$out/checkpoints"
taskset -c 12-19 python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$p/dag.yaml" "$p/deployment-startup.yaml" "$p/mock.yaml" \
  "$p/processes-page-hint-seal.yaml" --alternate-processes "$p/processes-page-paired-intent.yaml" \
  --directory "$out/checkpoints" --mode paired-layout --rounds 64 \
  --max-first-start-us 1000 --audit-stops > "$out/takeover.jsonl"
python3 -B benchmarks/stream_boundary.py review/stream-load-stop-trials.jsonl --slack --exits
```

以上只覆盖本机普通调度的 CPU Mock 和进程退出。未执行复位、断电或 GPU 设备测试。不能替代真实业务、持续运行和目标平台验收。
