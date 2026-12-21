# 主进程收到 Register 后如何等待 Ready

**严格计时通过 7/144，满载 0/48。保持默认阻塞等待。** 200 微秒轮询缩短了分开调度线程时的部分 Ready 等待。在允许主进程与工作进程共享 CPU 时，轮询期间常有工作进程尚未收到 Load，车辆状态的回执和发布时间也有退化。服务恢复和生产验收均未通过。

## 对照条件

本机普通调度、逻辑 CPU 12–19、[100 毫秒 DAG](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment.yaml)和 [CPU Mock](../applications/autodrive/mock.yaml)。每次 20 窗，每批在 0、4、8 个竞争进程下分别跑 ABBA，之后互换 A、B 复测。半载竞争进程使用 CPU 12–15，满载覆盖 12–19。压力批次串行，和构建、主机回归分开。期间有离线分析及 Git 操作，背景负载未固定。不同审计方式的数字分列。

- 预试验使用 `014b399`。在锁与激活审计下比较 [timer-brief](../applications/autodrive/processes-receipt-timer-brief.yaml) 和 [separate](../applications/autodrive/processes-receipt-separate.yaml)。后者让主进程调度线程在 CPU 19 运行，域调度线程避开 19，算子线程与外部竞争者仍能使用 19。两批共 24 次，严格计时 0/24，单独统计。
- 正式对照使用 `f8f2479`。fixed 两批比较 separate 和 [separate-ready](../applications/autodrive/processes-receipt-separate-ready.yaml)，均开启锁与激活审计。其他八批比较 timer-brief 和 [ready](../applications/autodrive/processes-receipt-ready.yaml)。locks 开锁与激活审计，activation 开激活审计，receipts 开回执审计，plain 不开额外采样。每对只改变 `stream_ready_poll_us`。未调整时限、系统设置或权限。
- 正式对照中 fixed 两侧均为 0/12。其余八批中 timer-brief 通过 2/48，ready 通过 3/48。总计零竞争 5/40、半载 0/40、满载 0/40。全部 115 次退出码 3 都保留。

## 定位等待

对每域记录主进程受理 Register 和 Ready 对应的可读批次。Register 等待从工作进程记录发送返回和主进程开始监督的较晚处起算，最晚截到主进程受理。Ready 从工作进程记录发送起算。两者都拆成成功 poll 前、poll 内、返回至开始接收、接收至受理四段。不同域的等待重叠至少 500 微秒时，每窗只计一次。取相关消息中最先受理的一条分析其最长分段。每个满载组有 76 个后续窗。

满载预试验，timer-brief 和 separate 分别有 19 和 54 次重叠。73 次都有一对消息在同批受理，最先受理消息的最长段均在 poll 内。均有自愿切换，无非自愿切换。两组的完整 poll 墙钟中位分别为 2718 和 2366 微秒，线程 CPU 中位仅为 9.823 和 9.046 微秒。只能看出调用期间线程没有持续运行，无法确定消息进入内核队列、变为可读和线程重新获得 CPU 各自的准确时刻。

两组均有 59/76 窗记录到最后一个 Ready 的发送起点在主进程收齐 Register 后 200 微秒内。因此试验从**最后一个 Register 受理时**算一次 200 微秒预算。发送最后一份 Load、轮询、处理其他域和被抢占的时间均在预算内。到期仍按原进展期限阻塞。保留重复报文识别、逐域鉴权和全体 Ready 屏障。冷启动和接管首窗沿用原行为。[注入测试](../tests/runtime.cpp)覆盖登记重发、Ready 延迟及缺失。

| 模式 | 布局 | 交接重叠 | 最长段为 poll | 非阻塞收到 Ready / 228 | 全部 Ready 在预算长度内开始发送 / 76 | GNSS 迟激活 | 等齐 Ready 时越界 | 迟激活关联控制缺输入 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| fixed | separate | 52 | 52 | — | 61 | 33 | 28 | 382 |
| fixed | separate-ready | 22 | 22 | 175 | 63 | 18 | 15 | 238 |
| locks | timer-brief | 3 | 3 | — | 60 | 7 | 6 | 94 |
| locks | ready | 7 | 6 | 23 | 8 | 14 | 7 | 204 |
| activation | timer-brief | 6 | 5 | — | 65 | 3 | 3 | 40 |
| activation | ready | 5 | 5 | 11 | 4 | 3 | 2 | 39 |

GNSS 在窗起点后 3000 微秒预约，采集域确认激活迟到至少 500 微秒即失去启动机会。越界段记首次达到这一界限的区间。控制关联按首个缺失端口的根实例计。非阻塞检查一次能收到多个消息，调用本身可被抢占，命中不代表在预算内完成。

- fixed 中，满载重叠次数正序 25 → 12、反序 27 → 10。迟激活分别为 14 → 9 和 19 → 9。车辆状态未发 47 → 35。无竞争时未发却从 13 增到 26。
- 未分开调度线程的两种激活审计中，ready 有 140/152 窗的最后一个 Ready 超过 200 微秒才开始发送。135 次该域记录收到 Load 就已过这个界限。其中 123 次工作进程发送 Register 后与主进程受理时记录的 CPU 相同。140 次中最后发送域为 driving 的有 106 次。两组最后发送域从主进程记录发送 Load 到工作进程收到的中位时长分别为 210.5、210 微秒，收到后到开始发送 Ready 均为 39.5 微秒。端点 CPU 不能证明中间一直同核运行。
- 下一轮优先验证能否在最后一份 Load 发出后给工作进程让出运行机会，再按实际进展决定是否短轮询。采用动态调度与显式分开两组对照，不能把固定 CPU 作为前提。

## 车辆状态、IMU 与控制

每行四次运行，跨进程绑定的车辆状态生产实例有 800 个，按实例去重。迟交按最早消费时限。错槽按源实例、控制缺输入按控制实例计。两列 P99 是已发布车辆状态完成到处理回执和发布的微秒数，按正序/反序分别计算。未采样显示“—”。

| 采样 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU | GNSS | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| fixed | 0 | separate | 13 | 0 | 13 | 15 | 11 | 192 | 78/55 | 88/66 |
| fixed | 0 | separate-ready | 26 | 0 | 26 | 25 | 19 | 309 | 66/96 | 91/110 |
| fixed | 4 | separate | 14 | 1 | 14 | 17 | 7 | 161 | 189/141 | 200/149 |
| fixed | 4 | separate-ready | 18 | 0 | 18 | 16 | 8 | 159 | 183/107 | 189/115 |
| fixed | 8 | separate | 47 | 5 | 45 | 57 | 36 | 585 | 75/34 | 100/46 |
| fixed | 8 | separate-ready | 35 | 4 | 30 | 43 | 22 | 552 | 62/17 | 64/18 |
| locks | 0 | timer-brief | 2 | 0 | 2 | 5 | 2 | 35 | 65/70 | 75/88 |
| locks | 0 | ready | 3 | 0 | 3 | 3 | 1 | 19 | 189/58 | 202/78 |
| locks | 4 | timer-brief | 3 | 0 | 3 | 7 | 0 | 15 | 162/97 | 169/106 |
| locks | 4 | ready | 3 | 0 | 2 | 9 | 1 | 32 | 137/112 | 146/117 |
| locks | 8 | timer-brief | 22 | 6 | 14 | 42 | 8 | 287 | 111/1519 | 112/1520 |
| locks | 8 | ready | 26 | 6 | 19 | 49 | 14 | 436 | 193/903 | 196/904 |
| activation | 0 | timer-brief | 6 | 0 | 6 | 3 | 1 | 30 | 169/58 | 183/81 |
| activation | 0 | ready | 1 | 0 | 1 | 1 | 0 | 2 | 93/62 | 138/77 |
| activation | 4 | timer-brief | 2 | 0 | 2 | 6 | 1 | 41 | 92/129 | 102/133 |
| activation | 4 | ready | 3 | 0 | 3 | 10 | 1 | 34 | 96/98 | 101/109 |
| activation | 8 | timer-brief | 10 | 2 | 8 | 31 | 4 | 202 | 31/82 | 33/83 |
| activation | 8 | ready | 11 | 2 | 6 | 33 | 4 | 215 | 59/85 | 61/86 |
| receipts | 0 | timer-brief | 1 | 1 | 1 | 1 | 0 | 11 | 199/46 | 212/53 |
| receipts | 0 | ready | 1 | 0 | 1 | 3 | 0 | 3 | 48/227 | 53/241 |
| receipts | 4 | timer-brief | 2 | 0 | 2 | 4 | 0 | 14 | 106/111 | 118/115 |
| receipts | 4 | ready | 2 | 0 | 2 | 6 | 0 | 5 | 95/107 | 106/112 |
| receipts | 8 | timer-brief | 11 | 4 | 9 | 29 | 1 | 212 | 661/65 | 662/66 |
| receipts | 8 | ready | 12 | 8 | 7 | 28 | 2 | 243 | 1635/942 | 1636/944 |
| plain | 0 | timer-brief | — | — | 17 | 75 | 9 | 196 | — | — |
| plain | 0 | ready | — | — | 3 | 10 | 0 | 6 | — | — |
| plain | 4 | timer-brief | — | — | 28 | 85 | 5 | 275 | — | — |
| plain | 4 | ready | — | — | 19 | 61 | 0 | 173 | — | — |
| plain | 8 | timer-brief | — | — | 7 | 29 | 3 | 238 | — | — |
| plain | 8 | ready | — | — | 8 | 44 | 1 | 203 | — | — |

满载 plain 的控制缺输入合计 238 → 203，正序 120 → 64，反序 118 → 139。车辆状态错槽合计 7 → 8，IMU 错槽 29 → 44。满载 receipts 的车辆状态迟交翻倍，两个顺序的回执和发布 P99 均增加。两组试验都不支持默认开启。

### 分开调度线程，关闭额外审计后复测

在三种主机回归结束后，用同一探针和 fixed 两种配置关闭全部额外采样，按相同负载和换序方式补跑两批，单列结果。

| 采样 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU | GNSS | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| fixedplain | 0 | separate | — | — | 1 | 8 | 0 | 23 | — | — |
| fixedplain | 0 | separate-ready | — | — | 3 | 3 | 1 | 31 | — | — |
| fixedplain | 4 | separate | — | — | 11 | 35 | 2 | 111 | — | — |
| fixedplain | 4 | separate-ready | — | — | 2 | 3 | 0 | 23 | — | — |
| fixedplain | 8 | separate | — | — | 11 | 29 | 5 | 330 | — | — |
| fixedplain | 8 | separate-ready | — | — | 37 | 65 | 16 | 508 | — | — |

复测严格通过 2/24，分别来自 separate-ready 半载正序和零竞争反序。半载控制缺输入从 111 降至 23。满载的车辆状态错槽从 11 增至 37，正序 8 → 25、反序 3 → 12。控制缺输入从 330 增至 508，正序 183 → 254、反序 147 → 254。分开调度线程时，带审计的等待改善未能转化为稳定的端到端收益。合计 144 次对照和复测，零竞争 6/48、半载 1/48、满载 0/48，另有预试验 0/24。

## 从工作进程回收到备组目录同步

本轮只复核历史磁盘接管。用 [接管分析器](../benchmarks/stream_boundary.py) 读取 [paired-intent](stream-paired-intent-trials.jsonl)、[retiring-hint](stream-retiring-hint-trials.jsonl)、[planner-park](stream-planner-park-trials.jsonl)、[prelink](stream-prelink-trials.jsonl)。1760 次尝试中 1050 次到达目标提交，均有各域回收观测。643 次还有备组标记，逐次核对以下关系。所有读数使用原激活边界，零余量计超时。

- 域回收余量 = 旧组清空余量 + 等待工作进程合计 − 确认旧主退出至父进程观察到该域回收的时间。
- 该域回收至目录同步 = 该域回收余量 − 备组开始同步时余量。
- 失联通知至目录同步 = 通知至确认旧主退出 + 等待工作进程合计 + 清空至开始同步。

最近的 paired-intent 批次仍为 23/384。274 次达到提交，195 次有备组标记。沿用提交余量 2501–2750 微秒组，124 次中 11 次无标记，1 次开始同步前已超时，100 次在同步期间越界，5 次随后拒绝，7 次通过。下表按布局和结果从同次试验的原始读数取中位微秒。首个等待从确认旧主退出起算，其余等待从观察到首个工作进程退出至最后一个，另有确认旧组清空的开销。列间有重叠，不能累加中位数。

| 布局 | 结果 | 次数 | 失联时余量 | 等首个 | 等其余 | 清空时余量 | 清空至同步 | 同步前余量 | 同步耗时 | 同步后余量 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| page-hint-seal | 同步期间越界 | 52 | 1362 | 58.5 | 311.5 | 886 | 586 | 301.5 | 583 | -298 |
| page-hint-seal | 通过 | 5 | 1564 | 12 | 185 | 1162 | 494 | 713 | 497 | 171 |
| page-paired-intent | 同步期间越界 | 48 | 1387 | 137 | 293 | 884.5 | 574 | 338 | 555 | -226.5 |
| page-paired-intent | 通过 | 2 | 1457.5 | 69 | 167.5 | 1200 | 582 | 618 | 529.5 | 88.5 |

100 次在同步期间越界的样本里，父进程最后观察到域 1、2、3 回收的次数分别为 10、43、47。两种布局的通过组都很小。现有归档只有 waitpid 返回顺序，没有工作进程实际退出和关闭通道的时间。此处的通道也不能和滚动换窗时关闭的通道副本混用。下一步补足测试进程的最后一次 Stop、Stopped、通道关闭及异常退出证据，无法观测的端点保持缺失。保留整组清空、独占、对账、持久化屏障和逐域授权。

共 40 份标准历史归档完整通过读取，包含上述四份。早期 [window](stream-window-trials.jsonl) 的前 3 批使用自定义标签，缺少标准序号，整份读取仍拒绝。其余 17 批按标准读取，早期 192 次逐条核对退出分段，没有补造缺失记录。

## 复核

[十四批摘要](stream-ready-poll-trials.json)包含输入、探针与 168 份输出的 SHA-256、执行结果、节点统计、发布分位数和 1824 个启用激活审计的后续窗。每个审计窗口的 `from_last_register` 记录相对最后一次受理 Register 的各域时间。`slow_batches` 只保留含至少一条接收间隔达到 500 微秒的批次，同批其他握手一并保留。逐任务日志没有入库。

在 Edge 根目录复测 locks。反序对调两个进程配置。fixed 改用 separate 和 separate-ready。fixedplain 在这对配置上去掉两个审计参数。预试验使用 timer-brief 和 separate。activation、receipts、plain 分别改用 `--audit-activation`、`--audit-receipts` 或去掉两个审计参数。每次指定新目录，退出码 3 保留原记录。

```sh
p=applications/autodrive
out=$(mktemp -d build/ready-XXXXXXXX)
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-timer-brief.yaml" "$out/a" \
  --processes-b "$p/processes-receipt-ready.yaml" \
  --cpus 12,13,14,15,16,17,18,19 --windows 20 --audit-locks --audit-activation
python3 -B benchmarks/stream_activation.py "$out/a" gnss 500 --consumer control --worker 2
python3 -B benchmarks/stream_publication.py "$out/a" vehicle_status
python3 -B benchmarks/stream_boundary.py review/stream-paired-intent-trials.jsonl --slack --exits
```

磁盘记录按批头的 `layouts` 还原正反序，使用 `slack_path(row)["save"]` 选择余量组，再用 `exit_sample(row)` 对齐每次工作进程和目录读数。分组数量与 `commit_margin_us.2501_2750.exits_by_outcome` 核对。
