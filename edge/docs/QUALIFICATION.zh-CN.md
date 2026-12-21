# Edge Mock 主机计时验证

多进程滚动部署可使用[独立 YAML 分级验收](ACCEPTANCE.zh-CN.md)，默认保留严格模式。

[自动驾驶配置与数据流](AUTODRIVE.zh-CN.md) · [测量入口](../tools/qualification.cpp) · [CPU 调度语义](CPU_EXEC.zh-CN.md) · [回归检查](../tests/dag_qualify.py) · [本机实测与下游影响](../review/MOCK_QUALIFICATION.zh-CN.md)

另有[跨框架周期基准](../benchmarks/cadence/README.zh-CN.md)，只比较单回调间隔，不能用于判定完整 DAG 是否通过。

## 连续计时

装载时，`qualify` 和 `demo` 为每个展开的 Mock 实例准备独立的字段表和返回值存储。字段值仍由回调按本次 tick、循环样本和实际冻结的输入计算。回调移交存储后不再复用。这样可以消除运行时建表的分配开销，代价是取消或缺输入的任务也占用预留存储，内存用量随实例数和字段数增加。接入的业务算子、附加负载和错误路径仍可能分配内存。

按[构建说明](AUTODRIVE.zh-CN.md)启用 YAML，在 `edge/` 下运行。测量使用配置中的原始周期、预算和期限，不接受显示减速选项。

```sh
app=applications/autodrive
./build/edge_dag qualify "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 100 > build/steady.jsonl
```

`qualify` 一次展开并校验全部窗口，使用 LocalScheduler 的 `steady_clock`。所有工作线程就绪后统一启钟，跨窗保留同一次运行的实际回执。失败实例不发布数据，其他可运行实例继续执行。全部线程回收后才输出 JSONL。图编译、线程启动、输出写盘均在测量之外。100 个窗口对应 10 秒的释放范围，含 7,992 个实例。最后一个回执可早于或晚于范围末端。

进程返回 0 表示本次测量所有槽均完成且无超预算。返回 3 表示有完整报告且本次严格计时检查失败。返回 1 或 2 表示命令、配置、计划或运行出错。缺少末行汇总的文件不能用作一次通过的记录。

## 如何读回执

- 每条 `receipt` 含任务、通道、计划绑定、时间、终态、错误和实际发布的测试值。绑定表示计划需要的实例，只有成功回调才有输出。无相应事件的时间为 null。时间单位为微秒，相对于同一时钟原点。
- `decision_us − planned_us` 是调度决策延迟。`started_us − dispatched_us` 是线程交接等待。`finished_us − started_us` 包含回调和回执投递开销。工作线程拿到过期指令时会投递拒绝回执，此时 `started_us` 为空，`finished_us` 记录领命时发现过期的时刻。此类记录不能用于估算投递耗时。
- `missed_slots` 表示调度器或工作线程错过有效启动区间。每个节点可设 `min_execution_us`，实际启动必须严格早于 `cpu_start_limit_us = slot_end_us - min_execution_us + 1`。历史记录未提供这对字段时按 1 微秒处理。离线报告的 `lanes` 按通道区分派发前和交接后错槽，并统计连续多少次交接都没能启动回调。
- `overruns` 只统计已开始且超过预约结束才完成的任务。`deadline_misses` 只统计已开始且超过任务期限的任务，两者可能重叠。`missing_inputs` 统计冻结输入时缺少指定上游结果的任务。
- [配置 CPU 准入](CPU_EXEC.zh-CN.md#可选-cpu-准入)后，`capacity_rejections` 统计名额或显式绑定的 CPU 仍被占用而拒绝的次数。报告根据派发和回收时刻复核 `cpu.admission.peak_in_flight`。同一微秒内可能先回收，也可能先交接，报告只接受这两种顺序能解释的范围。
- `summary` 给出图版本、计划指纹、释放范围、最后回收时刻和汇总计数。不同窗口数会产生不同的计划指纹。指纹只用于核对计划，不能认证运行环境或测量来源。
- `receipts.inline_retired` 记录由工作线程直接回收的命令数，包括已交接却未启动的错槽。`receipts.scheduler_syncs` 记录工作线程从投递开始到回收通知为止取得调度锁的次数，包含为终态等待者与排空做的同步。不含提交锁、邮箱锁、线程启动和协助派发，也不代表发生阻塞的次数。排队路径每次交接需要一次调度锁同步。历史记录缺失这些字段时不推算计数。

每次运行受 [expand](PERIODIC.zh-CN.md) 的 10 万实例及 100 万条边上限约束。主机保留本次全部结果。运行通过只说明该次指定条件下的表现，无法证明最坏延迟或实车负载。

## 观察进度并对比报告

### 区分执行、抢占与回执投递

Linux 下在 `qualify` 命令末尾加 `--worker-time`，可与 `--supervised` 一起使用。测量前为每个任务准备独立的记录，线程退出后才写入报告。未启动的回调无样本。开关默认关闭，采样本身有成本。对照时须保持开关一致。

| 字段或区间 | 含义 |
| --- | --- |
| started_us 到 worker_time.entered_us | 线程领命至进入测量范围 |
| worker_time.entered_us 到 returned_us | 单调时钟经过时间，包含测试负载、睡眠、抢占和两次线程时钟采样 |
| worker_time.cpu_ns | 回调期间 Linux 线程实际消耗的 CPU 纳秒，使用 CLOCK_THREAD_CPUTIME_ID |
| worker_time.returned_us 到 finished_us | 结果封装、回执投递前的等锁和可能的抢占 |

报告按首次超过预约结束的阶段将每次超预算归入入口前、回调内或返回后。每个阶段单独求分位数，不可直接相加。回调经过时间与线程 CPU 时间之差也包含主动等待和设备阻塞，无法仅凭差值证明内核抢占或锁竞争。

### 运行中接收超时事件

事件的 `action` 给出[实际生效的策略](CPU_EXEC.zh-CN.md#超时策略)。仅 warn 为 warning，其他动作为 error。关闭观察不会关闭超时处理。汇总中的 degraded 和 timing_stopped 分别标明降级和停止。停止时未来任务可以在预约前取消，这些记录保留在总数中，排除在决策时延样本之外。无论策略如何，超预算仍导致严格计时检查失败。

使用 `--events` 把[时间事件](CPU_EXEC.zh-CN.md)以 JSONL 写入标准错误。标准输出仍保留完整回执和最终计数。若同时使用 `--progress`，进度记录也采用 JSONL，以 kind 区分。未选 `--events` 时，严格计时失败会在标准错误给出一次摘要。启用观察会带来额外调度开销。

```sh
app=applications/autodrive
./build/edge_dag qualify "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 10 --profile "$app/faults.yaml" --wake-ahead-us 500 --events > build/receipts.jsonl 2> build/timing-events.jsonl
```

每项约束首次发现时给出 `limit_us`、`observed_us`、`excess_us` 和 `exclusive`。例如在 75 ms 的开截止边界登记，即使 excess_us 为 0 也会触发 cutoff。对于正在运行的回调，首次观测的超出量可能比最终超出量小。用 task 关联最终回执。pending 表示输出待定，suppressed 表示禁止发布，published 表示已在本次运行发布。

### 在 Linux 上用 Runtime Master 监督

在 `edge/` 运行以下命令。需要启用 YAML。图仍由[拓扑](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment.yaml)和 [Mock 算子](../applications/autodrive/mock.yaml)定义。注入延迟的试验预期严格检查失败，返回 3。

```sh
app=applications/autodrive
./build/edge_dag qualify "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" \
  --windows 10 --profile "$app/faults.yaml" --wake-ahead-us 500 --supervised --events \
  > build/supervised.jsonl 2> build/supervised-events.jsonl
python3 tools/qualification_report.py --html build/supervised.html \
  --event-log build/supervised-events.jsonl --require-pass build/supervised.jsonl
```

- `--supervised` 启用[主机参考监督](RUNTIME.zh-CN.md#跨进程时间事件)。父进程运行 Master，单个子进程执行整张图。每次运行随机分配会话和启动标识，激活提前量 50 ms，进度超时 10 s。它与本地进度选项 `--progress` 互斥。此命令不启用台架准入或持久化，也不拆分跨进程数据依赖。若配置 CUDA，子进程在 fork 后创建合成负载。
- `--events` 输出 Master 核验后的事件。用 session、boot、domain 和 task 将事件与本次汇总及本地回执关联。观察线程负责格式化和写标准错误。关闭事件输出仍执行监督。Master 核准本次正常结束或确认策略停止后，工作进程才向标准输出写完整报告。异常断连和监督校验失败返回 1，不得作为一次通过记录。
- 要比较策略，可在 DAG 副本的 `spec.nodes.vehicle_status` 下加入 `timeout_policy: {deadline: stop}`。默认 drop 时只抑制失效结果，后续新输入仍可执行。stop 时 `timing_stopped` 为 true。Master 收到触发停止的事件后结束监督，此后的本地排空回执仍在标准输出中。事件流可以短于本地越界总数。先核对 `fault.applied`，主机抖动可能在目标注入前触发停止。

### 汇总与观察

报告工具默认以退出码 0 表示记录校验和报告生成成功。用于自动验收时加 `--require-pass`，输入的任一轮未通过严格计时就返回 3，仍保留结果文件。无效数据返回 1，命令行用法错误返回 2。故障注入也执行相同计时检查。

`--event-log` 只配合单次 `--supervised --events` 完整记录使用。按任务核对每种越界是否存在且唯一、事件顺序、边界、观测时刻和发布状态。每个事件必须与摘要的会话、启动标识和域一致。报告在 `counts.verified_events` 中给出条数。没有越界时允许空日志，此时没有独立的事件身份可核对。策略停止后的日志可能不完整，不能据此通过对账，仍可单独读取回执诊断。

离线对账只覆盖记录间一致性。输入时效和传输约束仅检查事件自身的越界关系、失败类型、适用端口及可从回执恢复的边界。完整阈值与动作仍由持有计划的 Master 核对。离线文件不证明来源或目标平台符合生产要求。

将 `--progress` 放在命令末尾可启用进度观察。调度线程只在收到终态后更新计数，观察线程约每秒向标准错误输出一次，在结束时输出最后一条。retired 表示已关闭的槽，affected 是未完成或超预算的任务并集。观察钩子有成本，比较两种方案时应保持观察开关一致。默认关闭。

```sh
python3 tools/qualification_report.py --html build/report.html --json build/report.json build/steady.jsonl build/load.jsonl build/faults.jsonl
```

[报告工具](../tools/qualification_report.py)只用 Python 标准库。按输入文件比较，并可展开各节点的决策、交接、启动及执行时延。P99 取升序第 ⌈0.99 × 样本数⌉ 项。启动延迟从计划开始算起，包含交接等待。交接、启动和执行时延只统计实际启动的回调，需同时检查未能启动的错槽计数。柱形图按计划开始时间分组，一个任务至多计一次。文件名用作测量名称。

工具检查任务顺序、回执时间、输入发布、统计和结论的一致性，拒绝缺少汇总或计数不符的记录。工具返回 0 仅表示报告生成成功，计时结论以每次测量的 `timing_pass` 为准。需要在原测试环境中结合配置审阅，本地追踪文件没有签名。

## 对照工作线程唤醒延迟

在相同机器、相同进程亲和性、相同负载和相同计划下，对照默认模式与[提前唤醒](CPU_EXEC.zh-CN.md)。`--wake-ahead-us` 放在可选的 `--profile` 之后、`--progress` 之前。参数为 0 到 1000 的整数微秒，0 表示关闭固定提前量。此项只改变线程等待方式，静态计划指纹应相同。

也可以改用[自适应部署示例](../applications/autodrive/deployment-adaptive.yaml)，省略固定提前量。此时指纹包含等待配置，比较时应核对各实例的计划时间、通道与绑定。摘要 `cpu.adaptive_wait` 中 samples 是定时迟醒采样次数，increases 与 decreases 是估计上调和下调次数，worker_polls 与 worker_fallbacks 是邮箱线程取得与未取得轮询名额的次数。min_lead_us 和 max_lead_us 是选用的提前量范围，均为零表示没有选择过等待窗口。退出码 3 仍表示存在未完成实例或超预算。

[错开唤醒的部署示例](../applications/autodrive/deployment-staggered.yaml)使用可选的 `worker_lead`，分别输出 `dispatcher_min_us`、`dispatcher_max_us` 和 `worker_min_us`、`worker_max_us`。这些值表示选用的计时提前量，实际唤醒可能更晚。单通道直接等待计入调度范围。报告分别验证两个区间及其合并结果，未选择窗口的角色以两个零表示。

摘要的 `cpu.adaptive_wait.poll_policy` 标识[轮询分配规则](CPU_EXEC.zh-CN.md#轮询名额与饥饿)。仅在激活后、名额为正且同刻预约数超过名额的组中，回执带有布尔值 `poll_offer`。报告独立重算每次分配。`poll_offers` 按通道列出竞争次数、获得机会数和连续参与却未获得机会的最长次数。取消或错槽后仍保留原计划的选择。旧版记录同时省略策略和机会字段时仍可读取。实际进入轮询的次数见 `worker_polls`。

[压力感知部署](../applications/autodrive/deployment-pressure.yaml)在已交接或派发前错槽的回执上输出从 1 开始的 `pressure_order`。JSONL 仍按计划顺序书写。报告按序号还原回收顺序，包括同一微秒内的并列回执，拒绝缺号、重复、时间倒退和无效样本。报告独立重算摘要 `cpu.adaptive_wait.pressure` 的样本数、派发前错槽数、迟到数、切换前处于压力模式的样本数和进入、退出次数。`pressure_transitions` 列出每次切换的样本号、该次回收时刻和新模式。

旧版压力摘要省略 `dispatch_misses` 时，报告仅接受交接样本。新版单列派发前错槽数并纳入其决策偏差。更新后的压力策略使用不同的指纹标记，未配置压力策略的计划指纹不变。比较领命偏差分位数时仍只统计已交接实例。

计时线程在压力模式下为新预约选择提前量的次数为 `selections`，其中受上下限影响而改变估计值的次数为 `adjustments`。计时与回收并发，报告只能检查这些计数的范围。它们不等于实际轮询次数，也不能用来推导内核抢占次数。轻载和重载均应单独比较错槽、完成数和领命偏差。

设置 `pressure.normal_polling_workers` 时，`poll_offer` 和连续跳过次数只反映常态配额。报告逐组重算常态选择和可扩展的名额总数。`extra_selections` 记录压力下选择提前等待的额外邮箱次数，`extra_polls` 只计其中实际拿到轮询许可的次数。提前收到命令、迟醒和名额冲突都可能造成差异。两个计数均是已有总数的子集。

HTML 中橙色柱按计划时间统计未完成或超预算的任务，绿色柱按回收时间估算每格处于压力模式的时长占比。两图共用时间轴。最后一次进入后若未退出，只计算到末条回执。连续两次切换若发生在同一微秒，保留两次切换记录，该段计时为零。柱高反映时间占比，图题中的样本占比受交接频率影响。

在 Linux 上用[负载切换脚本](../benchmarks/cadence/pressure.py)检查同一进程能否恢复。每轮运行 60 个自动驾驶窗口，启动约两秒后逐个加入竞争进程，全部就绪两秒后撤掉。只选择当前用户获准使用的 CPU，竞争进程数不得超过可用逻辑 CPU 数或 8。

```sh
out=$(mktemp -d build/step-XXXXXXXX)
taskset -c 12-19 python3 benchmarks/cadence/pressure.py build/edge_dag \
  --workers 8 --rounds 3 --raw "$out" > "$out/result.json"
```

脚本用外部单调时钟记录加压前、全部就绪、开始退出和全部退出四个时刻。激活原点最早为进程启动前，最晚为进程结束减最后一次回收时间。只有在整个误差区间都能确定所属阶段的回执才计入该阶段，其余单列为 `uncertain`。检查各阶段的压力样本占比和最后一次切换。脚本退出成功表示记录和分段有效，严格计时结果另看每轮的 `timing_pass`。

```sh
./build/edge_dag qualify "$app/dag.yaml" "$app/deployment-adaptive.yaml" "$app/mock.yaml" \
  --windows 30 --profile "$app/load.yaml" > build/adaptive.jsonl
python3 tools/qualification_report.py build/adaptive.jsonl --html build/adaptive.html
```

共享 CPU 时可另测[仅调度器提前唤醒](../applications/autodrive/deployment-shared.yaml)。[同刻组对照](../review/GROUP_WAKEUP.zh-CN.md)给出两套参数和默认模式的实测取舍。启动偏差、错槽与超预算需要同时审查。

```sh
app=applications/autodrive
./build/edge_dag qualify "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 100 --wake-ahead-us 500 > build/ahead.jsonl
python3 tools/qualification_report.py --html build/compare.html build/steady.jsonl build/ahead.jsonl
```

同时查看错槽、超预算、决策和线程交接分布。提示会占用 CPU，改善交接延迟时也可能推迟其他工作。一次观测不能证明稳定改进，不能忽略启动时刻和缺失的下游输出。

### 可选绑核的配对试验

使用[线程配置](CPU_EXEC.zh-CN.md#linux-线程调度)单独测量绑核。A 和 B 都显式配置调度线程及全部工作线程为 other，timer_slack_ns 设为 1。A 省略所有 cpu，B 将调度线程放在逻辑 CPU 12，其余 13 条通道按名称升序放在 13 到 25。该编号只适用于本次主机。使用默认自动驾驶 Mock、20 个窗口、500 微秒提前唤醒，不加负载、不启用监督，按 ABBAAB 顺序执行。首次试验未排除共享主机背景负载。

| 配置 | 计划实例 | 已启动 | 已启动实例的启动偏差 P50 / P99 / P99.9（微秒） | 错过启动窗口 | 超预算 |
|---|---:|---:|---:|---:|---:|
| A | 4776 | 4773 | 32 / 193 / 323 | 0 | 19 |
| B | 4776 | 4310 | 26 / 188 / 1078 | 61 | 26 |

分位数按实际启动时刻减计划启动时刻，合并同组样本后取最近秩。未启动的实例包括下游缺输入，不能只按已启动实例的中位数判断。两组均未通过严格计时检查。默认部署保留 CPU 迁移能力。未测获准的 FIFO 或 RR。

## 独立的负载与故障配置

`--profile` 选择与 DAG 同名同版本的 `Qualification` 文档。同一份拓扑、部署和 Mock 数据可配多种测量条件。每次命令单独运行。使用额外启用 `ANDORMU_EDGE_CUDA` 的构建才能运行第三条命令。

```sh
app=applications/autodrive
./build/edge_dag qualify "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 100 --profile "$app/load.yaml" > build/load.jsonl
./build/edge_dag qualify "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 10 --profile "$app/faults.yaml" > build/faults.jsonl
./build-cuda/edge_dag qualify "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 100 --profile "$app/cuda-load.yaml" > build/cuda-load.jsonl
```

### 每次调用的附加工作

[CPU 和内存配置](../applications/autodrive/load.yaml)在 `spec.workloads` 按节点名分配工作。[执行代码](../tools/workload.cpp)在每次回调开始后先执行负载，再计算 Mock 数据。计时前分配的工作区在同一节点的多次调用之间复用。不同节点拥有各自的工作区。

| 字段 | 计量和上限 |
|---|---|
| `cpu_iterations` | 每次调用的整数混合运算轮数，最多 5,000,000 |
| `memory_bytes` | 每次逐字节读写的主机工作区，单节点最多 16 MiB，合计最多 64 MiB |
| `gpu_bytes` | CUDA 写入字节数，须为 4 的正倍数，单节点最多 16 MiB，合计最多 64 MiB |
| `gpu_passes` | 每个设备线程的整数运算轮数，最多 64，须与 gpu_bytes 同时给出 |

[CUDA 配置](../applications/autodrive/cuda-load.yaml)保留相同 CPU 工作，并给三项检测添加合成计算。Qualification 的 `spec.gpu_lanes` 按 Deployment 的通道名指定可见设备，例如 `inference: {device: 0}`。使用时必须完整覆盖有 GPU 负载的通道，省略时这类通道默认使用设备 0。每条受管通道上的全部节点都必须配置 GPU 工作。设备不可用、超出显存配置上限或无法预热会在启动前失败。

[设备负载](../tools/cuda_workload.cpp)在工作进程内建立一个 Global Scheduler，每条受管通道使用一个 GPU Exec。编译和预热在激活前进行。CPU 工作者以当前计划的单调时钟、冻结输入和本次授权提交。每个节点的独立流写入计算结果、读回首尾两个字、记录 CUDA 事件，工作线程等待事件再校验结果。只有已确认完成的计算可以交给 Mock 算子。错过授权窗口的任务不会提交，跳过的预约在下一次提交前或排空时取消。无法确认的提交隔离通道，禁止成功报告。不复位设备。

每个受管实例的 gpu 字段记录设备号、通道代次、最迟提交时刻、授权消费与完成时刻及状态。报告中的 GPU P99 包含授权消费后的主机开销和回读。启用 `--supervised` 时，工作进程也会在提交和返回结果时核对 Master 共享的许可窗口。此试验只覆盖同一工作进程内的 GPU 执行，未加载模型、跨进程共享显存或启用持久化设备日志。事件等待可能阻塞，Master 可以停止授权，不能以超时证明设备已经排空。

汇总的 `workloads` 记录各节点配置、成功完成负载的次数 `runs`、GPU 失败次数及主机运算摘要。回调未开始就跳过的槽不计入 runs。负载完成后源数据仍可能因注入而被丢弃。

### 故障及恢复

[故障配置](../applications/autodrive/faults.yaml)按源节点和全局 tick 定位。只允许给本次测量中存在的源实例注入一次故障。`drop` 返回空结果。`delay` 在回调中等待指定的 `delay_us`，上限 1 秒，实际完成时刻仍受正常期限检查。`reorder` 保留本次样本并关闭当前槽，在下一拍先接收新样本、再向 Mock 输入端递交旧样本，按准确实例 ID 拒收旧样本。此试验覆盖 Mock 输入端的顺序检查，尚未验证真实传感器驱动或网络乱序。

每个受影响实例的 `fault.applied` 标明是否真正执行了注入。乱序占用两拍，分别记录 hold 与 reject_old。若线程错过预约，配置过的故障可能根本没有执行，需对照 `fault_events` 和 `applied_events`。故障场景通常返回 3。应另行核对下游是否抑制错误输出、下一组有效输入能否恢复。不能将预期拒绝直接计为正常运行通过。参见[故障测试](../tests/dag_trial.py)和[推演](TRACES.zh-CN.md)。
