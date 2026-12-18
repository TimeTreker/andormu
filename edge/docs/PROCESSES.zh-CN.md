# Linux 多进程部署

启用 YAML 构建后，执行 `edge_dag deploy DAG.yaml DEPLOYMENT.yaml MOCK.yaml PROCESSES.yaml --windows 3`。拓扑声明节点，部署文件把节点映射到通道，进程文件把每个完整通道分给唯一工作进程。三个配置和 Mock 文件共用名称与修订号。下面的片段对应[命令行集成测试](../tests/dag_deploy.py)。

```yaml
apiVersion: andormu.edge/v1
kind: Processes
name: probe
revision: 1
spec:
  processes:
    alpha: [first]
    beta: [second]
```

从单线程启动器调用 [deploy](../include/andormu/edge/deployment.hpp)，每次提供全新的 RunId。先校验算子、映射和有限时域的全图，随后为每个进程编译切片。进程数为 1 至 16。每个子进程只初始化本地算子，关闭非本域的控制端点。Runtime Master 按 PID、身份、计划摘要和顺序核对消息。所有进程就绪后才发送共同激活时刻。激活前的初始化不能执行任务或向设备发送控制指令。

省略窗数时只运行一窗。进程级摘要包含 PID、会话和激活时刻。退出码 0 要求所有进程正常排空退出、任务全部完成、没有计时事件。3 表示任务或计时条件未满足，1 表示部署、监督或清理失败，2 表示参数错误。默认进展超时为 3 秒，必须覆盖启动、空闲和最长执行间隔。到期后停止授权并在清理宽限期后终止本次启动的未退出子进程。父进程消失时由 Linux 通知本次工作进程退出。

## 跨进程数据

[自动驾驶示例](AUTODRIVE.zh-CN.md)按[进程配置](../applications/autodrive/processes.yaml)拆分。下图表示进程间方向，具体节点端口以拓扑为准。

```mermaid
flowchart LR
    capture[采集] -->|图像与点云| perception[感知]
    capture -->|IMU、GNSS、车辆状态| driving[驾驶]
    driving -->|定位结果| perception
    perception -->|感知结果| driving
```

```sh
app=applications/autodrive
./build/edge_dag deploy "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" "$app/processes.yaml" --windows 3
```

存在跨进程依赖时在 spec 内声明 `pool: {slots: 4096, slot_bytes: 1024}`。槽数最多 100,000，每槽载荷最多 1 MiB，按每槽另外预留 128 字节计算的配置预算最多 64 MiB。按写入进程分池，映射按页取整。此限制不包括计划、回执或解码后的本地对象。

全图先编译和校验，再按进程切片。每个导出的生产者实例独占一个槽位，多读者共享，配额不足时在创建进程前拒绝。切片保留全图的起止时刻、通道序号和端到端期限。名义时间只用于规划。实际收到成功回执后，生产进程编码，记录相对共同激活时刻的发布时间，最后以原子操作提交。消费者在原定冻结点核对会话、代次、发布时间和输入约束，不等待迟到者。解码在工作线程中执行。Master 复查共享记录和生产者终态。自定义载荷应通过 [PayloadCodec](../include/andormu/edge/deployment.hpp) 提供有界编解码器。

Linux memfd 先创建可写映射再封存，非写入进程在启动算子前解除可写映射。信任同一应用的进程，封存约束写入，没有保密隔离。有限展开的 deploy 每个槽位只发布一次。整个池在所有子进程退出后解除映射。新会话使用新池。单机全局并发配额不能拆分给多个进程。

## 在线滚动

在 Linux 上从 edge 目录执行。省略 --windows 时持续运行，SIGINT 或 SIGTERM 请求在窗间排空退出。每窗一行 JSON，最后一行为累计结果。退出码与 deploy 一致。将标准输出接到能跟上速率的消费者，观察者阻塞也会消耗下一窗的时间。

```sh
app=applications/autodrive
./build/edge_dag stream "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" "$app/processes.yaml" --windows 8
python3 benchmarks/stream.py build/edge_dag "$app/dag.yaml" "$app/deployment-timer.yaml" "$app/mock.yaml" "$app/processes.yaml" --windows 1300 > build/windows.jsonl
```

1. 每个节点须在首窗内开始，周期至多一窗，无结束拍。每个预留须在所在窗内结束。跨窗数据依赖可用。窗口长度由 deployment 的 window_us 给出。当前路径只处理 CPU 算子，不携带 GPU 许可。
2. 进程、通道线程、算子实例和计时原点持续存在。每个进程最多提前编译一个后继窗。编译线程只读取拓扑和名义边界，不能接触运行中载荷。Master 对每个版本重新核实成员、切片摘要、就绪和激活。交接迟到时仍使用原定边界，超过进展超时则结束会话。
3. 对每个被引用的生产者，设周期为 P，窗口为 W，保留时长 H 为所有消费者中最大的 visible + (lag + 1) × P。默认分配 ⌈W/P⌉ + ⌈H/P⌉ 个槽，包括同进程的跨窗依赖。提前换窗时按下文调整第一项。按绝对拍号循环选槽，以拍号加一作代次。配置上限不足时启动前拒绝。
4. Master 核对所有域的终态、发布和排空确认后才允许轮换。活跃读者通过整窗屏障统一归还，代次冲突立即停止。未提交的代次始终缺失，旧字节不能补位。失联时回收本轮全部子进程和映射，禁止继续发放旧池。要跨进程替换继承业务状态，见[可选检查点](OPERATORS.zh-CN.md#有状态多进程恢复)。

从第二窗起，[主组规划线程](../src/deployment.cpp)把下一个版本的切片、重复通道描述符、指纹和空回执表交给 [StreamMaster](../src/master_window.hpp)。静态校验与首次启动共用实现。每次只准备一个后继，额外保留每域一个文件描述符。规划线程不能收发消息、读取已提交代次或授权。主线程接收准备结果后核对创建进程、完整 RunId、原边界与时间原点范围，失败也消耗这次准备。握手仍重新核验 PID、UID、消息顺序和计划摘要。共享历史仅在前窗排空、索引轮换后导入，有激活回调时还须等待回调批准。

[工作组](../src/worker_window.hpp)同样最多准备一个后继。提前绑定本拍回调、分配调度器与回执存储、校验计划和计算指纹。绑定可能与上一窗执行重叠，即使绑定成功也可能因正常停机而从未执行。启用 CPU 准入时仍由调度线程做当前 CPU 集检查。启用检查点时，仅当本域全部算子允许 `can_prebind()` 且没有待执行的热备恢复，才将后继绑定放到规划线程。否则仅提前编译，到排空后再绑定。准备不导入共享池，不读取载荷。调度线程核验进程、RunId、Owner 和边界，收到 Load 后才导入历史，收到 Activate 后才可派发。

主组结束监督后立即关闭本窗的通信描述符副本。观察回调成功返回后，下一次规划可顺带释放上一窗的计划、回执表与审计记录。只交接一份已排空的记录，规划线程先清理再编译。停止、末窗或失败时由本地对象析构清理。共享池代次、算子、执行许可与租约的生命周期保持不变。

滚动部署的首窗在各进程限制读写权限后建立槽位索引。后续由规划线程预建一份后继索引，使用固定映射描述符和名义版本，只拷贝元数据，不读写共享载荷或提交标记。旧窗排空且规划成功后交换两张索引表。下次预建时回收已退役的表项。规划抛错或两个活跃版本冲突时终止该会话，不启用半成品。共享池容量不随窗数增长。

### 规划线程启动时间

可选的 [processes-delayed.yaml](../applications/autodrive/processes-delayed.yaml) 在 Processes 的 spec 下设置 `planner_delay_us: 2500`。默认值 0，取值为非负整数且小于 window_us。只用于滚动路径。首次激活前可以立即编译后继窗，后续以当前窗原定激活时刻加该偏移为规划线程唤醒时间。若当前窗提前排空并请求下一窗，就提前解除等待。停止信号也能结束等待。

该选项可降低规划线程和同一时刻唤醒的工作线程之间的竞争，也可能使规划工作与后续任务重叠。它不调整节点释放、预约、预算或截止时间。部署前应同时检查错槽、缺输入、超预算和已启动任务的尾延迟。见[压力对照](../review/STREAM_PRESSURE.zh-CN.md)。

[错开规划示例](../applications/autodrive/processes-spaced.yaml)另设 `planner_spacing_us: 10000`，默认 0。Master 的序号为 0，工作进程按进程名升序从 1 编号。规划时间相对当前窗的偏移为 `planner_delay_us + 序号 × planner_spacing_us`。每个偏移必须在窗内，间隔不能为负。示例的四个偏移为 2,500、12,500、22,500 和 32,500 微秒。前一窗已排空时可以提前规划。该配置随检查点一起校验。

[检查点预留示例](../applications/autodrive/processes-staged.yaml)将 `checkpoint_stage_us` 设为 72500。默认 0，非零时应不小于 `planner_delay_us` 且小于 `window_us` 减 `handoff_advance_us`。只有开启检查点且已建立原时间轴的 Master，在切片与池索引准备完毕后才等待此相对本窗激活时刻的偏移，然后预写匿名文件并检查后继主组。提前排空或关闭会打断等待。首次未建立时钟时不等待。工作进程规划时刻不变。该选项计入恢复签名。宿主与调用方需要一起重新编译。

[紧凑预留示例](../applications/autodrive/processes-compact.yaml)设置 `checkpoint_reserve_bytes: 8192`。这是包含 58 字节封装的预留文件总长度。省略或 0 保留旧行为，预留 16,384 字节正文。非零范围 59 至 8,388,666，计入部署签名。支持匿名文件且正文短于预留时，默认长度仍用 v2，其他长度用 v3，普通与需对账的检查点分别编码。恢复前校验长度与零填充。无匿名文件、没有预留或记录达到或超过预留时按 v1 写实际长度，正文上限仍为 8 MiB。检查点和后续在途标记的持久化顺序不变。旧版不识别 v3，切换配置或二进制前应排空，保留可匹配的配置和程序。两个预留选项均为试验参数。

Master 始终生成和校验全部执行计划。各工作进程独立计算整个图的预约和跨窗输入历史，只为自己生成后继窗的可执行计划，逐项比对起止时间、序号和端到端期限。进程与通道归属有变时停止执行。共享池仍在启动时按完整保留期预留。

### 提前换窗

[提前换窗示例](../applications/autodrive/processes-advance.yaml)在 Processes 的 spec 中设 `handoff_advance_us: 5000`。默认 0。此项只改变 stream 的内部分段。设部署窗长为 W，提前量为 A，须满足 0 ≤ A < W。第 k 个内部边界取 kW − A。首窗从 0 开始，有限运行 N 窗仍在 NW 结束，单窗保持原长。中间窗口仍为 W。JSON 的 `begin_us`、`end_us` 给出实际逻辑区间，不能再用窗口序号乘 W 推算起点。任务按原时钟、原相位和原时限运行，不平移传感器时间戳。临近边界出现过载时仍然记录超时和拒绝。

- 示例把首次交接从 100 毫秒移到 95 毫秒。下一次 GNSS、相机、雷达和车辆状态仍在 100 毫秒释放。第 95 毫秒的 IMU 可能受交接影响，须同时检查每个传感器和控制端的启动覆盖率。
- 最短窗口 W − A 内须包含所有节点的首次释放和所有规划偏移。若预约跨过排空边界，则拒绝该窗。规划只看当前和后继窗，不保证更远处的任意周期组合都能切分。
- 只有末窗可延长至 W + A，右端点 kW 不计入。设 g = gcd(W, P)，相位为 φ，最后一拍距 kW − 1 至少 d = g − 1 − (φ mod g) 微秒。当前窗槽数取 ⌈W/P⌉ 和 ⌈(W + A − d)/P⌉ 的较大值。另加原有历史配额，容量不足仍在启动前拒绝。
- 持续模式停止在实际完成的窗口边界。启用检查点后，恢复沿用原始起点和窗口序号，可从提前的内部边界或已对齐的有限终点继续。改变提前量时拒绝继承。若需恢复，应单独验证排空、写盘和接管余量。

### 同刻派发顺序

[启动余量示例](../applications/autodrive/processes-start-limit.yaml)在 Processes 的 spec 下增加 `stream_order: start_limit`。只用于 stream。默认 `task_id`。当同一进程的多个独立通道同时到期时，`start_limit` 先交接最早禁止启动的任务，禁入时刻相同按实例 ID 排序。禁入时刻为 `finish - min_execution_us + 1`。例如同刻到期且最小执行时间相同，500 微秒预算的任务先于 1,000 微秒预算的任务派发。实现不依赖任务名或业务类型。

不同预约起点的先后、输入冻结规则、工作线程领命校验、超时策略和 Master 许可保持不变。操作系统仍可能改变实际执行顺序。报告保持按计划开始时间、实例 ID 排列。恢复时要求同一配置。部署前对照逐任务的启动覆盖率和尾延迟。该选项不保证每种负载都有收益。

### 逐端口核对

设置 `StreamHooks::audit_inputs` 后，Master 在每窗排空后、轮换前填写 `DeploymentReport::remote_inputs`。每个跨进程消费端口记录消费者、端口、绑定的生产者实例、最晚可接受的发布时间和实际提交时刻。普通边从冻结时刻扣除传输时间，定时边还要求登记严格早于截止。计数包括未启动的消费者。同一生产者可能影响多个端口，未提交可能源于上游任务错槽或失败，不能直接解释为传输丢包。

用 `edge_process_receipts` 的 `--stream-inputs` 代替 `--stream` 可在开始偏差之后追加三列，依次是跨进程绑定数、排空后仍未提交数、已提交但迟到数。对照脚本 `benchmarks/stream_pressure.py` 接受 `--audit-inputs`，检查每个已启动任务的跨进程输入均已及时提交。

`benchmarks/stream_pressure.py --audit-schedule` 包含端口审计，另核对每个实例的预约启动时刻，以及每个跨进程端口的生产者实例和最晚提交时刻。允许改变排空边界，窗口须连续编号、起点递增，预约必须落在所属窗口内。诊断程序使用 `--stream-schedule`，在三列端口计数之后输出窗口起点、预约启动时刻和逐端口的名称、生产者实例、最晚提交时刻，再输出计时事件。

`--audit-timeline` 也核对上述预约和绑定。对应的 `edge_process_receipts --stream-timeline` 在预约时刻后追加完成时刻，在每个端口最晚提交时刻后追加实际发布时刻，均为同一逻辑时钟的微秒数，缺失为 −1。未启动且错槽时，完成列记录工作线程发现过期的时刻。若派发前已过期则没有工作线程回执。原有输出格式保持不变。

`producer_timing` 按生产节点统计受影响的消费端口。对未提交端口，`dispatcher_miss` 和 `worker_miss` 分别表示派发时、工作线程领取时错槽，`missing_input` 为上游也缺输入，`other_absent` 包含执行过期等其余情况。对已提交但迟到的端口，依次以启动、完成、发布中第一个超过端口上限的时刻分类为 `late_start`、`late_finish`、`late_publish`。等于上限仍算及时。同一生产者可影响多个端口，分类只表示观测阶段，不能据此认定抢占或通信故障。

设置 `StreamHooks::audit_publications` 自动启用输入审计，并为本次运行实际提交的共享槽填写 `RemoteInput::trace`。共享槽头仍为 64 字节。主备交接只恢复输出和发布时间，恢复的历史输入不含分段。默认关闭，不额外读取时钟。新增公开结构字段，使用方须重新编译。

`--audit-publication` 包含时间线检查。对应的 `edge_process_receipts --stream-publication` 在每个发布时间后追加派发线程开始检查控制消息、完成检查、登记终态和开始编码的时刻，缺失均为 −1。压力脚本只比较从首窗启动的运行，要求所有实际发布的端口都能核对四个时刻，且同一生产者的记录一致。

`publication_stages` 以每个迟交端口首次超过上限的时刻分类。生产者完成时已超限记为 `before_receipt`，否则顺序检查上述四个时刻以及发布时刻，对应 `before_check`、`control_check`、`retirement`、`notification` 和 `encoding`。仅对按时完成但迟交的端口，累计完成到登记终态、登记到开始编码、编码到发布的微秒数。控制消息检查可能早于工作线程完成，`control_overlap_us` 只计其与完成到登记区间重叠的部分，已包含在 `receipt_us` 中。按端口累计会重复计入扇出，不能当成进程 CPU 开销。

设置 `StreamHooks::audit_receipts` 自动启用上述两级审计。仅开启时，每条计划命令分配一条回执记录，每个共享槽在对齐后的载荷之外多占 64 字节。计入原 64 MiB 限额，超限在建池前拒绝。派发线程将当前命令的观测结果写入共享槽并随原代次发布。恢复的历史输入无回执分段。使用方须重新编译。

`--audit-receipts` 调用 `edge_process_receipts --stream-receipts`，在四个分段时刻后加五列。依次为持锁入队、工作线程准备通知、派发线程重新持锁观察队列的微秒时刻、入队时的派发路径、是否从空队列变为非空。路径 0–5 依次为批次间交接、定时等待、排空等待、轮询、控制检查、回调。控制检查期间入队使用检查返回后持锁的时刻。仅首个入队者尝试通知，派发线程可能先取走回执，未观察到通知时间记为 −1。整个版本未发布时五列均为 −1。

`receipt_queue` 按受影响端口计数。迟交分为入队前已迟、持锁观察后才迟，以及在两者间越过上限。最后一类按上述六条路径分类，另按合并通知、未观察到通知、准备通知前超时和准备通知后超时拆分。`queued_us` 与 `dispatch_us` 只对按时入队却迟交的端口累计完成到入队、入队到持锁观察的时间。这里包含通知、线程调度、控制检查或锁竞争等可能重叠的影响，不能直接解释为内核唤醒延迟。

只保留迟交明细和批次汇总时，可用 `python3 -B benchmarks/stream_late.py LATE.jsonl NAME=RESULTS.json ...` 对账。每行以 batch、run_index、side、load 定位一次运行，记录 producer、consumer、port、latest_us、finished_us、published_us 和上述九列观测。脚本按运行和生产节点重新汇总延迟阶段及队列指标，拒绝缺行、重复端口、时间冲突和汇总不符。成功仅代表明细与汇总一致。原始回执的摘要、完整端口绑定和按时样本仍须用原始文件复核。

### 资源上限和端到端延迟

`edge_dag stream` 末尾加 `--audit`，每窗输出不可用绑定、错槽、超预算、最大开始偏差，以及声明 `end_to_end_us` 的实例总数、启动数和最大端到端耗时。耗时由完成时刻减去最早的传递输入采样时刻，包含已启动但未成功的任务。未启动的任务不进入最大值，整窗无样本则返回 null。示例图只有控制节点声明此约束。审计会增加观测开销。

```sh
app=applications/autodrive
python3 benchmarks/stream.py build/edge_dag "$app/dag.yaml" "$app/deployment-timer.yaml" \
    "$app/mock.yaml" "$app/processes-spaced.yaml" --windows 1300 --audit \
    --max-rss-kib 32768 --max-threads 24 --max-fds 48 \
    --max-start-delay-us 1000 --max-end-to-end-us 172000 > build/stream-audit.jsonl
```

以上阈值用于本机试验。采样器读取每个非末窗的 Master 和工作进程，逐项相加后取峰值。共享页可能重复计入，采样之间的瞬态峰值不可见。汇总的 `limits` 和 `peak` 分别记录资源上限和实测峰值。

两个延迟选项自动开启审计，按整个会话的最大值检查，等于上限允许通过。它们不修改 DAG 的计时策略。启动偏差检查要求所有任务都有启动样本。端到端检查要求至少有一个声明了该约束的实例，且每个声明实例都有样本。没有声明的窗口不需要提供样本。汇总的 `latency_limits` 记录延迟上限，`exceeded` 列出实测超限项，`incomplete` 列出覆盖不足的延迟项。旧程序缺少启动计数时不能执行启动偏差检查。

`timing_pass` 保留运行时原始结论。`checks_pass` 还要求审计无异常、资源和延迟检查全部通过。失败返回 3。数据不全、进程退出码与统计不符或校验失败时返回错误，不输出通过摘要。只保留当前窗口和累计计数。
