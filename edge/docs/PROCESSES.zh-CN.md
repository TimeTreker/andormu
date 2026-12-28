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

有限部署在 `--windows N` 后可加 `--startup`。该模式与服务参数 `--service-events` 互斥，同样向标准错误写入会话尝试，另在正常排空后的部署汇总中输出 `launch_us`。普通部署及服务的输出格式不变。命令行在创建子进程前关闭已解析的四份 YAML。

| 单调时钟采样点 | 含义 |
|---|---|
| entered / expanding | 进入 deploy / 完成配置映射与算子预检 |
| expanded / planned | 展开周期实例 / 全图编译和独立校验结束 |
| partitioned / spawning | 分区及局部计划比对结束 / 共享池与跟踪缓冲准备完成 |
| spawned / inspected | 创建全部工作进程、收紧 Master 权限 / Master 完成域与计划检查 |
| ready | Master 确定共同激活时刻 |

上述值为绝对微秒。工作进程可能在创建其他进程时就开始初始化。工作进程行的 `registered_us`、`ready_sent_us` 取自 Register 和 Ready 消息的发送时间，不计作 Master 接收时间。有限部署默认提前量 50,000 微秒，可在 Processes 的 spec 设置 `finite_activation_lead_ms`（整数 1 至 50），`ready` 取共同激活时刻减该值。C++ 报告里未达到的采样点为 0，调用方需重新编译。滚动部署不输出启动时间线。

启动证据 v2 要求检查结束后才发出 Ready，每个工作进程必须先注册。`handshake_medians_us` 的第一项从开始建组到最后一个注册发出。其余三项把检查结束至共同决策的区间分为等待剩余注册、到最后一条 Ready 发出、到 Master 决策。各项独立取中位数。复算保留对早期无版本号记录的支持，不从旧记录推算缺失的时刻。

使用 [启动测量脚本](../benchmarks/deployment_launch.py) 复测本机已试装且可信的自动驾驶 CPU Mock 目录。摘要取自构建结果，脚本在前后两次按规范归档核对文件内容。第一条命令轮换 1、5、15、30 窗，每档四次。第二条命令使用原服务输出，固定 30 窗，按旧新新旧、新旧旧新执行。两种模式均按行输出 JSON，全部计时通过时返回 0，任一计时失败返回 3。脚本不会切换当前版本。 将两份输出分别存为 `startup.jsonl` 和 `compare.jsonl`。[离线复算](../benchmarks/deployment_launch_report.py)按采样顺序核对两批观测及 24 个独立会话。`BINARY_SHA256` 取自当前候选构建的可执行文件摘要。输出按阶段结束点命名，表示相邻采样点的耗时中位数。日志摘要用于复核记录完整性，不能单独证明来源。

```bash
python3 -B benchmarks/deployment_launch.py "$CURRENT" "$SHA256"
python3 -B benchmarks/deployment_launch.py "$CURRENT" "$SHA256" --previous "$PREVIOUS" "$PREVIOUS_SHA256"
python3 -B benchmarks/deployment_launch_report.py launch.json --create startup.jsonl compare.jsonl "$SHA256" "$PREVIOUS_SHA256" "$BINARY_SHA256"
python3 -B benchmarks/deployment_launch_report.py launch.json
```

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

[检查点预留示例](../applications/autodrive/processes-staged.yaml)将 `checkpoint_stage_us` 设为 72500。默认 0，非零时应不小于 `planner_delay_us` 且小于 `window_us` 减 `handoff_advance_us`。只有开启检查点的 Master，在切片与池索引准备完毕后才等待此相对本窗激活时刻的偏移，然后预写匿名文件并检查后继主组。提前排空或关闭会打断等待。显式指定偏移后，首窗也等到激活回调确定原点才提交主组规划请求，在原激活时刻基础上计算规划和预写偏移。首窗在途标记仍在激活之前提交。默认偏移 0 保持原行为。[较晚预写对照](../applications/autodrive/processes-late-stage.yaml)改为 83500 微秒，仍要检查提前排空和长尾。工作进程规划时刻不变。该选项计入恢复签名。宿主与调用方需要一起重新编译。

`checkpoint_stage_cycle_us` 接受非空正整数序列，与 `checkpoint_stage_us` 互斥。每个偏移都须不小于规划延迟、小于最短窗口，若另设非零 `checkpoint_reserve_us`，还须小于该值。序列从第一个逻辑窗口开始循环，索引为窗起点除以 `window_us` 的向上取整值对序列长度取余。提前排空不重用上一项。换代或备组接管从已验证边界继续，序列长度、顺序和全部偏移计入恢复签名。沿用单值配置的激活、提前排空、关闭和同步规则。调用方须重编译。

[第四窗提前预写](../applications/autodrive/processes-cycle-wide.yaml)只改第四次偏移至 42.5 ms，其他三次仍为 72.5 ms。独立建立检查点。对照[正文同步与授权记录](../review/STREAM_WIDER_PREWRITE.zh-CN.md)，不得据此省略正文同步或授权前的目录同步。

封存页的 `barriers.save[].body` 为正文后缀写入的开始和结束，均从保存开始计微秒。包含重试，不包含前面的定位、后续 `fdatasync` 和封存字节写入。`stream_boundary.py --sync-threshold-us 2000` 单列 `before_body`、`body_write`、`write_to_sync`，旧记录不补零。

[后移实验](../applications/autodrive/processes-cycle-later.yaml)使用 `[72500, 72500, 72500, 77500]`，[前移实验](../applications/autodrive/processes-cycle-earlier.yaml)将第四项改为 62500。两者只改变每四窗中的最后一个预写目标时刻，不改变任务时限、发布屏障和交接上限。

[快照轮询示例](../applications/autodrive/processes-snapshot.yaml)在 Processes 中设置 `checkpoint_poll_us: 700`，范围 0 到 1,000 微秒且须小于最短窗口。默认 0 维持原阻塞接收。仅检查点流生效，非零值纳入恢复签名，调用方需重新编译。

`checkpoint_reply_poll_us` 可单独限制 Master 收集快照回包的忙等时间。省略时继承 `checkpoint_poll_us`，显式 0 让 Master 阻塞等回包。两者均为 0 至 1,000 的整数，须小于最短窗口。单独指定回包预算不改变工作进程等待快照请求的方式。显式指定与原来相同的预算保留恢复签名，改变有效值则拒绝旧配置的检查点。公共结构变动后重新编译调用方。

Master 从开始发送请求前计时，发送、编码跨窗数据和已收到的回包都占用这一段预算。每个域仅能使用剩余部分，耗尽后阻塞至原接收截止时刻。回包仍须通过通道身份、RunId、长度和总容量检查。该选项不改变激活时刻。

工作进程在本窗本域停止后等待快照请求，用全图本窗最后一个计划启动时刻作为轮询起点。Master 以开始请求快照的时刻作为轮询起点，各域回包共用这一次预算。区间前后阻塞等待，迟到只使用剩余预算。早到的消息仍立即检查。只有全局排空、计时、覆盖与预写验证通过后才发送快照请求，发送方身份、消息内容和总接收超时仍须通过原检查。该选项增加短时 CPU 消耗，需按负载测量。

[逐窗执行线程配置](../applications/autodrive/processes-disk-retire.yaml)使用 `checkpoint_lanes: per_window`，默认 `persistent`。只在启用检查点的多进程流中生效。每个执行线程处理本窗的通道任务，最后一条回执发出后可以返回。调度器排空并等待全部执行线程退出，包括没有任务的通道，之后才允许算子提供快照。工作进程、算子实例、内存池、通道可用时刻、降级状态和调度反馈都跨窗保留。算子不能依赖跨窗的线程局部变量。

收到下一窗准备命令后重建线程，按原通道配置重新校验调度参数，所有线程必须重新就绪。逐窗策略不与单独设置的调度器策略、会改变域调度器范围的 Master CPU 放置或预热线程专用的通知延迟选项组合，避免新线程继承错误的调度策略或亲和性。重建、线程析构和回收开销全部计入原时轴。主备必须使用相同的策略。

[逐窗回收示例](../applications/autodrive/processes-retire.yaml)在快照轮询基础上选择 `checkpoint_planner: per_window`。默认 `persistent`。该选项仅改变检查点流中 Master 规划线程的生命周期。规划线程完成匿名预写和后继计划后退出。Master 在快照收集前等待该线程完全结束，保留后继计划。观察回调、停止检查和工作组准备命令都通过之后，才可启动下一条规划线程发布在途标记。最终窗仅有异步标记时，规划线程完成发布并通知等待者后立即返回。激活前仍须核对发布结果，排空后仍须在收集前 join。发布失败禁止激活，工作进程仍常驻。

[逐窗工作进程规划](../applications/autodrive/processes-disk-workers.yaml)可单独设置 `checkpoint_worker_planner: per_window`，默认 `persistent`。开启后，使用检查点的工作进程只在有下一窗时启动规划线程。切片和允许的预绑定结束后线程退出。调度器在本窗排空后、调用快照之前等它结束。准备好的后继仍在原工作进程中，必须收到下一条 Prepare 命令才可切换。没有后继时不等待不存在的任务。规划异常和线程启动失败仍中止运行。

该策略不改变 Master 的 `checkpoint_planner` 或执行线程的 `checkpoint_lanes`。与逐窗执行线程相同，禁止显式调度器策略及会改变域调度器范围的 Master CPU 放置。启用后计入恢复签名。算子预绑定必须允许在对应线程退出后继续使用回调。若规划尚未完成，等待会占用收集时限。只有在目标负载上复核回收和跨窗延迟后再选择该策略。

逐窗创建线程也会占用放行余量。部署前应同时比较标记排队、旧主退出与端到端接管。非默认值计入恢复签名，主备和恢复方须使用相同配置，变更结构后需重新编译。

[备组恢复示例](../applications/autodrive/processes-restore.yaml)在快照轮询基础上设 `restore_poll_us: 1000`，保持常驻规划线程。默认 0，最大 1,000 微秒且须小于最短窗口。该选项只用于热备组算子状态下发和应答。按预告的原激活时刻向前计算一次固定轮询区间，每个域等在同一区间，窗口外仍阻塞，早到可唤醒。原有超时、对端凭据、会话身份和确认消息检查仍有效。启用后确认等待可能增加 CPU 竞争，尚未接管的备组也会消耗轮询时间。

可单独指定 `restore_reply_poll_us`，取值 0 至 1000 微秒且须小于最短窗口。省略时继承 `restore_poll_us`，显式相同值保持恢复签名。值不同时，两者分别控制工作进程等待状态和 Master 等待确认，实际配置参与恢复签名。[仅回包轮询](../applications/autodrive/processes-disk-chassis-reply.yaml)让备组工作进程阻塞至收到状态，减少旧主退出时的竞争。备组 Master 在完成独占接管、对账和分发后，才可能使用激活前的最后 1000 微秒轮询。所有回复共用绝对区间，超时、对端凭据、恢复身份和逐域确认检查不变。修改头文件后须重编。

备组在 Ready 前保留本次 RunId 和预写意图的编码，首次发布后释放。启用 `TakeoverTrace` 时，`restore_sent` 和 `restore_acked` 按域记录监督进程的发送返回和确认通过时刻，0 表示未完成。探针仅在全组恢复成功时输出 `standby_restore_us`，以检查点校验完成为零点。`stream_boundary.py --slack` 拆分为全部发送、等待首个确认、读取其余确认和返回耗时。读取顺序固定，无法据此推断各工作进程独立完成的先后。

[单页预留与恢复轮询实验](../applications/autodrive/processes-page-restore.yaml)在 [4,096 字节预留](../applications/autodrive/processes-page.yaml)基础上增加备组恢复轮询 700 微秒，保留原检查点轮询 700 微秒。两组使用相同配置，单独建立检查点，不更改默认部署。

[72.5 ms 预写加恢复轮询](../applications/autodrive/processes-page-margin-restore.yaml)与 [margin](../applications/autodrive/processes-page-margin.yaml) 只相差 `restore_poll_us: 1000`。两种布局都保留单页封存和提交后备组目录预同步。对照时分别建立检查点，不能混用两种布局的签名。详见[备组恢复与发布记录](../review/STREAM_CARRY_LINK.zh-CN.md)。

[意图预唤醒](../applications/autodrive/processes-page-intent.yaml)设置 `intent_poll_us: 300`。仅用于有后继窗且启用预告或双热备覆盖的检查点流。取值为 0 至 1,000 微秒且须小于最短窗。非零时须使用常驻规划线程，并计入恢复签名。变更 `ProcessLayout` 后需重新编译调用方。

`intent_poll_start` 默认为 [after_commit](../applications/autodrive/processes-page-hint-commit.yaml)，也可选择 [before_collect](../applications/autodrive/processes-page-hint-collect.yaml)。后者要求正的 `intent_poll_us`，在预写成功后、收集快照前仅发一次提示，提交后不续期。慢磁盘可能耗尽提示区间，规划线程回到原有条件等待。提示不携带任务、租约或授权。上一窗完成持久化、观察和停止检查且下一窗准备命令发送成功后才允许入队。两种配置的恢复签名不同。

[before_seal](../applications/autodrive/processes-page-hint-seal.yaml) 只允许在 `sealed_4k`、常驻规划线程和正的 `intent_poll_us` 下使用。正文同步成功后、封存字节写入前提示一次。超长记录退回普通写入路径时不提示。提示不产生任务，不改变原截止时刻。封存前重新检查文件身份，写入和同步封存字节后再次核对。失败仍封锁执行。成功后继续执行原有的观察、停止检查和准备流程，未命中轮询时正常通知。此策略单独计入恢复签名。

`StreamHooks::sample_hint_version` 可配合 `commit_trace` 在指定版本完成持久化后、调用 `retired` 前，持规划锁复制本窗发出的 `retiring_hint` 并记录 `hint_sampled`。默认 0 跳过采样。观察者在锁外运行，下一窗是否入队仍取决于原有检查。`intent_hint` 仍只反映上一窗交到本窗的实际入队。修改结构后调用方需重编。

接管探针仅选择将要退出的目标版本。`stream_boundary.py --exits` 按布局、版本和状态汇总 `retiring_hints`。`off` 表示未记录到提示，`unseen` 表示尚未记录进入，`entered` 表示已进入且未记录停等，`parked` 表示规划线程已记录返回阻塞路径。`sample_to_exit_us` 计量采样至退出前读钟的间隔，包含在观察耗时内。线程可能在此间隙改变状态。未到达目标或旧格式无此采样时跳过该分组。

[意图提前链接](../applications/autodrive/processes-page-hint-prelink.yaml)是单页模式下的实验选项。默认 `intent_link: publish` 在获得发布许可后创建 `pending` 名称。选择 `reserve` 时，持有租约的主组同步下一窗的匿名意图并核验当前页后，提前为该意图创建 `pending`。该名称不具备恢复或授权效力。只有收到发布许可后才核对描述符、文件身份、变更时间和全部内容，随后关闭、原子替换并同步父目录。遇到名称冲突或核验失败则停止。超长检查点需要临时名称时先核对并移除自己的预写，再走完整同步写入。无法使用匿名文件时沿用同步写入。此选项计入恢复签名。

备组没有提前链接权限。故障后仍只读取 `image`。取得独占租约后清理任何遗留的 `pending`，清理后必须重新同步目录，即使备组此前已经同步过。停止和观察拒绝也可能留下未提交的名称。

`CommitTrace::intent_hint` 保存提示发出、截止、规划线程进入和到期重新等待的时刻，按入队时可见的状态记录，未观察到的时刻为 0。探针的 `intent_hint_us` 按版本给出预算、从发出到入队、进入和重新等待的微秒数，缺失间隔写为 −1。入队时仍在轮询路径上不保证线程当时在 CPU 上运行。

[规划线程短等待](../applications/autodrive/processes-page-pause.yaml)在同一时限内设置 `intent_poll_mode: pause`，要求 `intent_poll_us` 为正。在 x86-64 上执行处理器暂停指令，其他架构沿用线程让出。省略或指定 `yield` 维持原行为。该项可能增加并发 CPU 占用，写入恢复签名。轮询仍以提示撤销、原定轮询结束或激活时刻三者中最早者为止。到期后仍须重新持锁检查实际任务。没有提交、停止或观察回调否决时，提示本身不能触发发布。

热备探针的 `standby_grant` 记录意图持久化至恢复检查返回的 `after_intent_us`、再至首域激活时限检查的 `guard_to_check_us` 和检查时的有符号余量 `first_check_slack_us`。末项不大于零时已过授权边界。读数取自实际检查，不能证明通道发送完成或所有域均已激活。未执行首域检查时没有该记录。`RuntimeReport` 和 `TakeoverTrace` 增加成员，使用这些头文件的调用方须一起重新编译。

`standby_checks` 给出域总数及按发送顺序采集的检查余量 `slack_us`。余量不增加，首次非正值对应失败域，未尝试的域不填零。检查间隔包含前一次通道发送和两次检查之间的调度时间。这里只验证发送前的边界，不能用来推断对端实际启动。`DomainReport`、`TakeoverTrace` 和 `CommitTrace` 的调用方需要重新编译。

主组提交检查点后，通知规划线程在互斥锁外短暂轮询，期间主动让出 CPU。以发出提示时刻加配置值和原下一窗边界中较早的时刻为限。提示到期后恢复阻塞，不能阻止之后的正常发布。只有观察回调成功、停止检查允许、工作进程准备命令发送成功并取出有效后继计划后，主线程才能提交发布工作。所有激活仍须完成目录同步。

规划线程在同一把互斥锁下登记和清除实际轮询状态。主线程先在锁内放入发布任务，再结束提示。仅对已登记的轮询省去重复通知，因为工作线程在重新持锁后必然检查停止和待发布任务。提示已发送但线程还未进入轮询、轮询已结束或未启用提示时，仍发送普通通知。

[先解锁再通知](../applications/autodrive/processes-page-unlock.yaml)设置 `intent_wake: unlocked`。任务和提示仍在锁内更新，只把已入队任务的唤醒移到解锁后。默认 `locked`。若规划线程正在轮询则两侧都不重复通知。配置写入恢复签名。`handoffs[].intent_wake` 记录实际路径 `locked`、`unlocked` 或 `polling`，可按路径复核等待。它不区分线程是否已被系统调度。

对磁盘接管记录运行 `python3 -B benchmarks/stream_boundary.py CAPTURE --slack`。各组 `stages` 保留到达时余量，`elapsed` 统计两次采样之间的耗时，单位为微秒。P95 取从小到大第 ⌈0.95 × 样本数⌉ 项。`verify_remainder` 从整段验证中扣除锁、身份、同步、加载。未观测到的完成时刻无耗时样本，后续阶段样本数可能更少。点位差包含观测开销。

同时使用 `--slack --exits` 会在每个提交余量区间的 `commit_margin_us` 中增加 `exits_by_outcome`。目录同步前已超时、在同步期间越界、同步后拒绝、原条件通过、缺少备组标记记录分别统计。未到目标提交的尝试没有该余量，仍在原始分母中。逐条核对退出状态、观察时长、主进程与工作组回收耗时及回收后余量。每个可选指标保留各自样本数。

使用 `stream_takeover.py --audit-stops` 时，探针只对原组目标窗设置 `StreamHooks::sample_stop_version`。默认零关闭，非零要求启用检查点，版本号按本次启动计算。每域记录主进程发送 Stop、工作进程收到 Stop、发送 Stopped 的起点和返回、关闭本窗通道副本、主进程受理 Stopped、工作进程收到检查点请求。所有时间均以目标提交完成为零点向前计微秒。只有提交成功后才能读出完整样本，未到目标不产生 `worker_stops`。采样成本计入实测。

接管探针另可启用 `--audit-wait`。测试父进程通过 `waitid(P_PID, ..., WEXITED | WNOWAIT)` 观察旧主，随后用原 `wait4` 回收并核对 PID 和退出状态。额外调用和调度耗时都计入接管时间。只有到达目标提交后才输出 `master_wait`，以旧主执行 `_exit` 前的采样为零点。单备组开始等待可为负值。有丢主通知时，等待不得早于该通知。父进程首次观察到退出不代表内核实际结束进程的时刻。

`stream_boundary.py --exits` 将旧主退出总时间分为开始等待前的时间 `exit_to_wait_us`、等待至观察到退出的时间 `exit_wait_us`、观察到退出至回收的时间 `wait_to_reap_us`。只计算零点起的部分。三段之和等于 `master_exit_us`，不能重复扣减。等待开始较早时仍须核对提交、工作组清空、独占、对账、目录同步及激活授权。

`--slack --exits` 按域号和 `worker_exits` 关联。分别统计 Stop 送达、Stopped 返回相对主进程受理的有符号差、发送返回到关闭副本、关闭到检查点请求、提交及父进程观察到回收的时间。主进程可能在工作进程发送返回前就收到消息。这里关闭的只是每窗副本，会话通道仍用于检查点等通信。回收时刻是父进程的观察上界，无法据此确定内核关闭最后一个描述符或进程实际退出的时刻。

同一次接管的 `worker_N_slack_us` 为父进程观察到域 N 回收时的剩余微秒，等于旧组清空时余量加清空前最后这段等待。存在备组标记读数时，`directory_begin_slack_us` 和 `directory_end_slack_us` 以原激活边界为零，等于零也已超时。`worker_N_to_directory_us`、`reap_to_directory_us`、`notice_to_directory_us` 分别从该域回收、全组清空和观察到失联算至开始同步。它们相互重叠，均不含 `standby_directory_us`。缺少对应端点时不填该项。父进程完成 waitpid 的先后不能证明各进程关闭通道或退出的实际顺序。

旧主进入退出前的读钟到失联通知属于旧主退出间隔。按每条记录从持久化完成起算，`commit_to_notice_us` 为观察时长加上旧主退出前读钟至失联通知的时长，`notice_slack_us` 为此时距离原边界的剩余微秒数。若有规划线程提示采样，观察时长还能拆成 `commit_to_sample_us` 与 `sample_to_exit_us`。通知、采样和进程 CPU 不能与主路径耗时重复相加。

同一二进制比较两份进程配置时，在 `benchmarks/stream_takeover.py` 使用 `--mode paired-layout --alternate-processes B.yaml`，位置参数提供 A，不传 `--binary-b`。每 16 次尝试覆盖 8 对，第 3 至 6 窗各测一次 AB 和 BA。每一对相邻执行，两次使用独立检查点和相同目标窗。批内旋转首个目标窗。复算输出 `layout_pairs`，逐目标列出两边都成功、仅 A、仅 B、两边都失败的非零对数。`committed` 核对目标提交，`passed` 还要求原时钟恢复并按时首次启动。未提交也保留在分母中。旧版 `paired-depth` 仍按原顺序复算。

热备在工作进程创建后、进入就绪前，为每个进程预留一个上限 16 KiB 的恢复包并写入本次运行身份。接管取得独占锁并核验持久化记录后才填入算子状态，整包长度超限、名称顺序不符或重复填充都会失败。完成所有校验和所需对账后才按同一运行身份发送。工作进程校验对端、运行身份及长度后直接读取包内状态。

[单页延时预写实验](../applications/autodrive/processes-page-stage.yaml)在同一 4,096 字节预留基础上设置 `checkpoint_stage_us: 62500`，不加备组轮询。预写作用于匿名文件，当前实例的算子状态仍在窗口排空后收集并持久化。

[预建实验](../applications/autodrive/processes-page-precreate.yaml)将 `checkpoint_io` 设为 `precreate`。在窗口内独占创建 `pending`，提交前核对文件身份。中断留下的 `pending` 在独占恢复时清理，恢复只认 `image`。预留大小沿用原有规则，不能和直接写入同时使用。不支持匿名意图文件的文件系统仍走普通同步写入。

[单页封存实验](../applications/autodrive/processes-page-sealed.yaml)采用 `checkpoint_io: sealed_4k`，必须设置 `checkpoint_reserve_bytes: 4096`。每次授权前用新文件发布 4 KiB 在途标记，文件同步、替换及目录同步均先于执行。规划线程核对本窗标记和下一窗身份。首个载荷字节为 0xff，无法作为单页内的合法标签长度。排空后先覆盖其余正文和校验和并执行 fdatasync，再写入完成字节并再次执行 fdatasync。两道数据屏障之间旧标记仍不具备恢复资格。目录项未改变，当前提交无新增目录同步。下一次授权仍须替换并持久化新标记。未预留的末窗及超长记录走完整文件替换路径。

### 热备接管意图

`standby_intent` 默认 `replace`，保持上述新文件协议。可选 `rewrite_4k` 只改变热备接管第一次授权前的操作，要求 `checkpoint_io: sealed_4k`、`checkpoint_reserve_bytes: 4096`、`standby_image_sync: on_promotion`（默认）。目录可按原策略预同步。启用后镜像可能在同一 inode 上先后封存，禁止借用之前的镜像同步。策略计入预告和恢复签名。主组及后续各窗仍按原策略预写新文件。

备组只在内存中准备运行身份。旧组退出、租约及目录屏障通过后，先同步、校验并持有读取完整镜像的描述符。恢复及所有工作进程确认成功、原截止时刻仍有余量时，逐字节复核原页，核对单链接、尺寸和目录项指向，再以 `O_DIRECT` 写入完整的 4096 字节在途标记。执行 `fdatasync`，再次核对文件身份并关闭描述符后，才允许逐域检查激活时限。未修改目录项。非单页镜像仍使用完整的新文件替换及目录同步。

恢复拒绝不会修改旧镜像。短写、文件身份改变、同步或关闭失败均停止授权，不能再用替换路径覆盖不确定结果。中断可能留下旧镜像、在途标记或损坏页。下一持有者仍须核验全部恢复条件，在途或损坏页拒绝自动继续，可能需要外部处置。该选项需要目标文件系统支持直接写，未假定断电时单页写入原子性。只用于同次 Linux 启动的 CPU 实验。

[主组复用封存页](../applications/autodrive/processes-disk-reuse.yaml)选用 `intent_prewrite: reuse_4k`。仅适用于 `sealed_4k`。不允许同时提前链接或预写匿名页。规划线程只保留下一个版本的准确标记，核对本窗在途页。正文和封存两次同步成功后保留文件描述符与完整封存内容。下一次获准发布时复核内容、目录项和文件身份，以对齐的直接写更新整页、同步并再次核对身份。未成功写入并同步前不允许执行。短写、同步失败或身份变化后停止，不覆盖可疑状态。大于单页的检查点按原协议替换文件并同步目录，下一次标记也采用同步替换。进程在下一次发布之前退出仍留下已封存的恢复点。

主组的这一选择会改变恢复签名，须重新编译。热备接管仍单独选择 `standby_intent`。本机试验减少了旧主退出时匿名文件的回收，但可能把同步开销移至排空和下一窗授权。必须同时评估这两条路径，断电恢复仍待目标设备验证。

[双标记预写](../applications/autodrive/processes-page-paired-intent.yaml)可在 `checkpoint_io: sealed_4k` 时使用 `intent_prewrite: paired`，默认 `single`。规划线程为连续两个版本分别创建和同步匿名文件，第二个文件保持匿名，额外占用至多一个文件描述符和一个 4 KiB 页。仅持有租约的主组可这样预写。下一窗检查完整运行身份，取出第二个已同步标记。若只剩一个后继或版本号到达上限，则仅准备当前需要的标记。文件系统不支持匿名文件时仍使用普通同步路径。

[直接预写意图页](../applications/autodrive/processes-disk-chassis-direct.yaml)可在 `checkpoint_io: sealed_4k` 下指定 `intent_prewrite: direct_4k`。主组规划线程及预备接管的备组均以 `O_TMPFILE | O_DIRECT` 打开匿名文件，按 4096 字节对齐一次写完单页，再执行原来的 `fsync`。短写、同步失败或目录不支持时该次准备失败，禁止用部分页发布，不会回退到缓存写。该选择与 `paired` 互斥并进入主备签名。首次冷启动标记、排空后正文写入、封存、校验、链接、替换以及目录同步保持原流程。该选择不改变恢复协议或存储资格要求。调用方须重编。

探针的 `intent_stage` 逐窗记录 `single`、`paired` 或 `reused`。只有 `paired` 记录第二次文件同步耗时，已包含在该窗 `intent_sync_us` 内。`reused` 的本窗匿名文件同步为零，仍保留发布的目录屏障。配合 `stream_boundary.py --sync-threshold-us 2000`，可按布局、版本、是否为目标窗和准备方式核对实际同步、预写完成至正文同步的间隔以及交接时的目录同步。旧记录缺失的准备方式不填零。

预写不提供执行许可。使用文件前必须完成现有的标记检查、封存、观察和停止检查。允许提前链接时也仅涉及直接后继。每次发布仍要替换并同步目录，任一同步失败即封锁。备组只能为自己的目标版本预写，提升后沿用原对账与授权规则。该选项计入恢复签名。新增结构字段后需重新编译调用方。

### 交接标记复用

主组规划线程预写成功后，额外保留一个直接后继版本的序列化在途标记，单页封存时正文为 4,038 字节。交接时复用这个缓冲区，省去目录同步前重新编码和填零的工作。双标记预写只保留直接后继的内存副本，下一份预写文件继续独立校验。备组仍须先取得租约并提升。

先核对完整运行身份，再由持久化层核对已预写的字节。成功发布后释放该副本。未封存、身份不符或同步失败均不能授权。没有预写的首次启动沿用原路径。磁盘格式、恢复签名及目录同步屏障保持不变。

[77.5 ms 预写布局](../applications/autodrive/processes-page-sealed-mid.yaml)只调整 100 ms 示例中准备下一窗标记的时刻。与 62.5 ms 配置相比，规划线程还剩约 19 ms 到通常的排空时刻。若预写未完成，提交线程必须等到规划成功。规划失败仍封锁，迟到仍受原时限约束。默认布局不变。

在 `benchmarks/stream_boundary.py` 中用 `--sync-threshold-us 5000` 复核。`save_latency.wait_to_collect` 从排空后请求规划就绪算到开始收集状态。`request_to_durable` 逐窗累加该等待、收集和保存耗时后，再计算分位数。缺少规划时间戳的旧记录仅计入已有的分段统计。该区间不含退出回收、恢复和重新授权，接管是否按时以完整探针结果为准。

[72.5 ms 预写](../applications/autodrive/processes-page-margin.yaml)保持备组在收到提交提示时提前同步目录。[推迟备组同步的对照](../applications/autodrive/processes-page-promotion.yaml)仅将这一步放到接管后。两者的主组仍须在授权前完成意图文件持久化、替换和目录同步。复核时 `save_latency.intent_directory` 单列后继意图的目录同步，`request_to_guard` 逐窗累加规划等待、收集、保存及到达授权检查点的时间。两项只统计已观察到的后继交接，包含接管失败前的交接。注入退出时没有下一次主组交接，不能拿目标窗的保存或备组的目录同步来补。

设置 `checkpoint_stage_us`、`checkpoint_stage_cycle_us` 或 `checkpoint_reserve_us` 时，规划线程在分区和内存池准备后立即校验下一窗的 Master 计划，再等待预写时刻。提前排空仍可唤醒预写，未通过存储检查不得收集状态。规划线程只保存静默的通道副本和计划，执行许可仍由原激活检查决定。跟踪开启时 `CommitTrace.successor_prepared` 记录后继校验成功的单调时钟时刻，末窗为零。未安排预写或预留时刻时保留原顺序。

[排空唤醒压力配置](../applications/autodrive/processes-page-drain.yaml)将预写安排在 100 ms 窗口结束前 1 微秒。仅当排空后的就绪请求不晚于预写起点时，`save_latency.after_forced_prewrite` 统计预写完成到开始收集状态的等待。已提前完成的准备和进行到一半才发出请求的预写均不计入此项。保留原时限，不能用这项压力配置代替正常接管测试。

[67.5 ms 预写对照](../applications/autodrive/processes-page-lead.yaml)只把 72.5 ms 布局的预写提前 5 ms。`stream_boundary.py --sync-threshold-us 2000` 在有完整主组同步时间戳时输出 `intent_directory_after_ready`，逐次计算工作组 Ready 之后仍在进行的意图目录同步时长。备组接管新意图单独统计。见[对照结果](../review/STREAM_READY_SYNC.zh-CN.md)。

写入、同步、文件身份校验失败时停止发布。最后一步被打断时，完整镜像可能已可见。新持有者须在租约内补做文件同步，再校验同次启动、配置、版本、校验和、预告及原时限。离线检查不授予执行权。该策略不用于 GPU 日志。探针以 `seal_sync_us` 单列第二次同步，文件同步字段仅计第一次，比较时使用完整保存时长。

[分步预写实验](../applications/autodrive/processes-page-split.yaml)设置 `checkpoint_stage_us: 32500` 和 `checkpoint_reserve_us: 64500`。这两个时间都从本窗激活时刻起算。Master 规划线程先预写并同步下一窗匿名在途标记，再等到第二个时刻，预留并同步本窗匿名镜像。`checkpoint_reserve_bytes` 仍单独控制容量。

- `checkpoint_reserve_us` 省略或为 0 时两步连续执行。非零值须大于 `planner_delay_us` 和 `checkpoint_stage_us`，且小于 `window_us - handoff_advance_us`。只配置第二个时刻时，第一步在激活时刻及规划完成后开始。
- 提前排空会唤醒正在等待的规划线程。关闭可取消等待，已开始的同步仍须返回。两步之间不能发布，写入错误会封锁提交。在途标记、检查点与目录同步屏障均保留。无检查点的运行及工作进程不等这两个时刻。
- 非零配置计入恢复签名，修改后不能接续旧检查点。零值兼容原签名。宿主与调用方须一起重新编译。`CommitTrace.stage_reserving` 是第二步开始的单调时钟微秒数。两步之间的主动等待算入整个准备时段，单项文件同步耗时分别记录。

[窗内派发示例](../applications/autodrive/processes-interior.yaml)在 4 KiB 预留档加 `interior_poll_us: 100`。该值是窗内派发线程提前唤醒的下限，和自适应提前量取较大值。仅对受监督滚动执行中计划时刻严格晚于窗首的任务有效，不提前放行任务。默认 0，最大 1,000 微秒且须小于最短窗口。轮询遇到回执或监督检查时刻会返回，可能增加 CPU 争用。非零值参与检查点配置签名。

[按通道唤醒](../applications/autodrive/processes-receipt-focus.yaml)将 `interior_poll_us: 100` 限定到 `interior_poll_lanes: [chassis_io]`。可选列表必须非空，名称已分配且不重复，提前量必须为正。省略列表时仍适用于所有进程的窗内派发。列表按集合计入恢复签名，修改成员后须使用匹配的主备配置和检查点。

[单项预约](../applications/autodrive/processes-receipt-single.yaml)在车辆状态独立定时布局上，将 `interior_poll_us: 100` 限定到 IMU 所在通道，再设 `interior_poll_scope: single`。只有本进程中该时刻恰有一条计划命令，且处在窗内、通道匹配时，才设置这项提前量。即使其他同刻命令开始上限不同或稍后被取消，仍视为多项。范围只作用于额外提前量，不改变既有自适应等待和实际授权。省略或指定 `all` 保持原行为。`single` 要求正提前量并纳入恢复签名。调用方须重编译。

规划时按本进程排序后的同刻预约分组，只要其中有一条选中的通道，就在该时刻的第一次派发决策前应用提前量，保持其他时刻的原定时器策略。窗首不应用此项。不会提前执行、推迟监督或额外唤醒工作线程。`OpeningHandoff::interior_floor_us` 记录本次决策选中的下限，实际唤醒还受自适应策略和中断影响。更新公共结构后须重新编译调用方。

[提前同步](../applications/autodrive/processes-page-sync.yaml)和[预建加提前同步](../applications/autodrive/processes-page-early-sync.yaml)设置 `standby_directory_sync: on_commit`，默认 `on_promotion`。可用于交替双热备或带独立提交提示的直接热备。主组提交检查点后向当前备组发送一次通知，不等待回复。备组核对通道对端和完整 RunId，固定镜像的 `O_PATH` 描述符并同步目录。未收到通知仍走锁内同步，重复通知和错误版本会拒绝接管。原等待时限不重新起算。

预告和提交通知都不能授权执行。确认主组退出并回收工作进程后，备组须取得租约，核验目录与锁。只有目录和所固定的单链接镜像均未变化且没有清理暂存文件时，才复用已完成的同步。镜像变更或清理暂存文件后重新同步，目录或锁被替换、同步失败均拒绝接管。随后仍需读取并验证镜像，完成对账和恢复，在原定时限内持久化执行意图。非默认策略计入签名，变更公共结构须重编译。

[单备组磁盘配置](../applications/autodrive/processes-low-latency-disk.yaml)供首窗直接接管使用。主备监督端分别把专用 `ipc::Channel` 的两端借给 `StreamHooks.commit_notices`，保持到部署返回。主端配置 `offer`，备端提供 `StreamStandby.primary` 和 `await_release`。首窗探针共用一次预览的通道，读取预览之后只允许一个提交提示。连续跟随协议保持原样。未接入通道的调用者保持锁内同步。

备组在 Ready 后按原接管边界和进度时限等待提示。即使提示无效或预同步失败，也会调用释放回调清理旧组。释放后检查队列中有无多余数据。旧组尚存、目录或锁被替换、对账失败、意图未落盘或已过原激活时刻都不能授权。只有取得独占锁、未清理 pending 且目录和已固定镜像的身份与变更时间仍符合要求才复用同步。否则在锁内重新同步或拒绝。提示不会改变时钟、恢复点或执行权限。

`TakeoverTrace.prepared` 记录提示等待前的就绪时刻。直接接管的提前同步不得晚于父进程使用 `wait4` 确认旧主退出。双备组仍以收到失联通知为上限。

`TakeoverTrace.presync_begin` 与 `presync_end` 记录提前同步的单调时钟微秒值。`reused_directory_sync` 表示实际复用。复用时锁内 `sync_us` 为 0。报告的 `presync` 与退出阶段重叠，单列展示。

`TakeoverTrace` 增加单个屏障的时间戳，调用方须重编。热备探针的 `presync_split_us` 按持久化时刻记录镜像结束和目录开始，未执行镜像屏障时前者为 −1。`load_image_us` 按锁内目录同步结束记录重新同步镜像的起止，仅在实际同步并成功加载封装时出现。锁内镜像耗时已包含在 `load_us`。历史记录没有分段时仍可统计总耗时，不能补出单项数据。

`--audit-parent` 下的 `exit_before_wait_other_us` 是进入等待之前的观测区间扣除与预同步重叠部分的剩余时间，可能包含排队、通知和采样。对每次退出分别核对进入等待、首次观察和回收三个区间，见[分段对照](ACCEPTANCE.zh-CN.md#备组屏障与退出分段)。

有预同步和等待采样时，`exit_before_presync_us` 从退出起点至同步开始，`exit_presync_to_wait_us` 从同步结束至父进程开始观测。另开启父进程采样时，`exit_wait_setup_us` 为开始观测至实际进入等待的部分。以上均裁去早于退出起点的时间，不能再加上已含它们的 `exit_to_wait_us`。等待开始前未采样的排队不能从这几项单独推断。

[封存页提前同步](../applications/autodrive/processes-disk-presync.yaml)在逐窗执行线程配置上加 `standby_image_sync: on_commit`。默认 `on_promotion`。开启时必须同时选 `standby_directory_sync: on_commit`、`checkpoint_io: sealed_4k` 和 4,096 字节预留。该策略计入恢复签名。原主组的正文和封存字节仍分别同步，每次激活仍替换新文件。此优化依赖已提交页不再原地改写和独占的受信目录。

备组收到有效提示后，固定镜像并以只读方式打开同一单链接文件。若为完整单页，先执行 `fdatasync`，再同步目录。此时不读取内容。原 `presync_begin` 至 `presync_end` 覆盖两次同步，`reused_directory_sync` 只说明目录屏障是否复用。取得租约后重新按名称打开镜像，核对设备、inode、大小和变更时间。只有目录检查也通过的同一页可以一次性复用提前完成的数据屏障。未收到提示、镜像变化、长度不符或清理过 pending 时，回到锁内同步或拒绝接管。冷恢复始终执行原同步。同步错误不能放行，启动标识、校验和、恢复点、操作员对账、算子恢复与新意图持久化检查保持不变。

[紧凑预留示例](../applications/autodrive/processes-compact.yaml)设置 `checkpoint_reserve_bytes: 8192`。这是包含 58 字节封装的预留文件总长度。省略或 0 保留旧行为，预留 16,384 字节正文。非零范围 59 至 8,388,666，计入部署签名。支持匿名文件且正文短于预留时，默认长度仍用 v2，其他长度用 v3，普通与需对账的检查点分别编码。恢复前校验长度与零填充。无匿名文件、没有预留或记录达到或超过预留时按 v1 写实际长度，正文上限仍为 8 MiB。检查点和后续在途标记的持久化顺序不变。旧版不识别 v3，切换配置或二进制前应排空，保留可匹配的配置和程序。两个预留选项均为试验参数。

[单页直接写入](../applications/autodrive/processes-direct.yaml)与[同长度缓冲写入](../applications/autodrive/processes-page.yaml)均设置 `checkpoint_reserve_bytes: 4096`。前者显式指定 `checkpoint_io: direct_4k`。默认 `buffered`。直接写入仅用于流检查点已预留的 4,096 字节匿名文件。预留不匹配在部署前拒绝，非默认值纳入恢复签名。

Linux 上向内核请求 `O_TMPFILE | O_DIRECT`，预写零页和最后的完整镜像都用 4,096 字节对齐的缓冲。文件系统是否真正绕过缓存须在目标机验证。预留或写入失败则停止，短写不拼接重试。预写文件仍需同步，改写后仍须完成 `fdatasync`、链接、关闭、替换和目录同步。正文超过 4,038 字节时关闭未发布的匿名文件，在独立的 pending 文件中以原 v1 缓冲路径写完整内容并同步。没有预留的最终窗和在途标记沿用普通路径。该选项只改变检查点写入，不能把直接写入请求视为掉电验证。

Master 始终生成和校验全部执行计划。各工作进程独立计算整个图的预约和跨窗输入历史，只为自己生成后继窗的可执行计划，逐项比对起止时间、序号和端到端期限。进程与通道归属有变时停止执行。共享池仍在启动时按完整保留期预留。

独立校验器按时间顺序重算来源，并将结果按全图原槽位编号交给分区器。远端输入采用对应槽位的标称完成时刻和来源，跨窗历史保留上窗原输出。实际接收仍须验证发布与输入年龄。

### 热备接收恢复包的 CPU 范围

[实验配置](../applications/autodrive/processes-disk-chassis-spread.yaml)在 Processes 中设置 `restore_wait_cpus: {capture: 16, perception: 17, driving: 18}`。每项是进程名和单个逻辑 CPU。省略的进程保留原调度范围。不预留 CPU，也不改变常驻执行线程、规划线程或 Master 的范围。调度器已有显式调度配置或已有分区时拒绝叠加该选项。仅收窄 Master 范围的 `master_only` 或 `master_with_planner` 可以使用。

启动前按进程名和启动器可用 CPU 校验。热备调度器在 Ready 后保存自己的范围，收窄到指定 CPU 并读回核实。收到恢复包后先还原并核对原范围，再校验运行身份、恢复算子和确认。无法设置或恢复时不得确认，通道异常也要还原。配置参与恢复签名。更改公共结构后须重新编译。共享主机上某个 CPU 被占用时该策略可能增加延迟，默认关闭。

### 备组同步顺序

[并行同步配置](../applications/autodrive/processes-disk-chassis-parallel.yaml)使用 `standby_sync_order: parallel`，需要 `standby_image_sync: on_commit`、`standby_directory_sync: on_commit` 和 `sealed_4k`。默认为 `serial`，仅非默认值加入恢复签名。公共结构变更后须重编。同步顺序只适用于已认证的完整提交提示。主组提交时的正文、封存、替换与目录屏障顺序不变。

备组在子进程全部创建后准备规划线程。逐窗回收时首个规划线程也会提前到 Ready 前启动。完成提交提示校验并固定同一镜像后，空闲规划线程同步目录，备组主线程同步镜像。此时主组已完成封存，备组不写入任何内容。两项都要返回，任一错误均拒绝接管。缺少提示仍在租约内完成同步。非整页镜像只提前同步目录。提升时的旧组退出、租约、路径和文件身份、变更时间、对账及启动时限检查不变。

并行探针保存两项同步各自的起止时刻，按提交时刻计算偏移。分析时允许任一项先完成。整体为两个耗时之和减去 `presync_concurrent_us` 再加上 `presync_gap_us`。计算与旧主退出重叠的区间时也要先取交集去重。运行时不保证两项一定重叠。

### 同步期间回收旧组

[直接热备实验](../applications/autodrive/processes-disk-chassis-release.yaml)使用 `standby_sync_order: during_release`，要求 `standby_directory_sync: on_commit`。只有在直接通道收到正确对端、正确版本的提交提示且仍有时间时，主线程才会将预同步交给已有的备组规划线程，随后立即调用 `await_release`。规划线程依次完成配置要求的镜像同步和目录同步。没有提交提示则按原路径在独占租约内同步。轮换备组仍按原顺序工作。该设置计入恢复签名。

回收回调不可修改检查点。两条路径都结束后才发布同步时间戳，回调拒绝或同步失败都禁止提升。若回调抛出异常，退出时先停止并等待规划线程，再释放文件和采样存储。成功也要拒绝多余消息、重查时限、取得独占、验证文件身份和内容、完成对账与逐域恢复，最后持久化新意图才可激活。

`presync_job` 记录相对提交时刻的入队和会合时间。入队必须早于或等于进入回收等待，会合不得早于整组清空或预同步结束。按旧主、工作组、回收后分开统计实际同步区间。最后一次回收至预同步完成的正差记作 `group_to_barriers_us`，包含可能的排队，不能再加到 `release_gap_us` 中。比较 `exit_to_release_us` 时用旧主退出、工作组回收、回收至提升检查的间隔之和，仅统计到达该检查的记录。

### 提前换窗

[提前换窗示例](../applications/autodrive/processes-advance.yaml)在 Processes 的 spec 中设 `handoff_advance_us: 5000`。默认 0。此项只改变 stream 的内部分段。设部署窗长为 W，提前量为 A，须满足 0 ≤ A < W。第 k 个内部边界取 kW − A。首窗从 0 开始，有限运行 N 窗仍在 NW 结束，单窗保持原长。中间窗口仍为 W。JSON 的 `begin_us`、`end_us` 给出实际逻辑区间，不能再用窗口序号乘 W 推算起点。任务按原时钟、原相位和原时限运行，不平移传感器时间戳。临近边界出现过载时仍然记录超时和拒绝。

- 示例把首次交接从 100 毫秒移到 95 毫秒。下一次 GNSS、相机、雷达和车辆状态仍在 100 毫秒释放。第 95 毫秒的 IMU 可能受交接影响，须同时检查每个传感器和控制端的启动覆盖率。
- 最短窗口 W − A 内须包含所有节点的首次释放和所有规划偏移。若预约跨过排空边界，则拒绝该窗。规划只看当前和后继窗，不保证更远处的任意周期组合都能切分。
- 只有末窗可延长至 W + A，右端点 kW 不计入。设 g = gcd(W, P)，相位为 φ，最后一拍距 kW − 1 至少 d = g − 1 − (φ mod g) 微秒。当前窗槽数取 ⌈W/P⌉ 和 ⌈(W + A − d)/P⌉ 的较大值。另加原有历史配额，容量不足仍在启动前拒绝。
- 持续模式停止在实际完成的窗口边界。启用检查点后，恢复沿用原始起点和窗口序号，可从提前的内部边界或已对齐的有限终点继续。改变提前量时拒绝继承。若需恢复，应单独验证排空、写盘和接管余量。

### 同刻派发顺序

[启动余量示例](../applications/autodrive/processes-start-limit.yaml)在 Processes 的 spec 下增加 `stream_order: start_limit`。只用于 stream。默认 `task_id`。当同一进程的多个独立通道同时到期时，`start_limit` 先交接最早禁止启动的任务，禁入时刻相同默认按实例 ID 排序。禁入时刻为 `finish - min_execution_us + 1`。例如同刻到期且最小执行时间相同，500 微秒预算的任务先于 1,000 微秒预算的任务派发。实现不依赖任务名或业务类型。

可在 `stream_order: start_limit` 下另设 `stream_tiebreak_lanes: [gnss_io, chassis_io]`。列表必须非空，通道已分配且不重复。仅在预约起点和禁入时刻都相同的通道间按列表顺序派发，未列出的通道在其后按实例 ID 排列。不同进程之间仍独立派发。顺序属于检查点配置。

[交接间隔对照](../applications/autodrive/processes-gap.yaml)将内部交接点从 100 ms 提前到 97 ms，给后续 100 ms 整点预留 3 ms，原释放时刻和有限运行终点不变。后续 Master 规划相对新起点延迟 5.5 ms，仍在整点后 2.5 ms 开始，工作进程继续错开 10 ms。[传感器试验](../applications/autodrive/processes-sensors.yaml)另加上述两项派发配置。进程启动、检查点与备组还需分别验证。

[联合唤醒示例](../applications/autodrive/processes-pair.yaml)在同一进程的两个源通道间配置 `stream_wake_pair: [chassis_io, imu_io]`。省略时保持独立通知。必须是两个不同的已分配通道，所有任务均为无输入源任务，不允许组合工作线程主动轮询。此配置参与恢复签名。只在滚动进程内生效，不修改派发次序。

[双邮箱示例](../applications/autodrive/processes-receipt-deferred.yaml)在已有 `stream_wake_pair` 的基础上指定 `stream_wake_pair_mode: deferred`。省略模式或写 `shared` 使用[共享通知](../applications/autodrive/processes-receipt-shared.yaml)。模式须与合法的源通道对一起配置。两种模式都只推迟同一时刻、开始上限相同、顺序相邻的两项之间的通知，不改变调度顺序、监督检查、准入、执行预算或发布权限。两条通道不能同时使用优先源的锁外或定时唤醒。

[双定时示例](../applications/autodrive/processes-receipt-dual.yaml)可将 `stream_wake_pair_mode` 设为 `timer`。两个源通道各用自己的邮箱，按同一单调时钟阻塞到预约时刻。仅对窗内同一预约、同一开始上限且实际派发顺序相邻的两条命令生效。每条都需通过监督并得到单独授权。仅当邮箱中仍登记着本条命令的到期等待时省去通知。窗首、单项、已撤销等待和等待其他命令时都正常通知。取消一项不影响另一项。可指定其中一条为回执优先源，该通道的 `stream_receipt_wake` 须为默认的 `locked`。不叠加提前唤醒或工作线程轮询。三种配对模式的恢复签名互不兼容。直接构造 `ProcessLayout` 时 `timed_pair` 和 `deferred_pair` 互斥，调用方须重编译。

`deferred` 为每个通道保留自己的邮箱、锁和条件变量。第二条授权写入后，按派发顺序逐一通知。第二条未获授权时仍唤醒第一条。接收者只凭锁内授权执行，可早于通知返回。模式变化导致原恢复签名不匹配，调用方须重编。派发采样中，只有两个独立授权都成功、第一条通知延到第二条派发之后的情况会在第一条的通知返回时刻后写入 `deferred`。离线校验同一窗口和域、相邻序号、同刻预约及两个通知的先后。保留各自的通知区间。

[发布优先级](../applications/autodrive/processes-receipt.yaml)可独立指定 `stream_receipt_lane: chassis_io`。必须是已分配且全部任务均为无输入源的通道。仅对监督下运行的滚动进程生效。调度器按原入队顺序收取回执，处理超时事件后，在同一批终态通知中把此通道的成功任务前移。只能越过与其计划开始时刻相同的连续成功记录。不会越过失败、取消或其它时刻，也不会等它凑齐一批。每条通知仍先发布该记录再发送进度。最终报告保持原顺序。

[多个进程各选一条优先源](../applications/autodrive/processes-disk-chassis-sources.yaml)可用 `stream_receipt_lanes: [chassis_io, imu_io]`，与 `stream_receipt_lane` 二选一。列表必须非空，通道不能重复，同一进程至多一条，均须为无输入源。每个进程只对自己的通道执行相同的通知、投递和等待策略，不会共享邮箱、授权或时钟预算。各进程的轮询会同时消耗 CPU。`stream_peer_timer_lane` 仍限一条，必须和其中一条优先源同进程且为另一条独立源。列表顺序不影响恢复签名，单项列表兼容相同的旧式单通道配置。通道集合改变须重新建立检查点，调用方需重编。

[锁外通知](../applications/autodrive/processes-receipt-unlock.yaml)可选 `stream_receipt_wake: unlocked`。省略或指定 `locked` 时保持原行为。启用时必须指定优先源，每条选中通道不能同时加入 `stream_wake_pair`。仅受监督的滚动调度器在完成该通道的授权和邮箱写入后，释放调度锁，发送独立通知并重新取锁。其他通道仍使用原通知顺序。该选项计入恢复签名。修改 `ProcessLayout` 与 `OpeningHandoff` 后需重编译调用方。

[定时唤醒](../applications/autodrive/processes-receipt-timer.yaml)可改用 `stream_receipt_wake: timer`。要求独立的优先源通道。启用自适应工作线程轮询时须设置 `window_release_only: true`。此时窗首仅做自适应等待，窗内才使用独立定时器，同刻源定时等待也遵循该边界。见[车辆状态配置](../applications/autodrive/processes-disk-chassis-timer.yaml)。工作线程使用本窗原始单调时钟，阻塞到窗内预约时刻。只有在派发器写入邮箱时，工作线程仍登记着同一命令的到期等待，才省去这次通知。窗首、等待已撤销、等待其他命令或工作线程尚未就绪时仍按原路径通知。计时器不授予执行许可，取消、停止和关闭不依赖计时器到期。三种策略的恢复签名互不兼容。

[提前唤醒实验](../applications/autodrive/processes-receipt-early.yaml)在 `timer` 下指定 `receipt_timer_lead_us: 80`。省略或零保持原定时方式，非零须在 1 至 1000 微秒之间且小于最短窗口。提前量只影响窗内独立优先源的定时提示，提示不早于本窗起点。分段长等待到达最后一段才应用提前量。未配置短等预算时，提示到期且邮箱尚无授权时，工作线程继续阻塞等待真实通知或后续提示，不轮询，也不对本次预约重复设定时器。该选项不改变调度器提前量。非零值参与恢复签名，调用方须重编译。

[定时到期后短等](../applications/autodrive/processes-receipt-grace.yaml)和[较长预算](../applications/autodrive/processes-receipt-grace-wide.yaml)分别设置 `receipt_timer_spin_us: 40` 和 `160`。允许 0 至 1000 微秒且须小于最短窗。默认 0 不轮询，正值要求独立的优先源、`stream_receipt_wake: timer`。可以同时配置提前量，两项之和不得超过 1000 微秒且必须小于最短窗。仅当窗内定时等待到期、前序已决定、邮箱仍为空，工作线程才暂时释放邮箱锁，检查决定序号至预约时间加预算或原启动上限，取较早者。提前唤醒不提前授权，也不移动轮询截止。预算包括定时唤醒开销。发生抢占时实际重取锁可能更晚。仍须持锁领取实际授权，过期不启动。开窗、未设置定时等待及已错过预约的命令不启动此轮询。非零配置进入恢复签名，调用方需重编。该实验可能增加 CPU 竞争。

`--audit-locks` 的 `limit` 为相对本窗的排他启动上限。零提前量或开启短等的定时源实际派发后另记 `timer_wait`（有提前量时前置 `timer_lead 微秒数`），依次为预算、设置等待、到期仍无授权、轮询截止、开始重取锁、重新持锁。时间均为相对本窗的微秒，未发生记 −1，窗前设置记 0。记录在工作线程排空后汇合。

全窗派发记录中，`notifying_us` 和 `notified_us` 同为 −3 表示已交接且由该预约的定时器唤醒。无通知计数器。开启队列阈值后，`stream_publication.py` 对跨域绑定的生产者按实例统计 `timer_wake`。已发布者的 `queue_during_signal` 只计入队至调度器重新持锁与实际通知的交集，`queue_signal_threshold` 统计交集达到阈值的次数。定时唤醒的交集为零。

工作线程仍在取得调度锁后记录完成时刻。调度器在通知中被抢占时，工作线程可能先投递回执，按 `handoff` 记入排队统计。排队增加可能与投递等待缩短同时出现，需联合检查预约至发布、迟交、未发布及下游缺输入。C++ 派发采样的 `unlocked_wake` 仅在实际走锁外通知时置位。

[回执轮询布局](../applications/autodrive/processes-receipt-poll.yaml)另设 `receipt_poll_us: 40`。范围为 0 至 1000 微秒且小于最短窗口，非零时须指定优先通道。只在该通道有未收回执且调度器即将等待时生效。以实际交接时刻为起点，到预算、下个预约、监督或计时检查中最早时刻结束。新回执和停止可打断轮询，重新持锁后重新监督。该项可能增加 CPU 开销。省略两个字段时保持原路径。两项均参与恢复身份。

[领取后轮询](../applications/autodrive/processes-receipt-claimed.yaml)增加 `receipt_poll_start: claimed`。要求指定优先通道且 `receipt_poll_us` 为正。工作线程按时领取命令才登记提示。派发器准备等待时只检查一次，只有提示属于当前命令且仍在原交接预算内时才允许轮询。没有提示时使用原有等待，后续回执仍会按原规则唤醒。登记提示本身不唤醒派发器，不触发任何授权。上限从交接时刻计算，不能从领取或中断后重新起算。省略或指定 `dispatch` 保留原策略。`claimed` 计入恢复签名。调用方需重编译。

[仅异 CPU 轮询](../applications/autodrive/processes-receipt-different.yaml)设置 `receipt_poll_start: different_cpu`。除满足领取条件外，还要在尝试时取得派发器的逻辑 CPU，并与工作线程领取该命令时的 CPU 不同。任一读数缺失或两者相同均使用普通等待。每次重试重新采集派发器 CPU，交接预算不重算。CPU 采样不固定线程，两次读数之间和轮询中均可能迁移。该策略计入恢复签名，使用头文件的程序需重新编译。

启用激活审计后，`@activation` 的 `receptions` 字段记录主进程受理 Register 和 Ready 时对应的可读批次。每次有事件的 poll 在本窗单独编号，同批不同域共用这次等待。单独记录从 poll 返回后至各消息完成收件箱校验的累计工作量，以及该域开始接收的时刻。两个阶段均采集线程 CPU 时间、切换计数和起止逻辑 CPU。取不到活动读数时保留缺测。多个域的工作区间有重叠，不能相加。

[激活分析](../benchmarks/stream_activation.py)按 `master` 分批返回。每条消息把接收延迟拆成成功 poll 前、poll 内、返回至本域开始接收、接收至主进程受理。Register 沿用工作进程返回和主进程开始监督的较晚时刻，最晚截到主进程受理。Ready 从发送读数起算。分段只覆盖该条消息等待，线程活动仍覆盖完整区间。poll 返回时刻不能证明内核实际就绪时刻。无该字段的旧批次仍可复核，同批不接受格式混用。

当 `window_release_only: true` 时，窗首只唤醒需要使用激活时钟的接收线程。若通道首个预约在窗口内部且没有独立定时器或同刻唤醒组，接收线程直接等授权。配合 `stream_start_on_dispatch` 时，可在预热后的窗口进一步延至首次授权才提交该接收任务。仍有独立回执定时器或同刻定时提示的通道必须先就绪，原有启动条件和拒绝语义保持不变。

可选 `stream_start_on_dispatch` 指定部署进程名列表。首次窗口和热备首次恢复保持原行为。后继窗中已预热、受监督、使用私有阻塞收件箱的 lane 在校验 Load 后、发 Ready 前解析常驻线程并备好接收任务。首次命令通过监督、时限、输入和资源检查且写入收件箱后，在实际通知处将接收任务交给线程。随后的命令仍走同一收件箱。已拒绝的预约不会消耗首次唤醒。关闭时若整窗未派发任何命令，撤销暂存的接收任务。已有命令仍必须排空。

列表须非空，进程名存在且唯一。不能在同一进程同时选择 `stream_notify_after_ready`。顺序不影响恢复签名，集合不同会拒绝恢复。定时等待、提前唤醒、共享条件变量的 lane 保留原通知路径。省略时不启用。压力对照可选择[两个域](../applications/autodrive/processes-receipt-dispatch-peers.yaml)或[全部域](../applications/autodrive/processes-receipt-dispatch-all.yaml)，磁盘恢复对应[两个域](../applications/autodrive/processes-page-dispatch-peers.yaml)与[全部域](../applications/autodrive/processes-page-dispatch-all.yaml)。

可选 `stream_notify_after_ready` 为非空、无重复的部署进程名列表。仅对已预热的受监督后继窗口生效。调度线程在鉴权 Load 后导入历史、将工作放入常驻线程队列、发送 Ready，然后按提交顺序通知线程，最后等待 Activate。只调整条件变量通知的时刻。虚假唤醒不能触发算子执行。首次启动和热备首次准备仍立即通知并等齐线程，异常退出时排空前补齐通知。列表按集合计入恢复签名，省略时保留原行为。

对照配置可[仅延后 driving 和 perception](../applications/autodrive/processes-receipt-notify-peers.yaml)，也可[延后三个域](../applications/autodrive/processes-receipt-notify-all.yaml)。磁盘接管对应[两个域](../applications/autodrive/processes-page-notify-peers.yaml)和[三个域](../applications/autodrive/processes-page-notify-all.yaml)。配置字段使用部署进程名，与图内节点无关。

可选 `process_cpus` 按进程设置子进程的初始允许集合。例如 `process_cpus: {capture: [16], driving: [17, 18]}` 同时用于有限运行、预备重启和滚动主备。名称来自 `processes`。未列出的进程继承启动集合。每个集合必须非空、无重复，且在启动集合内。派生前校验，子进程在创建算子和线程前再次校验、设置并回读。显式工作线程、调度线程、恢复等待和通道 CPU 必须落在对应集合内。若另设主进程 CPU，只支持 `stream_master_cpus` 配合 `master_only` 或 `master_with_planner`。线程可以在允许的多个 CPU 间迁移，配置不保证独占。变更集合需要新的恢复身份。

可选 `stream_master_cpus` 指定滚动部署主进程调度线程的逻辑 CPU 集合，例如 `[12, 14, 16, 18]`。和 `stream_master_cpu` 互斥。集合必须非空、无重复，完全属于启动线程允许集合，默认分开部署时还须至少留一个 CPU 给域调度线程。显式绑定的域调度线程不能与之冲突。进程与常驻工作线程先继承启动集合，随后主进程和指定的域调度线程分别缩小允许集合并回读，主进程退出部署前恢复原集合。不能据此认定 CPU 独占。省略两个字段时保持原行为。

可选 `stream_dispatcher_placement` 与 `stream_master_cpus` 一起使用。默认 `separate` 沿用上述排除策略。设为 `shared` 默认让主进程和所有域的调度线程使用同一个允许集合，可取完整启动集合。此时不能指定 `stream_separate_dispatchers`、单独的 `stream_master_cpu` 或 DAG 的显式 dispatcher CPU。主进程派生各域后、各域创建常驻线程和规划线程后才分别缩小自身集合并回读，失败时拒绝运行。主进程离开部署时恢复原集合，调用方需重编。共享集合和分开部署的恢复签名不同。共享单核会串行化控制握手，也会使长轮询或抢占影响全部域。该设置不提供算力预留，算子线程仍受自身配置约束，原 CPU 准入和计时检查不变。

设为 `stream_dispatcher_placement: master_only` 时只缩小 Master 调度线程的 CPU 范围，保留域调度线程原有的设置。仍要求非空的 `stream_master_cpus`，允许取完整启动集合。不能与共享或分离域名单、通道排除策略或 `stream_master_cpu` 混用。主备均须使用相同布局。工作进程先派生，常驻 Master 规划线程先创建，之后 Master 调度线程才设置和回读自己的集合。后续新建的 Master 规划线程继承当时的调度线程范围。逐窗重建工作线程时仍不允许另外指定域调度器调度参数。

[调度及规划线程共用集合](../applications/autodrive/processes-disk-chassis-planner.yaml)使用 `stream_dispatcher_placement: master_with_planner`。约束同 `master_only`，但在所有工作进程派生后、创建常驻 Master 规划线程前即应用并回读 `stream_master_cpus`，后者继承该集合。不会改变域调度器或工作线程的 CPU 集合，作用于主备双方。更改模式会改变恢复签名。调用方需重编。

在 `shared` 下可用 `stream_shared_dispatchers: [capture]` 指定共享主进程 CPU 集合的域调度线程。省略列表时所有域都共享。列表使用 `processes` 的进程名，必须非空、无重复且每项存在。其他域保留启动时继承的允许集合，仍可使用主进程所在 CPU。此选项不分配独占核，不改变算子线程、规划线程及其调度优先级。禁止与 `stream_separate_dispatchers` 混用。显式列表按排序后的进程名集合计入恢复签名，改选、删除或新增列表后都需要匹配的新预览与检查点。旧配置签名保持不变。

### 按通道避开共享调度核

可选 `stream_exclude_dispatcher_lanes` 只用于 `stream_dispatcher_placement: shared`。名单须非空、无重复，每条通道所属的域都必须采用共享调度核。示例见[压力布局](../applications/autodrive/processes-receipt-separate-sources.yaml)和[接管布局](../applications/autodrive/processes-page-separate-sources.yaml)。两者让主进程与采集调度线程使用 CPU 18，并从 IMU 和车辆状态工作线程的允许集合中去掉 CPU 18。示例按本机 CPU 编号编写，部署前应核对目标机允许集合。

可选 `stream_lane_cpus` 为滚动部署的指定工作通道设置允许的逻辑 CPU 集合。例如[车辆状态配置](../applications/autodrive/processes-disk-chassis-fixed.yaml)使用 `stream_lane_cpus: {chassis_io: [16, 17, 18, 19]}`。未列出的通道沿用原设置。集合非空、编号不重复、必须完全落在继承范围内，同一通道不得同时指定 Deployment 中的单核或 `stream_exclude_dispatcher_lanes`。不会改变调度优先级或保留独占 CPU。每次线程组启动均在分配任务前校验和回读，失败拒绝运行。通道和集合按排序后内容计入恢复签名。未配置时签名不变，公共头文件更新后调用方须重新编译。

启动时先应用原有线程配置，再缩小所选线程的允许集合并回读验证。已有的显式绑核与排除集合冲突、没有可用核或内核拒绝时，启动失败。省略名单时保持旧行为。选项不分配独占核，不更改优先级，不限制其他算子和规划线程。集合按通道名排序计入恢复签名，变更后须重新生成匹配的预览和检查点。新增结构字段后需重新编译调用方。

[位置复核工具](../benchmarks/stream_placement.py)读取两份匹配摘要的进程配置。若回执通道在排除名单中，锁审计中的每个 `receipt_poll` 都应显示派发 CPU 在共享集合内，领取 CPU 在启动集合内且在共享集合外。未知或越界采样拒绝通过复核。`checked_separated_grants` 按布局侧报告实际检查的授权数量，未采样时不能证明线程分离。其他工作线程没有该采样，仍须验证启动回读。

普通调度 CPU 12–19 上的共享集合对照有[回执单核](../applications/autodrive/processes-receipt-shared-one.yaml)、[回执四核](../applications/autodrive/processes-receipt-shared-four.yaml)、[磁盘单核](../applications/autodrive/processes-page-shared-one.yaml)、[磁盘四核](../applications/autodrive/processes-page-shared-four.yaml)。前者选 CPU 18，后者选 12、14、16、18。半载竞争进程占用 12–15，两个布局面临的竞争不同，必须单列满载结果。

只让采集域与主进程共享 CPU 18 的配置见[回执](../applications/autodrive/processes-receipt-shared-capture.yaml)与[磁盘](../applications/autodrive/processes-page-shared-capture.yaml)。同时选择采集、感知的配置见[回执双域](../applications/autodrive/processes-receipt-shared-sensors.yaml)与[磁盘双域](../applications/autodrive/processes-page-shared-sensors.yaml)。两者的驾驶域均保留 CPU 12–19。

对启用工作进程和主进程运行队列审计的原始压力批次，离线执行 `python3 -B benchmarks/stream_placement.py 批次目录 进程A.yaml 进程B.yaml --slow-us 1000`。需 PyYAML。工具核对两侧文件哈希与原始回执，按进程名排序匹配域，核验每个窗口的主进程和调度线程 CPU 端点。未知 CPU 或越出允许集合都会拒绝。读数含同一批次共享的 poll 端点，统计 poll 次数和排队时按批次去重。端点不同才能观察到迁移，相同不能排除中途移动。

后继窗口的 `load_poll` 分组按清单核对实际预算。`disabled` 未启用，`expired` 在首次决策时已经到期，`fallback` 先非阻塞再回退，`nonblocking` 没有记录回退。旧格式不推测路径，批次内混用格式或指定了进程名单却没有决策记录均拒绝。`entry`、`register`、`sending`、`received` 分别对应工作进程开始等待、主进程收到 Register、开始发 Load、工作进程收到 Load。`*_expired` 统计时刻达到或超过预算终点的次数，各项有重叠。`slow` 按工作进程总等待判定，`queued` 是其中运行队列增量达到同一阈值的样本。`slow_delivery` 只看发送和等待均开始之后的区间。

`stream_placement.py` 的 `register` 分组按实际 poll 批号统计。每窗首条登记所在批次的所有登记归入 `initial`，其后批次归入 `later`。`slow_first` 统计进入监督至首次受理达到阈值的窗口，`slow_spread` 统计首末受理间隔达到阈值的窗口。消息维度的 `slow` 从工作进程发送返回算至 Master 受理，`accepted_before_return` 表示 Master 先受理。慢登记中 `slow_poll_overlap` 表示同一 poll 与该等待重叠至少一个阈值，`queued` 表示 poll 采样区间内的排队增量也达到阈值。共享批次按登记分别计数，不加总其排队时间。非阻塞或缺少计数时保留未知。

`successors[].prepare` 逐进程统计后继窗。以 Master 发 Prepare 前和工作进程等待前两次采样的较晚者作为最早可能收发时刻。相对配置轮询区间分为提前、区间内和已过期，未启用的域单列 `blocking`。区间内不能证明线程实际正在轮询。相对后继窗逻辑起点，`sending_us` 为有符号的发送偏移，`worker_lag_us` 为发送时工作进程尚未进入等待的时长，`delivery_us` 从两端均已进入算至收到命令，包括调用、排队与抢占。三个值之和等于接收偏移。各列 P50、P99 使用最近秩，`at_least` 计入达到 `--slow-us` 的样本。

`successors` 只统计后继窗，按竞争数和部署侧汇总。登记期的 CPU 数覆盖每域发 Register 的首尾及主进程受理登记时的采样。各域本地等 Load 期间分别计算等待主进程受理登记、受理至开始发 Load、发送开始至本地收到三段墙钟，只计落入本地等待区间的部分。P99 分段独立计算。慢交付和整段等待的队列增量分别与同一阈值比较，不累加到墙钟。

`stream_separate_dispatchers` 只能配合 `stream_master_cpus` 使用，列出需要从调度线程中排除该集合的进程名。省略时对所有进程生效，指定时必须非空、进程存在且各出现一次。两个集合排序后计入恢复签名。调用方需重编。[只分开 driving](../applications/autodrive/processes-receipt-split-driving.yaml)和[分开全部调度线程](../applications/autodrive/processes-receipt-split-all.yaml)用于普通用户 CPU 12–19 对照，接管配置分别为[按域](../applications/autodrive/processes-page-split-driving.yaml)与[全部](../applications/autodrive/processes-page-split-all.yaml)。不改变调度优先级、Load/Ready 鉴权或时限。

[分开主进程和域调度线程](../applications/autodrive/processes-receipt-separate.yaml)的 `stream_master_cpu` 是可选 Linux 逻辑 CPU 编号，0 有效，省略时不作调整。仅滚动部署启用，显式值计入恢复签名。配置必须小于 CPU_SETSIZE，不能与域 dispatcher 显式绑定同一 CPU。启动线程的允许集合必须包含目标和至少另一个 CPU。先派生工作进程，再把主进程调用线程限制在目标 CPU 上。各域启动常驻工作线程之后，从本域调度线程允许集合中排除该 CPU。双方按线程回读核对，失败则中止。返回前恢复并核对调用线程的原集合，包括观察者失败路径。

该选项不独占 CPU。已有算子线程保留原调度设置，之后创建的规划线程继承各自创建者的集合。主进程回调也在收窄后的集合内执行。示例只在允许 CPU 12–19 的普通调度试验中选择 19，不更改宿主机设置、工作负载或调度策略。回退时去掉字段并为不同签名使用独立的恢复状态。

[优先准备 driving](../applications/autodrive/processes-receipt-driving-first.yaml) 和[优先准备 perception](../applications/autodrive/processes-receipt-perception-first.yaml) 用 `stream_prepare_order` 指定后继窗的准备顺序。例如 `[driving, capture, perception]`。省略时保持原域顺序。指定时须列出全部进程且各一次，禁止空列表、重复与未知名称。只在同次连续部署第二窗及之后生效，首次启动和恢复首窗仍按域号。域号、凭据、规划偏移、全部 Ready 屏障、原时钟和逐域 Activate 不变。配置计入恢复签名，调用方需重编。

激活采样在后继窗 `workers` 记录后输出 `prepare_order` 及实际发送域号序列。按该序列检查发送时间单调性，允许同一微秒内发送。未带序列的旧记录仍按域号校验。后继窗之间不得增删或修改顺序。

对同时有 `--audit-activation` 和 `--audit-waits` 的批次运行 `stream_activation.py DIRECTORY gnss 500 --consumer control`。每个后继窗取目标节点的首个预约，`dispatch` 对齐该域的激活受理、开窗、最后一次等待、监督、派发和领取。`margin_us` 由预约加查询阈值减去各时点得到，恰好为零视为越界。`start_limit_us` 另列有记录的实际排他上限。等待返回已包含调度锁重取，不能据此将延迟全部归因于定时器。没有等待或没有派发不填零时延。

当查询上限在等齐 Ready 的阶段耗尽，带主进程消息采样的 `stream_activation.py` 在 `outstanding` 中列出此时所有尚未受理 Ready 的域。恰好在上限受理也列入。每一项的 `stage` 来自该域准备的串行时间线。若落在 Register 或 Ready 的接收段，同时记录主进程的 `batch` 和 `master_stage`。同一运行、同一窗内相同批次共享一次 poll。区间内可能有发送者和接收者的并发活动，不根据时间重叠判断因果。

激活审计的 `supervision` 将主进程从开始监督到等齐 Ready 的墙钟划为互不重叠的微秒区间。`between` 包含成功批次前的间隔、上批最后一次受理后的 Load 发送、空轮询和抢占。`blocking`、`nonblocking` 仅覆盖对应的成功等待。`handling` 从每批返回到本批最后一条有效消息受理。若上限在此过程中耗尽，记录首次触及上限的批次和阶段。等于上限即越界。独立核对各工作域的发送和接收时间，不能将其叠加到主进程墙钟。

使用 `python3 -B benchmarks/stream_impact.py 批次目录 消费节点 --start-limits` 复核缺输入，支持叠加 `--peer`。需要绑定、派发、等待和锁审计。仅跟随冻结时首个缺失端口，按运行和源实例计数。对记录 `missed_slot` 的源实例，`root_timings[].start_path` 用该域该窗的实际排他上限，沿激活、开窗、最后一次等待、监督、决策、派发和领取查找首个余量不大于零的观测点。被拒绝的派发不补造领取时间。缺少上限或没有对应越界点时拒绝本项分析。

开启工作进程排队审计时，`stream_activation.py` 为在 Ready 屏障期间越界的每个未就绪域增加 `outstanding[].peer`。按原启动上限分别查工作线程和主进程最后到达的阶段。工作线程可能还在发 Register，或已等待 Load 而主进程尚未受理 Register。主进程侧的 `registration`、`load_setup`、`ready` 分别截止到登记受理、开始发送 Load 和受理 Ready。恰好等于上限计入该段。另列 Register 返回、Load 发送和接收的有符号余量。若界点在工作线程发送登记或接收 Load 期间，附上整个调用的排队增量和首尾 CPU。原有 `stage` 仍采用按交接顺序裁剪重叠的口径，两个线程各自的区间不可相加。

对已经采样的压力批次执行 `python3 benchmarks/stream_activation.py <批次目录> gnss 500 --slow-worker-us 1000`，节点门限应取实际配置。`worker_groups` 按部署侧、竞争数和域列出所选后继窗中 Register 发送、Load 等待的 P99、最大耗时和达到指定微秒数的次数。若有 `ready_work`，还统计准备的外层墙钟和 Ready 从发送时戳到返回的耗时。`--worker` 另列该域从 Load 返回到 Activate 返回的 13 个连续区间，`return_after_receive_us` 为发送返回减主进程受理，负值代表提前返回。慢样本另计排队增量达到同一时长、CPU 端点变化与未知读数。发送阶段还统计三次 CPU 读数相同以及返回晚于主进程开始发 Load 的次数。需启用 `--audit-worker-queue`，统计不改变运行时限。

启用 `--audit-worker-queue` 时，`ready_work` 记录收到 Load 之后的准备和发送 Ready 两段线程采样。每个域先输出编号、准备和发送排队纳秒、导入开始与结束、提交工作线程任务的开始与结束、Ready 发送返回、开始等待 Activate，再给出两段操作的墙钟起止、CPU 端点和线程活动。时刻为相对逻辑原点的微秒数。冷启动提交后可能还须等待工作线程就绪。兼容无此段的旧批次，同次运行禁止中途改变采样。

同一审计还在 `activate_wait` 依次记录域编号、首次派发前暂存的接收任务数、未启动就撤销的任务数、Activate 接收返回时刻、延后通知和等待 Activate 的运行队列增量，再列出两段操作的时刻、CPU 端点及线程活动。冷启动两项计数必须为零。通知采样包围 Ready 之后的通知检查，即使没有待通知线程也有采样成本。首次派发的实际唤醒留在命令交接采样内。接收返回时刻在外层采样结束之前，原有激活时刻与许可检查不提前。

离线执行 `python3 -B benchmarks/stream_first_dispatch.py 批次目录 部署A.yaml 部署B.yaml` 需要 PyYAML、派发与工作线程队列审计。脚本按原批次哈希读取两侧部署的 `spec.lanes`，重算原始日志汇总，并按派发顺序选取每个后继窗口各通道的首条成功许可。`lanes` 下的 P99 只统计这些命令从派发到领取的微秒数。未获许可通道也可能包含立即启动的接收线程，`ungranted` 是 `unused` 的上界。

`stream_activation.py` 在首个目标任务及 `--worker` 选定的域中输出 `activate_wait`。九个连续区间从 Ready 外层采样结束计至本地接纳。以主进程开始发 Activate 的时刻拆开等待发送和后续接收。若发送早于接收等待，前段为零。`wait_after_send_us` 为开始等待减开始发送，可为负。恰好用尽上限算越界，`through_ready` 表示到 Ready 外层结束时已经越界。启用 `--slow-worker-us` 后同时汇总通知、接收等待、暂存和未用数。通知统计采用外层采样时长，接收等待统计使用内部等待至返回。

工作进程排队审计用 `stream_pressure.py --audit-worker-queue`，同时开启激活采样。对应 `edge_process_receipts --stream-openings --activation --worker-queue` 和 `StreamHooks::audit_worker_queue`。与主进程采样同时使用时在探针中依次传 `--activation --master-queue --worker-queue`。工作进程派生后各自打开当前线程的计数器，每次发送 Register 和接收 Load 时单独取差值。不开启时没有这些文件读取。原进展期限、Load 提示和 Ready 屏障不变，采样开销计入原时限。

激活行的 `worker_queue` 按域列出域号、Register 和 Load 排队增量（纳秒）以及 Load 操作的起止时刻（微秒）、起止 CPU、线程 CPU 耗时（纳秒）和两类切换次数。不可用增量记为 -1，离线为 null。`stream_activation.py --worker N` 的 `worker.operations` 增加 Load 读数，`same_cpu` 仅比较 Register 发送前后与主进程受理时的三个 CPU 编号，不能排除中途迁移。`return_after_load_start_us` 为发送返回时戳减去主进程开始发送 Load 的时戳。正值说明主进程已经开始回复，发送线程才记录返回。

可选 `stream_pressure.py --audit-master-queue` 同时启用激活采样。对应 `edge_process_receipts --stream-openings --activation --master-queue` 或 `StreamHooks::audit_master_queue`。只在派生工作进程后由主线程打开一次 `/proc/thread-self/schedstat`，用固定缓冲区读取阻塞 poll 前后的线程排队计数。激活行 `master_queue` 按域记录域号、Register 和 Ready 所在批次的纳秒增量。无有效计数、计数回退或非阻塞调用记为 -1，离线还原为 null。采样失败不改变调度。调用方需重编。

`stream_activation.py` 在每个成功批次的 `wait.queue_ns` 中保留原始增量。计数器可能未启用或延迟更新，增量为零不能证明没有调度等待。同一批多条消息只计一次。线程 CPU、墙钟、运行队列和发送后重叠区间可能相交，不能相加，也不能据此确定唤醒发生的准确时刻。不从原时限扣除采样耗时。

[主进程等待 Register](../applications/autodrive/processes-receipt-register.yaml) 用 `stream_register_poll_us` 配置后继窗登记轮询，默认 0，最大 1000 微秒且小于最短窗口。收齐登记或用完预算立即恢复原等待策略。默认每窗在监督循环前读一次单调时钟，从该时刻起所有域共享一段预算，包含抢占、处理其他消息和发送 Load。非零值写入恢复签名。冷启动和接管首窗不启用。调用方需重编。

`stream_register_poll_start` 可取 `supervision`（默认）或 `first`（要求正的 `stream_register_poll_us`）。后者从 Master 受理首条有效 Register 的时刻起算，等待首批消息时仍阻塞。处理该批中所有域、发送 Load 和被抢占都占用同一预算，重复登记不重置。首批收齐或预算用尽后，不再轮询 Register。与最后一条有效登记触发的 Ready 预算互相独立。任何提示均不代替原有鉴权、进展期限和全域就绪检查。改动起点需核对恢复签名，原有配置保持兼容。使用新头文件需重编。

回执探针仅在第一条登记触发时为 `register_poll` 四个数字追加 `first`。核查起点、预算、非阻塞尝试数和在这些尝试中受理的登记数。首批不计入后两项，同一成功轮询可以接收多个域。

500 微秒主机对照使用回执[监督入口](../applications/autodrive/processes-receipt-register-supervision.yaml)与[首条登记](../applications/autodrive/processes-receipt-register-first.yaml)，磁盘[监督入口](../applications/autodrive/processes-page-register-supervision.yaml)与[首条登记](../applications/autodrive/processes-page-register-first.yaml)。均为实验布局，生产默认保持关闭。另有[首条登记起 50 微秒](../applications/autodrive/processes-receipt-register-brief.yaml)用于短轮询与阻塞等待对照。

[同时启用两段轮询](../applications/autodrive/processes-receipt-register-ready.yaml) 时，按 poll 入口分段。收齐登记之前，已完成登记的域也可能发来 Ready。即使一批同时收到最后一份 Register 和其他域的 Ready，该批也只计一次登记轮询。激活行 `register_poll` 依次输出相对起点、截止、尝试数、通过非阻塞调用取得的有效登记数。后一阶段 `ready_poll` 仅统计收齐登记后新发起的调用。进展期限、凭据、全部域 Ready 屏障与逐域授权不变。磁盘接管对照使用[仅登记](../applications/autodrive/processes-page-register.yaml)与[登记加就绪](../applications/autodrive/processes-page-register-ready.yaml)。

[主进程等齐 Ready](../applications/autodrive/processes-receipt-ready.yaml)可配置 `stream_ready_poll_us`，默认 0，最大 1000 微秒且小于最短窗口。非零时纳入恢复签名。仅在本次连续部署的第二窗及以后启用，冷启动和接管首窗均不启用。在主进程收到全部已鉴权的 Register 并成功发送最后一份 Load 后，利用原监督循环短暂进行零超时 poll。全部域共用一次预算，从最后一次受理 Register 的时戳起算，包括发送、抢占、重试和处理其他域的开销。每次检查仍按原进展期限，预算耗尽即恢复阻塞等待。必须收到每个域的有效 Ready 才允许激活。重复登记不能重置预算，故障和迟到仍按原规则处理。

[等工作进程收到 Load 再轮询](../applications/autodrive/processes-receipt-loaded.yaml)设置 `stream_ready_poll_start: loaded`，需要正的 `stream_ready_poll_us`、可无锁操作的 64 位原子量，模式计入恢复签名。省略时取 `registered`，保留收齐 Register 后的原行为。新模式为每次部署按域建立单独的共享槽。工作进程核对 Load 后写入当前版本号，主进程只在所有域观察到同一当前版本时才可进入短轮询。检查点恢复重新分配，槽内提示不能代替鉴权、续期或激活。旧版本或缺少读数时沿用原阻塞等待。写入提示不会唤醒主进程，下一次监督循环才复查。所有等待仍计入自最后一次受理 Register 起算的原预算。

启用激活审计时，`ready_poll` 的 `loaded` 后记录首次选择非阻塞等待的时刻，未进入则记为 `-`。每次尝试前都核对原时限。复核时首次尝试不能早于任何域记录的 Load 接收，也不能达到轮询截止时刻。[分开调度线程对照](../applications/autodrive/processes-receipt-separate-loaded.yaml)还会限制主进程调用线程在 CPU 19 上执行。

`ready_poll` 报告零超时检查次数和经这些检查收到的有效 Ready 条数。一次检查可以收到多个域的消息。检查本身可能被抢占，返回时可能已超出轮询预算，不能据此判定在时限内收到。轮询只改变等待方式，不修改预约、租约和故障时限。[分开主进程时的对照配置](../applications/autodrive/processes-receipt-separate-ready.yaml)还要求在允许集合内有 CPU 19。

[主进程等最后一个 Stopped](../applications/autodrive/processes-receipt-stop.yaml)的 `stream_stop_poll_us` 默认 0，非零时计入恢复签名，最大 1000 微秒且小于最短窗。仅滚动还有后继窗时启用。主进程收到已鉴权的 Drained 时，若其他域都已确认 Stopped，则发出 Stop 后短暂以零等待时间检查原监督通道。预算从该次 Drained 的接收读数起算，含发送、抢占和重试，不能重启。沿用进展期限、许可检查、凭据和回执校验。到期回到阻塞等待。计时或通道故障仍封锁部署，未确认全部 Stopped 不得换窗或保存。探针有限末窗不启用。观察者主动叫停时，上一窗可能已进入该等待。

可在 `RuntimeReport::stop_poll` 检查域号（未触发为 0）、绝对截止时刻、非阻塞尝试次数和是否在这种尝试中收到有效确认。开窗审计的 `workers` 后可追加 `stop_poll DOMAIN UNTIL ATTEMPTS RECEIVED`，时刻仍相对首次激活。命中标志不等于校验在轮询预算内完成。没有命中也不影响 Stopped 原始判定。分析时用当前工作进程的上一窗记录配对，`served_after_stopped_us` 为上次本地调用返回减去主进程看到 Stopped 的时刻，可为负值。更新头文件后需重新编译。

滚动工作进程收到前窗还有后继的命令后，可在本窗完成、原有检查点应答结束后，用 `stream_prepare_poll_us` 等待下一条 Prepare。默认 0。正值至多 1000 微秒，须小于最短窗口。可选 `stream_prepare_poll_processes` 列出非空、无重复的已声明进程名，省略表示全部。可选 `stream_prepare_lead_us` 为非负提前量，默认 0，也须小于最短窗口。有名单或正提前量时必须启用轮询。所有启用参数计入恢复签名，省略配置与原来兼容。使用新头文件需要重新编译。

100 毫秒主机测试使用[仅驾驶](../applications/autodrive/processes-receipt-prepare-drive.yaml)、[驾驶和采集](../applications/autodrive/processes-receipt-prepare-pair.yaml)和[双域并额外启用 Load 轮询](../applications/autodrive/processes-receipt-prepare-load.yaml)。前两者都在后继窗起点开启最长 1000 微秒的 Prepare 接收轮询，第三者另给各域从 Register 开始算的 200 微秒 Load 轮询。磁盘接管中的[仅驾驶](../applications/autodrive/processes-page-prepare-drive.yaml)和[驾驶和采集](../applications/autodrive/processes-page-prepare-pair.yaml)在后继窗前 1800 到前 800 微秒之间尝试接收。独立构建测试探针需要显式指定 `cmake --build build --target edge_process_receipts test_stream_takeover`。

以原激活原点加后继窗逻辑起点减提前量为左端，轮询区间左闭右开。区间前阻塞到消息、左端或原超时期限。区间内在同一通道非阻塞接收。晚进入、被抢占和中断重试均不补时，区间结束后仅在原超时期限内阻塞。首窗、恢复首窗以及已预告为末窗的执行结束后不启用此策略。提前到达的停止或准备消息仍需核验凭据和内容。此策略不会提前发送 Prepare，也不改变启动时限、规划偏移、持久化次序或后续激活许可。轮询会增加 CPU 竞争，需在目标负载下验证。

[后续窗等待 Load](../applications/autodrive/processes-receipt-load.yaml)的 `stream_load_poll_us` 默认 0。正值不超过 1000 微秒且小于最短窗，计入恢复签名。仅已准备的滚动工作进程在后续窗发 Register 起，在同一预算内尝试非阻塞接收。发送、重试和被抢占的时间均占预算。到期后按原握手剩余时间阻塞等候。首窗、恢复首窗和非滚动执行不轮询。两种接收走相同凭据、序列、卷和消息类型校验。增加轮询可能挤占 Master，未通过负载对照前保持关闭。使用新头文件需重新编译。

使用 `stream_load_poll_processes` 限制后继 Load 轮询的进程。必须同时配置正的 `stream_load_poll_us`。名单不能为空，不允许重复或未知进程，和 Prepare 的轮询名单独立。省略时保留原行为及恢复签名。显式选择的进程名参与恢复签名，替换或移除名单需重新核对检查点和热备预览。更换头文件后须重新编译。

100 毫秒 CPU Mock 回执对照使用[驾驶](../applications/autodrive/processes-receipt-load-drive.yaml)、[感知](../applications/autodrive/processes-receipt-load-perception.yaml)或[驾驶和感知](../applications/autodrive/processes-receipt-load-both.yaml)。磁盘接管对照使用[驾驶](../applications/autodrive/processes-page-load-drive.yaml)或[感知](../applications/autodrive/processes-page-load-perception.yaml)。选中域的预算均为 200 微秒，不启用 Prepare 轮询。

启用 `--activation --worker-queue` 的回执探针在每个域记录 `load_poll`。字段依次为域号、实际预算、首次选择非阻塞接收的时刻、首次因预算已用尽而选择常规等待的时刻。时刻相对运行原点，缺少时用 `-`。首窗和未启用的域预算为零，没有这两个时刻。非阻塞选择必须早于 Register 读钟加预算，回退可以等于截止时刻。若进入等待时预算已经用尽，仅记录回退。两列都来自原接收循环的决策点，无法据此断定系统调用在该时刻完成。重试和抢占均不重置预算。旧批次可以整批不含这一扩展。

[派发器等待前短轮询](../applications/autodrive/processes-receipt-park.yaml)设置 `receipt_park_spin_us: 8`。默认 0，最大 1000 微秒且必须小于最短窗。正值需要指定优先源，不能叠加 `receipt_poll_us`。配置计入恢复签名。选择该选项的进程在准备时分配一个独立条件变量和互斥量。调用方使用新头文件时需要重新编译。

派发器只在选定源命令仍在途且首次准备为后续预约定时等待时启用。预算从决定等待开始，止于预算到期、该命令槽尾、原唤醒目标和监督检查中的最早时刻。释放调度锁后短轮询中断标记，未中断则按原绝对时刻阻塞。首条回执（包括其他通道）和停止都在调度锁内设置中断标记。通知方经过独立互斥量，避免检查标记到进入等待之间漏掉通知。派发器先退出独立互斥区再取调度锁。不论提前中断、超时或伪唤醒，均回到原来的监督和收集流程，不提前派发，不重复获得轮询预算。

完整锁审计的 `interval` 可带 `park` 记录。六个数依次是配置上限、轮询截止、进入条件等待（未调用为 -1）、准备重取调度锁、锁已取得、条件等待是否报告超时。截止时刻在采样前就可能到达。回执可能在重取锁开始后才入队。离线按每个已发布实例与重取锁区间的交集切分排队。工作线程的通知时刻在设置中断标记之后，通知区间包含跨越互斥区的时间。线程 CPU 和切换读数仍覆盖外层完整区间。普通定时等待使用原条件变量，只能测到含重取锁的总时间。

[工作线程投递重试](../applications/autodrive/processes-receipt-post.yaml)设置 `receipt_post_spin_us: 8`。允许 0 至 1000 微秒且必须小于最短窗，正值须指定优先源通道。该通道成功启动的任务在投递回执时先试取调度锁，失败后最多重试到配置上限或本槽原定结束时刻，两者取早。用完重试时间后仍需按原规则阻塞取得锁并记录真实完成时刻，超时和监督策略不变。未成功启动的任务不重试。默认 0 直接阻塞，非零值计入恢复签名。该项可能增加 CPU 占用，使用新头文件的调用方要重编。

[定时邮箱](../applications/autodrive/processes-receipt-timer-gated.yaml)和[独立通知](../applications/autodrive/processes-receipt-split-gated.yaml)可设 `receipt_mailbox_release: after_scheduler`。默认为 `immediate`。每条选定通道必须是独立源，不能参与双通道唤醒或使用 `stream_receipt_wake: unlocked`。监督许可复核、输入冻结和在途登记仍在交接之前。选择此项时，派发器在下一次监督检查前先释放调度锁，再开放已授权的邮箱，仍按原规则通知工作线程。已经授权的命令不可撤回，领取仍受原时限约束。该选项计入恢复签名，使用新结构的调用方需重编。

[按等待者选择](../applications/autodrive/processes-receipt-timer-matched.yaml)使用 `receipt_mailbox_release: after_scheduler_if_timed`，仅允许 `stream_receipt_wake: timer`。持有邮箱锁时确认工作线程正等待本次命令且预约已到，才先释放调度锁。首条、尚未登记、提前醒来或正在等待其他命令时沿用 `immediate` 并正常通知。两种释放策略不能混用检查点。

[只对显式通知调整顺序](../applications/autodrive/processes-receipt-signaled.yaml)使用 `receipt_mailbox_release: after_scheduler_if_signaled`，同样要求独立源和 `stream_receipt_wake: timer`。在持有邮箱锁时检查本次命令。已有匹配的到期等待者时按原顺序开放邮箱，不必通知。其他情况包括首窗首条、等待撤销或等待另一条命令，先释放调度锁，再开放已授权邮箱并显式通知。目的在于减少回执线程被通知后立即竞争调度锁的情况。工作线程仍可能在通知返回前投递，派发器仍须监督后才能继续。选项计入恢复签名，默认 `immediate` 不变。直接构造 `ProcessLayout` 时需开启 `release_mailbox_after_scheduler`，`release_only_on_signal` 与 `release_only_on_timer` 互斥。使用新头文件需重编。

[其他源的邮箱释放](../applications/autodrive/processes-receipt-timer-peers.yaml)通过 `peer_mailbox_release: after_scheduler` 开启，默认 `immediate`。需要指定优先源。只在该域的优先通道存在的本地窗口内，对同进程其他无输入源的独立交接生效。先在原有锁和监督许可下冻结并登记，再释放调度锁，开放邮箱并通知。之后才做下一次监督检查。该策略不改变优先通道自身的释放设置，共用邮箱和配对交接仍走原路径。开启完整锁审计时，`peer_release` 记录窗内开放邮箱前的时刻，介于派发与领取之间且不晚于通知开始。该策略参与恢复签名，调用方需重编。

[同刻源定时等待](../applications/autodrive/processes-receipt-timer-coincident.yaml)可在 `stream_receipt_wake: timer` 下用 `stream_peer_timer_lane` 指定同一进程内另一条独立的无输入源通道。不能加入唤醒对或叠加 `peer_mailbox_release: after_scheduler`。按计划合并两个通道的预约时刻，仅在窗内同刻预约时为该源设置独立等待，允许不同开始上限和非相邻命令。提前量只适用于回执优先源。每项独立复核监督和取消。单项、窗首和等待者不匹配时照常通知。默认省略，指定后参与恢复签名。调用方需重新编译。

完整锁采样中，`mailbox` 表示调度锁已释放、邮箱即将开放时的读数。`interval` 包围处于定时等待或执行终态与计时回调的派发线程，包含重新持锁时间。上下文切换次数对应整个区间，无法单独定位到回执入队之后。

联合锁和派发审计下，启用重试且已启动的优先命令在 `poll` 后追加 `post`，依次为首次成功、重试成功或回退阻塞的路径编号（1 至 3）、配置上限、尝试起点与截止时刻。槽已过期时截止可以早于起点。监督检查路径入队的命令另有 `unlock`，记录外层测量起点、调用解锁前、解锁返回、测量终点，以及外层线程 CPU 纳秒和两类切换次数。原始时刻相对生产者所在窗口。离线按窗口还原到逻辑时间，`queue_during_unlock` 与 `queue_after_unlock_before_check` 均截取与实际排队的重叠。后者包含测量开销。此项使用交接审计区，在线回执仍为原长度。

联合锁和派发审计给已交接的优先通道增加 `poll` 记录。记录交接和领取时的逻辑 CPU、回执轮询预算、是否仅在领取后轮询、未取得当前领取提示的次数、轮询次数。多次轮询只保留最后一次的进入时刻、目标时刻、结束时刻、退出原因和起止 CPU，时刻相对生产者所在窗口。退出原因依次为无轮询、中断、预算结束、检查到期、下一次派发。中断只代表观察到中断标志，时间可以超过目标。CPU 未测到用 −1。没有轮询时三个时间和两个轮询 CPU 均为 −1。

采用 `different_cpu` 时，`poll` 后增加 `different_cpu` 和因位置相同或缺失而跳过的尝试次数。判定使用实际尝试时的 CPU。`stream_publication.py` 的 `skipped_cpu` 统计发生过此类跳过的命令数。对在观察回调期间入队的回执，锁记录的 `relocking` 表示本批回调结束、准备重新持锁的时刻，线程活动三项仍为 −1。按入队时刻截取的两段时间分别为 `queue_during_observer` 和 `queue_after_observer`，后者包含重新取锁到下一次循环读取队列。旧记录缺失该时刻时不推断分段。

在 `--audit-locks` 记录上用 `stream_publication.py --queue-threshold-us 50` 复算。`receipt_poll` 按交接和领取 CPU 相同、不同或未知分组，覆盖已授权且有跨进程绑定的生产者，包括未发布实例。`claim_delayed` 统计交接到领取达到阈值的任务，`slow_queue` 只统计实际发布的长排队。CPU 号只代表采样点，无法推断中间的迁移或抢占。

`receipt_poll` 也按有绑定的生产者授权实例计数。同一次监督检查可对应多个实例。`control_unlocks` 表示记录了解锁区间，`sampled_unlocks` 表示另有线程活动读数，`involuntary_unlocks` 表示解锁外层采样至少发生一次非自愿切换。采样包含读时钟等操作，无法确定切换发生在解锁调用内部。`slow_unlocks` 与 `slow_involuntary_unlocks` 分别统计释放区间达到查询阈值的实例，以及其中采到非自愿切换的实例。`slow_unlock_overlap` 只统计已发布且排队与释放区间交集达到阈值的实例。没有观测时相应键可省略。

优先源仍在执行时，交接后的下一次监督会释放调度锁，供工作线程投递回执及外部停止使用。此时省去监督前单独释放并重新获取锁的步骤。只要优先源仍在途就继续执行监督循环。回执入队时所记录的调度阶段可能从交接变为监督，比较时应同时检查实际排队和发布时长。

`StreamHooks.audit_locks` 包含回执审计。压力探针参数为 `--audit-locks`，同时记录交接与等待。新增的投递前时刻、监督返回后重新持锁的起点、线程 CPU 纳秒数、主动和被动切换增量均在原 64 字节审计区内，头文件变更后须重编。仅在监督解锁期间入队的回执有重新持锁区间。未采到的线程活动为三个 -1。工作线程完成时间仍在持锁后记录。采样有额外开销，生产默认关闭。

完整锁和派发审计同时开启时，`OpeningHandoff.execution` 为已启动的工作记录回调路径开始、结束和投递前的时刻，均相对当前窗口。采样在邮箱解锁后、尝试投递前，包含回调参数和返回值处理以及采样自身开销。未启动没有区间。即使输出未发布，也保留区间和线程 CPU 纳秒数、主动与被动切换增量。计数器不可用为三个 −1。增加的是有界的交接审计存储，调用方需要重编。压力探针的 `execution` 字段由分析工具转换到原始逻辑时钟，兼容没有该字段的旧批次。发现部分已启动回调缺失采样、时序矛盾或投递时刻与发布记录不一致即拒绝。

在原始压力批次上运行 `stream_impact.py "$batch" control --peer vehicle_status` 可查看错槽根实例的交接记录和已启动根实例的 `post_signals`。后者只列投递前时刻到完成之间重叠的派发通知。使用 `stream_publication.py "$batch" vehicle_status --queue-threshold-us 50` 后，`worker_execution` 区分已发布与未发布，`queue_during_dispatch_signals` 统计所有实际派发通知与已发布回执排队的交集。达到查询阈值的交集保留在 `slow_queue.dispatcher_signals` 中，含实际通知对象、原始线程计数和裁剪后的时长。完整锁审计还会给出其中按 `peer_mailbox_release` 开放后通知的交集。

`stream_publication.py DIRECTORY vehicle_status --queue-threshold-us 500` 在完整锁审计下为达到排队阈值的已发布实例生成 `slow_queue.releases`。按运行下标和生产者定位，`commands` 按域内顺序列出同一窗同一域同一预约的命令。所有时刻按生产者的逻辑时钟对齐，未授权或没有相应读数的时间用 null 或省略。醒来方式 `timer` 表示匹配定时等待者，`signal` 表示实际发出通知，`shared` 表示依靠同伴通知，`none` 表示未交接。`posting_us` 在竞争回执锁之前读取。两个回执可能关联同一解锁区间，不能将区间重复累加。

带启动上限的锁审计还输出 `grants`。未派发单列为 `rejected`，实际派发按开窗、定时匹配、到期后显式通知、轮询中匹配、轮询后回退等路径分组。未设置定时等待和设置后被中断分别为 `unarmed` 和 `interrupted`。同一生产实例只统计一次。派发时已经到期和派发后至领取时到期分别为 `expired_at_grant`、`expired_in_transit`。余量保留符号。超过轮询截止再试取锁的间隔可能包括抢占。用 `stream_handoff.py` 分解时，指定的统一上限须与有记录的实例相符。

接管复核中 `stream_boundary.py --exits` 的 `master_crossing` 只细分已归入旧主退出阶段的首次越界。进入等待前、等待至首次观察、观察后至回收、缺少观察分别列出。提前进入等待时从退出前的采样点计时，恰好归零归入刚结束的区间。首次观察的余量为 `observed_slack_us`，包含旧组工作进程回收前还剩的时间。不能由等待时长直接推断旧主耗费的 CPU 时间。

`standby_presync_us` 是备组预同步的总耗时。`exit_presync_overlap_us` 只计算其中落在旧主开始退出至确认回收之间的时长。两项均由同一条记录对齐计算，不从旧主退出耗时或接管预算中扣除。未执行预同步时不生成这两项。详见[旧主退出与备组预同步](ACCEPTANCE.zh-CN.md#旧主退出与备组预同步)。

`stream_boundary.py --slack` 的 `primary_intent_slack` 只包含同时有规划排队和意图屏障记录的主组交接。按侧、布局、后继版本分组。`durable` 是前一版本持久化完成时的余量，`queued` 到 `intent_begin` 是等待规划线程的区间。`directory_begin` 和 `directory_end` 是意图目录同步两端。`both` 取 `ready` 与 `intent_end` 两者较小的余量，`guard` 为实际检查时余量。正值代表仍在原时限内，零和负值均超时。各点基于同一交接重建，不能相加或将各列中位数之差当作耗时中位数。

入队前的 `observed`、`preparing` 和 `prepare_sent` 分别记录前窗提交观察结束、开始发送 Prepare 和全部发送完成时的主组余量。`first_nonpositive` 沿持久化、观察、准备、入队、意图、两项齐备、检查的顺序，每次仅归入第一个余量不大于零的端点，始终为正计入 `positive`。归入 `both` 表示意图尚有余量，但等齐 Ready 时已超时。并行的两条分支另外用 `late_branches` 单独分组，`both` 表示两者都超时。两份计数包含同一批交接，不能相加。

接管探针复用同一父线程的计数器描述符，在等待前打开，等待后读取并关闭。两次读取都从偏移零开始，固定缓冲区不会在 waitid 返回后新建输入流。打开、关闭和计数读取均落在原观察区间内。

接管测试可选 `stream_takeover.py --audit-parent`，自动开启 `--audit-wait`。仅父进程在 `waitid` 前后读取自身线程 CPU、上下文切换和 Linux `/proc/thread-self/schedstat` 的运行队列累计时长。记录 `parent_wait` 的开始等待和读数完成时刻，均以旧主退出前采样为零点，单位微秒。CPU、队列增量为纳秒，缺失读数单列为 null。未启用调度统计时即便读到零也不能据此排除排队。

`stream_boundary.py CAPTURE --exits` 的 `parent_before_us`、`parent_waitid_us` 和 `parent_after_us` 覆盖整次观测，包括退出前已经阻塞的时间。退出阶段的 `exit_to_wait_us` 以实际进入等待的时刻计算，等待读数和后续回收仍计入原时限。单独的 `parent_queue_ns` 与 `parent_cpu_ns` 不能从旧主退出时间中扣除。保留状态验证和原进程组清空要求。

`wait_overrun` 只细分 `master_crossing.waiting`。进入等待时余量为正，观察到旧主退出时余量已经非正。`at_limit` 为恰好到限，其余按整段父进程排队纳秒数和超出微秒数乘 1000 比较。`queue_below` 较小，`queue_at_least` 大于或等于，`queue_unknown` 无读数。观测区间不同，比较不能推断因果。

主机回归 `stream_coverage` 在逐窗规划模式下检查退休回调期间的线程数。若在原 2 毫秒观察期内未读到单线程状态，保留失败，并输出窗口编号、收集、持久化和观察起始时刻，另记最后一次读数相对起始时刻的偏移，以及观察线程的 CPU 纳秒数和主动、被动切换增量。负值表示未获得可靠活动计数。事后任务列表不代表最后一次采样时的线程集合。运行时的规划线程 join 和收集前检查保持不变。

开启提交跟踪后，`CommitTrace::planner_exit` 仅记录 Master 逐窗线程。`tid` 为该线程的 Linux ID，`returned` 在规划函数返回后采样，`joining` 和 `joined` 分别在调用及完成 join 时采样，均为单调时钟绝对微秒。`final_intent` 标识只发布最后一个标记后退出的线程。仅在 join 之后才把这些记录复制给观察者。常驻模式、没有逐窗任务的最后一窗保持零值。`returned` 与 `joining` 没有固定先后，两者都不得晚于 `joined`。

使用上面的 `stream_impact.py` 命令并启用全窗交接审计时，发生错槽的首个缺失实例会附带 `opening_delays`。各项时间均减去该实例自己的预约时刻，负值表示早于预约。工具按本次运行、生产者窗口及域关联，跨窗消费仍按生产者的预约计算。记录本域接受激活、开窗、首次监督结束、派发决定，以及同一窗口中有记录的域数和最早、最晚接受时刻。接受读数在工作进程完成激活检查并重新取得调度锁后采集。所有域均晚也不能据此推断 Master 的发送时刻。

完整锁审计的 `slow_queue.dispatcher_intervals` 为达到阈值且具备测量区间的每个已发布实例保留一条记录。`phase` 取 `timer`、`observer` 或 `unlock`。`overlap_us` 只保留该回执排队与测量段的交集。`until_return_us` 在计时等待阶段取测量段终点，其他阶段截到观察回调或解锁返回，若返回早于入队则为零。缺少回调返回读数时省略该字段。线程 CPU 和切换计数始终覆盖整个测量段，缺测为 `null`。同一测量段可以覆盖多条回执，不能累加为线程总开销。

同时开启锁与全窗交接采样后，`OpeningHandoff` 的 `receipt_notifying` 和 `receipt_notified` 分别记录工作线程通知派发器的起止时刻，相对生产者所在窗口，单位微秒。在线发布可以早于通知返回，排空后按原任务序号从工作线程读回，不修改已发布的载荷和回执。合并唤醒或无通知为两个 -1。只有锁采样时仍保留原在线读数。

`stream_publication.py --queue-threshold-us 50` 可在有锁审计时统计投递到持锁、重新持锁及其与排队的交集。线程活动覆盖整个重新持锁调用，包含测量成本。一次重新持锁可能对应多个生产者，按实例分析时不可将这些线程活动相加当作进程资源用量。

锁采样的派发记录在可选的 `deferred` 后增加 `receipt`、通知起止和该预约的额外提前量。旧记录仍可复算。慢回执统计中，`signal_us` 是通知调用前后读数之差，`during_us` 只统计它与排队重合的部分，`remaining_us` 是通知返回后到派发器收取的等待，最小为零。后者含调度和重新取锁。严格早于通知返回的收取另计 `acquired_before_return`，在线缺测而排空后取得的起止计入 `recovered`。

[通知顺序实测](../review/STREAM_RECEIPT_LOCKS.zh-CN.md)同时检查计划到发布的总延迟。锁外联合通知增加了满载时的迟交，当前仍在锁内通知。

开启锁采样且指定排队阈值后，`slow_queue.control_segments` 按生产者实例汇总监督期间入队且排队达到阈值的样本。四段分别为入队至检查开始、检查期间、检查结束至重新持锁调用前、重新持锁至收取。只取与排队相交的部分。`at_least` 表示该段本身达到同一阈值的次数。没有符合条件的样本时省略整项。

设置排队阈值时，`slow_queue.receipt_wakes` 按回执入队时的派发器状态分组。只统计已发布、排队达到阈值的生产者实例。以工作线程调用 `notify_one` 前的时间戳为界，将入队到收取拆为 `before_us` 和 `after_us`，分界最晚截至收取时刻。两段各自的 `at_least` 统计达到阈值的次数，可能同时达标或都未达标。后段包括通知调用本身、派发线程被调度和重新持锁的时间。若派发线程先收取，计入 `acquired_before_notify`。非队首合并唤醒记为 `coalesced`，队首缺少通知时间记为 `unobserved`，这两类不参与分段时长统计。此处通知方向从工作线程到派发器，与发放命令时唤醒工作线程的方向相反。

- 若两条命令相邻且预约开始、禁止启动的时刻均相同，派发线程在交接第一项后把通知推迟到第二次决策。两项分别执行原来的监督、取消、预算与租期校验。若两项都交接，在同一条件变量上通知两个线程。每个线程始终只领取自己的邮箱，领取时再检查启动时限。
- 第二项未获授权、回执或计时事件必须先上报时，先发出第一项的通知。进程结束时唤醒并回收工作线程。配对只合并通知，两次交接没有原子性。线程已经就绪时可能在通知前领命。单独到期时另一个等待线程可能被唤醒并再次等待。
- `--stream-waits` 的第一项通知开始和结束字段同为 -2 表示共用紧邻后一项的通知。后一项记录实测时间和线程活动。重放要求同域、同窗、同刻、相邻并且第二条有真实通知，拒绝缺项。

对带 `--audit-openings` 或更详细审计的压力批次，可运行 `python3 -B benchmarks/stream_opening.py 结果目录 gnss 500 --first-release`。先重放校验原始回执，再按该节点所属进程统计每个后续窗口的首次预约。偏差为激活被接受并重新持锁的时刻减去本窗该节点最早计划开始时刻，负值表示提前。跳过首窗及没有该节点的窗口。`late` 统计正偏差，`at_limit` 包含等于阈值的样本，阈值仅用于观察。此值不能直接代替工作线程实际启动偏差。

不同预约起点的先后、输入冻结规则、工作线程领命校验、超时策略和 Master 许可保持不变。操作系统仍可能改变实际执行顺序。报告保持按计划开始时间、实例 ID 排列。恢复时要求同一配置。部署前对照逐任务的启动覆盖率和尾延迟。该选项不保证每种负载都有收益。

### 逐端口核对

设置 `StreamHooks::audit_inputs` 后，Master 在每窗排空后、轮换前填写 `DeploymentReport::remote_inputs`。每个跨进程消费端口记录消费者、端口、绑定的生产者实例、最晚可接受的发布时间和实际提交时刻。普通边从冻结时刻扣除传输时间，定时边还要求登记严格早于截止。计数包括未启动的消费者。同一生产者可能影响多个端口，未提交可能源于上游任务错槽或失败，不能直接解释为传输丢包。

用 `edge_process_receipts` 的 `--stream-inputs` 代替 `--stream` 可在开始偏差之后追加三列，依次是跨进程绑定数、排空后仍未提交数、已提交但迟到数。对照脚本 `benchmarks/stream_pressure.py` 接受 `--audit-inputs`，检查每个已启动任务的跨进程输入均已及时提交。

[正反序复核](../benchmarks/stream_orders.py)接受两批等长、审计级别相同的 `--audit-schedule` 或 `--audit-bindings` 结果，每批内部为 ABBA。先以相同二进制运行两个进程布局，再交换布局次序。可在 Edge 目录按下例重测[传感器布局](../applications/autodrive/processes-disk-sensors.yaml)。退出 3 表示记录完整但计时未过，仍须保留这一批。复核程序成功只代表回执和对照条件一致。

```bash
p=applications/autodrive
out=$(mktemp -d build/sensor-orders-XXXXXXXX)
a="$p/processes-disk-rewrite.yaml"
b="$p/processes-disk-sensors.yaml"
run_sensor_order() {
  python3 -B benchmarks/stream_pressure.py build/edge_process_receipts "$p/dag.yaml" \
    "$p/deployment-window-brief.yaml" "$p/deployment-window-brief.yaml" "$p/mock.yaml" \
    "$1" "$out/$3" --processes-b "$2" --binary-b build/edge_process_receipts \
    --windows 20 --cpus 12,13,14,15,16,17,18,19 --audit-schedule || test "$?" -eq 3
}
run_sensor_order "$a" "$b" ab && run_sensor_order "$b" "$a" ba &&
  python3 -B benchmarks/stream_orders.py "$out/ab" "$out/ba" --layouts "$a" "$b" > "$out/orders.json"
```

`--layouts` 需要 PyYAML，检查文件摘要和通道到进程的静态分配。读数按进程配置摘要合并。每个配置在每档负载下各跑四次，按任务实例计漏槽与缺输入，按使用端口计跨进程缺失及迟到。每批的任务和端口数可相加，P99 等分位数仍按批次报告。滚动试验没有启用磁盘检查点，磁盘代价需按[故障试验](SERVICE.zh-CN.md#固定竞争负载验收)另外测试。

如需核实跨进程缺失对下游的影响，两批都用 `--audit-bindings`。每个输入缺失任务沿冻结时报告的首个缺失端口追到源实例，包含同进程依赖和跨窗引用。汇总的 `missing_roots[消费者][源节点]` 逐消费者与缺失任务数相等，不能当作源样本数或所有同时缺失端口的数量。跨版本对照需在正序为第一版指定第二版 `--binary-b`，反序同时交换可执行文件和进程布局，复核时追加 `--binaries 第一版路径 第二版路径`。省略此项时只接受同一构建。两个版本与布局同时变化时，只能评价组合效果。

[应用级输入回退检查](../benchmarks/stream_orders.py)要求两批都启用 `--audit-bindings`。复核命令需指定 `--layouts` 和 `--check-loss 源节点 消费者...`。按正序中的 A 为基线，B 为候选，在相同负载分别对照以下计数。

- 源节点未完成数，以及引用该源的缺失远端口数。
- 每个指定消费者的未完成数、全部缺输入任务数、沿首缺端口追到指定源的缺输入任务数。

任一计数上升都会保留 JSON 报告并退出 3，明细在 `loss_check.regressions`。不允许不同负载或消费者的改善抵消回退。该检查只回答在这批对照中是否发生回退，不判断统计显著性。即使没有回退，也须另查是否实际改善并单独验收严格计时。

```bash
python3 -B benchmarks/stream_orders.py "$out/ab" "$out/ba" \\
  --layouts "$a" "$b" --binaries "$old" "$new" \\
  --check-loss gnss localization control > "$out/loss.json"
```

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

需要定位输入冻结失败时，对压力脚本加 `--audit-bindings`。它启用回执队列审计，调用 `edge_process_receipts --stream-bindings`。在结束时间后增加同进程绑定数量、逐个端口和生产实例，若本条报告缺输入，再追加首个缺失端口，随后是原来的远端列。正反两侧所有运行的计划和本地、远端绑定须一致。

换窗观测用 `--audit-openings`。这会开启绑定审计，并改用 `edge_process_receipts --stream-openings`。在结束时间与本地绑定数之间增加进程域编号和五个相对激活时刻的微秒数，依次为派发线程确认激活、最后一次超时等待的目标和返回、进入调度循环前、首次监督调用返回且重新持锁。提前返回可为负，未记录到定时超时则中间两列为 `- -`。等待返回包含重新持锁，无法单独量出内核抢占。每个进程每窗的数据必须一致。脚本记录各域窗首错槽的实例及派发端或工作线程终态，复算时同时检查计划所属域。

在 `stream_pressure.py` 中追加 `--audit-activation` 会启用开窗审计，也可与 `--audit-locks` 合用。探针在已有模式之后接收 `--activation`，每个已排空窗口增加一条 `@activation` 记录。所有时刻以第一次激活为零点，单位微秒，允许首窗激活前的负值。C++ 字段使用同一台机器的单调时钟绝对微秒。更换头文件后需重新编译。

- `DeploymentReport::transition` 给出上窗观察回调返回（首窗无此值）、发准备命令前后、取得计划、开始和结束主进程监督、进入本窗观察回调前。首窗的计划早已存在。后续窗取计划的区间包含等待规划线程和切换交换区索引。
- 每域记录收到准备命令、发 Register、主进程收到 Register、发 Load、工作进程收到 Load、发 Ready、主进程收到 Ready、发 Activate、工作进程收到 Activate、确认激活、主进程收到 Drained 和 Stopped。发送时刻是开始尝试发送的时刻。恢复时沿用同一次逐域时限检查的时钟读数。工作进程收到 Activate 后仍需校验并重取调度锁。
- 同窗各域并行。最后一个 Ready 之前不能发送任何 Activate。已向一个域发送许可后，该域可能早于其余域的发许可时刻接受激活。主进程和工作进程对准备命令的处理可能重叠。逐域握手时长不可相加当作整窗时长。
- 复算会拒绝缺窗、重复、域数变化、时刻倒序、提前发放和与任务回执不一致的开窗记录。采样不延长执行预算。采集和格式化也消耗时间，需与关闭额外采样对照。

用 `python3 benchmarks/stream_activation.py DIR NODE THRESHOLD_US --consumer CONSUMER` 复核原始审计。对每次运行中有该节点预约的每个后续窗，取首个计划时刻加阈值，给出最早达到或越过该时刻的观察点、目标进程确认激活时的剩余量与关联缺输入数。空窗跳过。只在所属运行内按首缺根实例关联消费者。相邻时刻之差以终点命名。最后 Ready 的域有多个时保留所有并列域，不指定唯一最慢分支。阈值不修改部署策略。

追加 `--worker N` 可单独分析编号从 1 起的一个进程域，与目标节点是否在该域无关。新版 `@activation` 行末的 `workers` 段按域编号记录上一窗返回（首窗为 `-`）、本域开始等待准备命令、主进程开始发该命令、工作进程取得计划、Register 发送返回、工作进程开始等 Load，以及上一窗返回至本次等待之间派发线程的 CPU 纳秒、自愿和非自愿切换次数。缺测用三个 −1。工作进程本地收尾可能包含检查点操作。旧版行可复核原指标，缺测时拒绝指定 `--worker`，同次运行不能混用两版记录。

在包含工作进程记录的新版 `@activation` 行末，`sends` 按域输出域号、主进程接受 Register 和 Stopped 时的逻辑 CPU、Stopped 消息内发送时刻，再输出本窗 Register 发送段。后续窗另附同域上窗 Stopped 发送段和通道副本关闭段。每段依次为起止时间（相对首次激活的微秒）、起止 CPU、线程 CPU 纳秒、自愿和非自愿切换计数。CPU 位置未知记 −1，线程计数缺测用三个 −1。采样包围原调用，包含读钟和采样开销。

工作进程在发送 Drained 前写完本窗共享记录。Stopped 可能在发送调用返回前被主进程读取，因此其发送和关闭观测只保存在工作进程本地，下一窗排空时才交给主进程。首窗没有前一窗数据，末窗没有后续窗口可回传。复核 `--worker N` 时，`operations` 用域号和相邻窗匹配双方读数。主进程和发送前逻辑 CPU 相同只表示两个采样位置相同，不能证明整个过程未迁移。缺少该扩展的旧记录仍可复算原有字段。

`worker.intervals_us` 按主进程开始准备至收到指定域 Ready 分解。先扣除轮到该域前的时间，再分开工作进程尚未进入等待和双方都进入收发后的时间。Register 发送线程可在对方收到后才返回。先单列主进程尚未开始监督的时间，发送区间只取剩余部分且截至主进程收到为止，完整调用耗时另列。Load 同样分开工作进程进入等待前后两段。各段之和等于该域的准备时长。收尾、等待提前量和完整发送耗时与这些区间可能重叠，不能再加进去。

用 `--processes-b` 比较不同进程数时，`--move-owner NODE DOMAIN_A DOMAIN_B` 只允许声明一个节点跨域，同时开启换窗观测。域号按进程名排序从 1 开始。每侧每个实例必须属于指定域，其他所有节点的域号、本地和跨域绑定、预约时间、发布上限仍须完全一致。默认不允许变域。`stream_opening.py --first-release` 按运行侧选择该节点所属进程。

[独立进程布局](../applications/autodrive/processes-receipt-chassis.yaml)在[独立唤醒](../applications/autodrive/processes-receipt-split.yaml)的基础上把 `chassis_io` 移到第四个进程 `vehicle`。正序使用 `--move-owner vehicle_status 1 4`，反序为 `4 1`。额外进程有独立的派发线程和规划线程。未改变任务周期、超时处理及输入契约。

逐条检查同一进程的窗首命令用 `--audit-handoffs`，对应 `edge_process_receipts --stream-handoffs`。它包含上述换窗观测。仅当任务的计划时刻等于窗起点时，在首次监督返回之后增加六列，依次为域内实际派发序号（从零起）、该命令前最近的监督返回并重新持锁、派发决定、向信箱交付前、解锁后准备通知、通知返回。时刻均相对窗起点，单位微秒。停止路径可省略监督时刻，未交付则后三项都缺失，用 `-1` 标记。成功领取时以启动偏差计时，领取已错槽时使用终态时间减去窗起点。工作线程可在通知之前领取。相邻命令间还包括收取回执、监控和锁等待，通知区间也可能被抢占。

每域为每条执行通道预留一个样本，排空后由 Master 按任务标识读取，按实际派发序号核验顺序。该选项会增加读钟与输出开销。用相同选项做对照，不能把这组采样当作无观测时的调度上界。

在保留原始回执的结果目录上运行 `python3 -B benchmarks/stream_handoff.py DIRECTORY 500 gnss imu vehicle_status --consumer control`。参数为相对于窗起点的启动上限（微秒）和共用该上限的节点，可选填下游节点。上限由调用者对照计划提供。工具会拒绝与回执矛盾的值。它不能从单组观测反推出唯一配置。

`counts` 分开记录启动、未领取且非错槽、派发端和工作线程错槽。`crossings` 只计错槽。先看接纳、定时返回、进入循环、首次监督返回。若这些都早于上限，再看前序命令的派发路径（`previous_*`）、本次监督返回、决定、交付和领取。只有派发线程的时间能推进后续命令的累计时序。前序工作线程的领取和执行可并行。可选的 `consumers` 只在同一次运行内统计首缺链落在该错槽实例的下游任务数。

要分辨派发线程实际运行与等待，使用 `--audit-activity`，对应 `edge_process_receipts --stream-activity` 和 `StreamHooks::audit_activity`。包含交接观测，在每条窗首交接记录后增加七列。第一列为本条监督开始相对窗起点的微秒数，随后依次为监督区间、通知区间各三列（线程 CPU 纳秒、主动和非主动切换次数）。测量失败或区间不存在时三列均为 −1，缺少监督则开始时刻也为 −1。采样发生在同一派发线程，监督包括解锁、检查和重新持锁。新增字段后须重新编译。

要定位窗内的错槽，使用 `--audit-dispatch`，对应 `edge_process_receipts --stream-dispatch` 和 `StreamHooks::audit_dispatch`。这会为每次计划派发记录上述十三列，全部以窗起点计时。域内序号每窗从零开始，包括被拒的命令。进程创建前按周期、相位和可能延长的末窗预留独立区间，合计上限 100,000 条。共享区按计划时刻及标识寻址，与同一时刻的派发优先级无关。每次确认排空后才读，下一窗复用。默认不开启。

可再选 `--audit-waits`（`edge_process_receipts --stream-waits`），隐含全窗派发采样。每条派发追加四列，依次为等待类型、进入时间、目标时间和重新持锁后的时间。时刻均相对窗起点，单位微秒。0 表示没有观测到等待，三个时间均为 −1。1 表示条件变量超时，2 表示未报告超时的唤醒（含虚假唤醒），3 表示轮询。后两类可以提前返回。只保留上一条派发决定后、这条命令最后一次监督前的最后一次窗内等待。窗首使用原有开窗记录。

压测汇总的 `handoffs` 仍只含窗首。其余命令都核验派发顺序和时间，在 `missed_dispatches` 中只保留错槽，另附计划偏移、前一命令通知返回（未发送时取决策时刻，无前项取零）和是否同批。前一命令的工作线程领取不阻塞本次监督。用原始回执复算时须逐项一致。全窗采样会增加读钟次数、系统调用和输出量，不能与默认路径的耗时直接合并。

对相同启动预算的一组节点执行 `python3 -B benchmarks/stream_handoff.py DIRECTORY 500 imu vehicle_status --consumer control --later`。工具先核对原始回执与分组，再检查窗内错槽。每条记录的判定界限为计划偏移加提供的启动上限。先检查前一命令返回是否已经越界（区分同批与较早时刻），随后检查本次监督开始、监督返回、决策、信箱交付和工作线程领取。监督开始之前还可能有休眠、收取回执和等待锁。记录区间只标识首次可见越界点，不能据此断言是哪种阻塞。消费者列按首次缺输入链的根节点计数，同一个错槽可以影响多个消费者。不带 `--later` 仍分析窗首。

要核对同一进程中两个源节点的同刻释放，使用 `python3 -B benchmarks/stream_handoff.py DIRECTORY 500 imu vehicle_status --coincident`。需要 `--audit-dispatch` 或 `--audit-waits` 的原始回执。工具按同一运行、窗口、进程及计划偏移统计，保留非相邻计数，只有相邻命令才核对共享通知及首项通知期间跨过启动上限的次数。`missed` 只计同刻样本中各自错槽的次数。`either_missed` 包含 `both_missed`，每对最多计一次。只报错槽的审计无法还原此分母。

`python3 -B benchmarks/stream_waits.py DIRECTORY control deploymentA.yaml processesA.yaml deploymentB.yaml processesB.yaml` 需要 PyYAML 和完整的绑定、分派、等待、锁审计。逐侧校验文件哈希。只统计窗口内非零偏移，`floor_group` 计入启用轮询下限的整组命令，实际可能无需等待。`own_wait` 和 `peer_wait` 分别统计末次等待返回时已触及各自启动上限且错槽的首项和其余项。`consumers` 沿指定消费者首个缺失输入追至这些错槽。返回延迟只取有等待记录的首项，按返回时间减计划偏移，负值置零，包含重新取得锁的时间。

`interior_grants` 只计同刻相邻、窗内、双方都收到命令的任务对。按实际派发顺序，`timer_first`、`timer_second`、`timer_both`、`timer_neither` 分别统计只省去第一条通知、只省去第二条、两条均省去、两条均未用定时唤醒的次数。对应的 `missed_timer_*` 统计其中至少一个工作线程领取超时的对数。共享通知也可能属于 `timer_neither`。拒绝和窗首不计入这四组，仍计入同刻总数。

首项已交接、第二项拒绝时，通知可能在第二次决策后才执行。审计只在同一进程、同刻、相邻、第二项没有交接且通知完整落在第二次决策之后时接受这个顺序。首项的实际通知时刻保留，第二项的 `flushed_us` 约束后面的检查。仍须逐项监督。

用 `python3 -B benchmarks/stream_publication.py DIRECTORY vehicle_status imu` 核对回执审计。每个被绑定的生产者实例在每次运行中只计一次，取所有消费端最早的发布上限。未发布单列，不以零替代。对已发布实例，queue 统计回执排队至调度器接收，receipt 统计记录完成至收取回执，notification 统计回执收取至开始编码，encoding 统计编码至发布，publication 统计记录完成至发布。完成时刻由工作线程取得调度器锁后记录。各项分位数用各自样本计算，不得相加。

启用等待采样时，`--later` 将 `before_check` 按最后一次等待细分。没有等待记作 `no_wait`。返回后才到时限记作 `after_wait`。返回时已越界分别记作 `timeout_crossed`、`wake_crossed` 或 `poll_crossed`。这三项包含重新持锁前的竞争，不能直接用作内核定时器超时或 CPU 抢占的计数。新增字段后需要重新编译。

运行 `python3 -B benchmarks/stream_activity.py DIRECTORY 500` 复核开启上述选项的完整 ABBA 原始回执。按负载、部署、域和操作统计全部区间，另列开始早于 500、完成时已到或超过 500 微秒的区间。阈值仅作观察。每次操作只计一次，多个后续错槽可关联同一区间。统计中 `measured` 列出取得完整读数的次数，`voluntary`、`involuntary` 和 `either` 统计出现相应切换的区间数。采样本身会增加系统调用，计数读取与 CPU 时钟读取也非原子操作。不能从一次切换推断整个间隔都在等待。

输出的 `before_checks` 单列进入监督之前的墙钟间隔。`first` 为真时从该域开窗开始计时，否则从上条命令的通知返回开始计时。若上一条未交付则从其派发决定开始，工作线程领取时刻不参与计算。本条没有监督记录时不计。区间可能包含回执处理、抢占和其他工作，未在该段采集线程计数。用它复查 `checked` 或 `previous_checked` 时须区分命令数和实际跨界区间数。

C++ 可单独开启 `StreamHooks::audit_openings`。每个进程独占一个对齐的共享单元，父进程确认排空后读取 `DeploymentReport::openings`。这里使用单调时钟绝对微秒，未记录到超时则目标和返回均为零。关闭时不建立这块映射。使用方需重新编译。[短轮询对照](../applications/autodrive/deployment-window-brief.yaml)仅将每窗首发的轮询提前量上限从 500 改为 90 微秒，原预算不变。

用 `python3 -B benchmarks/stream_opening.py DIRECTORY gnss 500` 复核开启 `--audit-openings` 的整个批次。只统计该节点计划时间等于窗边界且已错槽的任务。按负载和部署报告首次达到观测阈值的阶段及错槽终态。这里的 500 微秒取自示例 GNSS 的启动上限。其他节点应按其计划选择阈值。没有计时返回时跳过该观察点。到第一次监督后仍未观察到越界的归为 `not_observed`，其中可能有后续派发或工作线程迟到。不能据此判定单一根因。

追加 `--consumer control` 会在每个观测阶段给出该消费节点的缺失次数 `consumers`。只沿每条回执首次报告的缺失绑定回溯，在同一次运行内关联到窗首错槽的生产实例。一次错槽可以关联多个任务，其他缺失原因不计在内。

`missing_bindings` 从每个缺输入任务起，沿首个缺失端口逐层回溯，记录直接绑定、是否跨窗、跳数及首个未报告缺输入的上游实例。分组的 `missing_roots` 按消费节点和该上游节点计数。一次丢失可能影响多个下游。排空时已完成不保证冻结时可用，未检查的其他端口也可能缺失。

保留 `--audit-bindings` 的结果目录后，运行 `python3 -B benchmarks/stream_impact.py DIRECTORY control`。可将 `control` 换成任一已记录的消费节点。工具先按回执摘要和逐次绑定复算分组，再按负载、部署、上游节点和终态分类。

- `instances` 按运行编号与上游实例去重。
- `consumers` 统计首缺链指向这些实例的消费任务数。
- `max_consumers` 统计其中单个上游实例最多影响多少消费任务。

输出仅含有缺失的分组。上游终态为 `completed` 时，不能由排空结果推断冻结时已可用。只有结果汇总而无原始回执时无法进行这项复核。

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

### 独立复核线程退出

Linux SDK 测试构建可单独编译 `edge_thread_exit`。探针按顺序创建一个短线程，在其返回前记录线程 ID 和时间，完成 join 后使用与 `stream_coverage` 相同的 2 ms 观察函数。没有应用、规划任务、业务工作进程或检查点写入。参数为样本数，范围 1 至 100000。

```bash
cmake --build build-sanitize --target edge_thread_exit
taskset -c 13-18 build-sanitize/edge_thread_exit 40000
```

第一次读到多个线程时，若时间充足，立即重读一次再尝试让出 CPU。按读数完成时间判断，晚于 2 ms 才得到的单线程读数也失败。试验保留原时限。任何超时都会保留失败记录并返回非零退出码。`return_to_join_us` 包含线程函数即将返回到调用者完成 join 的间隔。`elapsed_us` 从 join 后开始观察到最后一次检查结束。`later` 是随后读取该线程 ID 的状态，不参与判定。即使延后查询显示 R，也不能据此推断 C++ 线程函数还在运行。

失败后，跟踪启用的 `stream_coverage` 和独立探针对目标线程的 `/proc/self/task/<tid>` 另做最多 10 ms 的查询，查询间隔请求 100 µs。此时本轮结论已固定，期间不创建新线程。以最初的计数观察起点为零，`last_present_us` 为末次成功查询的开始，`first_absent_us` 为首次收到 ENOENT 的时间上界。两者不代表精确退出时间。缺失值为 −1，`lookup_error` 非零代表查询错误。若首次查询已经找不到该目录，无法据此确定 2 ms 时仍可见的线程身份。故意阻塞的线程用于核对超时后一直存在、释放并 join 后目录消失两种情况。

### 恢复边界反例

`stream_cut` 和 `stream_coverage` 核验损坏镜像、持久化和规划选项。`stream_dispatch_boundary` 为派发、唤醒和轮询选项建立另一组独立检查点。各组各自覆盖默认、4 KiB、4 KiB 直接写入和 8 KiB 路径，直接写入取决于文件系统能力。每组完整执行拒绝、核对原检查点、按原时轴接续和下一次恢复。记录反例开始前和合法接续前的剩余微秒数。耗尽边界直接判失败，避免因过期产生的拒绝被误认为通过身份验证。
