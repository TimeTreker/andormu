# 设备运行时模块与线程接口

本文约束后续设备开发。主机已提供[真实 CPU 执行](CPU_EXEC.zh-CN.md)和[虚拟执行](SIMULATOR.zh-CN.md)。文末说明已实现的主机通道。设备保障仍待验证。

## 所有权和接口

| 模块 | 输入 → 输出 | 单写状态与失败行为 |
|---|---|---|
| Runtime Master | register、load、arm → 进程表、计划切片、激活边界 | 模式与注册表。未完成握手不得进入运行 |
| Global Dispatcher | receipt、release、request → grant、reject、resync | 授权日历、连续水位和失效位。拒绝不可信的资源释放 |
| Planner | versioned snapshot、dirty set → candidate patch | 仅写私有候选。过预算丢弃候选并保留未处理区域 |
| Local Scheduler | 计划、端口事件、时钟、授权 → dispatch、skip、progress | 本地实例表和可派发集合。不可获取资源时登记明确唤醒源 |
| Input Resolver | 冻结点与绑定清单 → Snapshot 或拒绝 | 只产生一次完整选择。缺失按边契约处理 |
| Exec | dispatch、cancel → accepted、submitted、completed | 命令去重、提交权和设备队列。提交结果未知时隔离 |
| Data Runtime | 完成令牌、状态增量 → commit、引用归还 | 单写分区、槽代次和消费者持有表。禁止旧代次写回 |
| Supervisor | 进展、期限、时钟与一致性 → 隔离、停止、接管请求 | 故障证据与仲裁。仅有心跳不能恢复共享入口 |

## 唤醒与活性

每个进程一个 Local Dispatcher 拥有状态表。首版管理与回执走 Unix 域有序消息，本地 Worker 用有界队列。所有队列需声明容量、单写者、溢出动作和控制预留。CPU Worker、GPU Submitter、完成线程、Trace Worker 和监督线程分别预算。完成线程只写预留槽并通知，禁止等待诊断队列。

每轮先处理已到期失效与释放，再轮转普通来源，按事件数 K 和时间预算 B 双限额执行。若仍有可推进工作，置 pending 并主动重新入队，禁止进入无限等待。若全部在等输入、令牌或时间，注册其唤醒源和最近期限，清 pending 后再次检查生产者序号，检测变化则不睡眠。不得对无进展的阻塞任务忙轮询。100 个同刻就绪任务、K=32、无新外部事件时应按 32/32/32/4 四轮排空，假定时间预算不先耗尽。

## 数据路径与对账

命令包含会话、启动身份、图摘要、资源代次、计划版本、实例、尝试、命令号、时钟、提交窗口、输入清单、预期状态和摘要。回执增加来源序号、转换阶段、设备代次和实际时刻。消息长度、版本、身份及内部偏移先校验后使用。数据跨进程只传已授权的引用。状态事件流按已确认的连续水位提交，每次快照记录同一切面的资源与命令账本。重复消息不得重复扣减。

目标版不得将可增长容器或无界分配引入关键路径。编译输出任务数、边数、最大扇出、最大在途、回执与引用池容量。启动时预分配并预热。持续积压按模式契约收缩低优先工作，禁止仅靠扩容掩盖超载。

## Linux 主机控制通道 v1

[Channel](../include/andormu/edge/ipc.hpp) 在单线程启动器 fork 前创建一对 SOCK_SEQPACKET。双方关闭未使用的端点。每包核验内核提供的发送 PID 和真实 UID。使用 SO_PASSCRED，不能用 fork 前建立连接时的 SO_PEERCRED 代替子进程身份。只支持同一主机、同一用户和受信进程，不接受描述符。部署方为每次启动分配不复用的 session、master_boot 和各域 boot。

每个包就是一条消息，最多 16384 字节。大端序。开头为 AND 和版本字节 1、单字节消息类型。随后为 9 个 64 位值，依次是 session、master_boot、epoch、plan version、local domain、local boot、计划指纹、该方向序号和发送时刻。控制方向由消息类型与通道端点确定。激活消息另带绝对单调时刻。进展只传终态、可选错误码、槽身份、逻辑与实际时间及最多 256 对端口和精确来源 ID。字符串以 16 位长度为前缀。任何截断、多余字段或非法枚举均拒绝。[计划指纹](../src/identity.cpp)覆盖边界、版本、任务、输入及预约。FNV-1a 只用于发现配置错误，不能认证不受信的发布者。

每方向一个写入者，非阻塞发送，内核队列满显式返回 Full。[Inbox](../src/ipc.cpp) 从 1 起只接受连续序号，保留最近 64 包核对重复和内容冲突。旧包、缺口和错误代次不能推进水位。补齐缺口时须从下一期望序号重新提交。[进程重启后的对账](RECOVERY.zh-CN.md)支持持久化原包、连续水位和有界乱序缓存。

`Channel::send` 每个发送线程首次使用时预留一帧 16 KiB 的编码区，后续发送复用。每次编码前清除长度和失败标志，非法帧不发送。返回时没有异步引用，队列已满仍返回 Full。`encode`、日志和重放窗口各自持有字节。预热发送测试只覆盖已经构造好的消息，不包含组装输入、持久化、接收和验证。

## Runtime Master 与 CPU 域

部署要求固定存储卷时，serve_cpu 的 required_volume 取自独立见证记录，禁止为零，必须同时提供回执目录。工作进程在 Register、Ready、处理 Activate 和续期时用已加锁的目录描述符核对[卷配置与身份](PLATFORM.zh-CN.md)。Register、Load、Ready 使用 AND v2，在发送时刻后新增 64 位大端卷标识。受控 Activate 和 Renew 使用 AND v3，在卷标识后增加独占截止时刻 valid_until，Activate 另带绝对激活时刻。两端须一起升级，受控工作进程拒绝没有期限的激活。Progress、Drained、Stop、Stopped 和历史回执仍是 v1。未配置的普通 CPU 模式保持原有协议。

[入口](../include/andormu/edge/runtime.hpp) · [实现](../src/runtime.cpp) · [双进程与多域测试](../tests/runtime.cpp)

1. 从单线程父进程为每个域创建通道和进程。调用方负责分发本地 Graph、Plan、回调和输入，关闭多余 FD 并 waitpid。每个子进程只持自己的数据依赖。切片必须独立可校验，共用窗口起点，不共享任务 ID 或 CPU lane。跨进程不传内存布局、载荷或命令地址。
2. 子进程调用 serve_cpu，发送 Register。RuntimeMaster::run 核验预置身份与切片指纹，拒绝最大回执无法编码的计划，发 Load。LocalScheduler 验图、检查注册表、创建所有线程，等它们就绪才发 Ready。Master 收齐后发布同一未来 steady_clock 绝对微秒时刻。未收到或收到时已经错过边界则拒绝执行。
3. 激活后仍由本地调度。派发线程在锁外发送每个实例的 Progress，Master 按实例去重，核对时刻、终态和错误码。它在每条 lane 独立重建连续水位，按已确认的成功回执和历史输入重做冻结。只有实际完成并及时登记的版本可以证明消费，单独匹配输入名不足以确认。delivery_us 含编码、套接字传输、唤醒及接收处理。started − planned 为启动偏差。两者均为主机观测值。只有本地排空、join 并上报 Drained 且 Master 收全终态才会收到 Stop，再由本地回复 Stopped。
4. timeout 是等待新增进展的上限，须覆盖本次工作负载的静默期。重复包不重置该期限。激活后工作进程在每次派发前检查控制通道，静默等待期间以 10 ms 为最长计划检查间隔。控制通道失联、非法消息或发送满时停止新增交接，保留本地报告并排空已交接工作。实际检查延迟受操作系统调度和同步写入影响。部分激活、超时或退出都不能证明未决工作已释放。单次 `RuntimeMaster::run` 不自动恢复或重发。CPU 流服务可显式启动独立备用 Master，通过 [follow_stream](OPERATORS.zh-CN.md#连续跟随) 在同一次 Linux 启动内接续已确认排空的检查点。
5. 需要事后对账时，为 Master 和每个工作进程分别配置独立持久目录。Master 发 Activate 前同步激活清单。工作进程发回执前同步本域原包。同步耗时计入启动提前量和运行预算。通道中断后可从落盘回执重建历史，不能重新执行回调。

Runtime Master 已检查就绪的通道用零超时直接执行非阻塞收包。空队列返回 `Timeout`，对端关闭后仍先消费已排队的完整包，随后返回 `Lost`。长度、截断、PID 和 UID 检查保留。进展包按输入数量一次预留绑定空间，解码端还要求剩余字节足以表示对应数量的非空端口和实例名。

Master 在各域计划独立校验之后，为当前窗的每个 `boundary.remote` 条目确定唯一的其他域生产者。核对输出类型、计划完成时刻及校验器推导的采样时刻、时钟代次和标定版本。缺少生产者或元数据不符时，在授权前拒绝整组。规划线程不查询实时发布。排空后仍按绑定核对生产者成功回执、完成时刻及共享池发布事实，无需逐项搜索所有域。跨窗历史继续走 `boundary.outputs`。

`StreamHooks::audit_bindings` 额外记录同域输入和冻结时首个缺失端口，含跨窗绑定。仅此类 Progress 使用 AND 版本 5，在空消费清单后编码非空端口。要求 Rejected、MissingInput、没有开始和结束时间。Master 核对端口属于原计划，并对重复回执比较端口。该字段仅供诊断，不证明消费、完成或发布。其他报文保持原格式。启用前须重编译进程双方和调用方。

## 跨进程时间事件

CPU 的 `min_execution_us` 与可选的 [CPU 准入参数](CPU_EXEC.zh-CN.md#可选-cpu-准入)参与切片指纹。Start 事件的界限为首个禁入微秒，Master 同样用该界限复核实际启动时刻。Progress 错误表末尾追加 Capacity，表示启用准入后在交接前拒绝。该终态无开始、完成或输入快照，不能发布输出。Master 可以校验配置和回执形态，无法从单条终态回执独立证明当时有多少在途任务。需要一起升级两端才能启用该配置。

[工作进程与 Master](../src/runtime.cpp)共同使用展开后各实例的[超时策略](CPU_EXEC.zh-CN.md#超时策略)。在 Linux 上同时升级两端。serve_cpu 自动启用时间事件。RuntimeMaster::run 的第五个参数为可选的 TimingObserver。即使省略观察者，Master 仍会校验事件并执行策略。观察者在监督线程上同步调用，只应将事件复制到有界缓冲区，不得阻塞或抛出异常。

```cpp
auto report = master.run(std::move(domains), timeout, lead, activation_directory,
    [&](const ipc::Slice& slice, const TimingEvent& event) {
        // Record the domain, boot identity and first observation together.
        record_timing(slice, event);
    });
```

1. AND v4 的 Timing 包只从工作域发往 Master，沿用同一有序通道和内核凭据。头部保留 v1 的九个整数。事件有独立的连续序号和去重窗口，从 1 开始。载荷为任务与通道名、约束、动作、输出状态、标志、可选端口名、边界与首次观测值。标志最低两位依次表示工作尚未回执、含端口。枚举及标志各一字节，时间为大端 64 位微秒。见[编码](../src/ipc.cpp)。
2. [核验](../src/runtime_timing.cpp)先检查激活区间、切片、任务、通道、动作与边界。需要输入时按已确认的上游输出重做冻结。禁止跨代、缺号、越界枚举、冲突重发、错误端口、终态后的新告警或未来的工作时间。跨过两条完成边界时必须先报告预算。Master 把核验通过的事件按任务存到 `DomainReport::timing`，同一约束只通知一次。最终 Progress 必须与观察到的越界、完成时刻和发布状态一致。
3. warn 和 drop 保持监督。degrade 设置触发域的 degraded 标记，跳过该域明确可省略的后续任务。stop 使 Master 在通知观察者前撤销本次运行许可，返回 `Status::Timeout`、`SupervisionFault::TimingStop` 和 failed_domain，并关闭本次部署的全部工作通道。其他域检测到失联后不再派发。已交接工作仍须排空，未收到的终态保持未确认。上层仍需回收子进程，设备操作仍需独立的完成或隔离证据。
4. 时间事件不推进 confirmed 和资源水位，不延长进度期限或租期。重复事件不构成进展。队列满或时间事件发送失败时工作域关闭通道并停止新增交接。事件不等待回执日志写盘，独立序号不占用原有的持久回执序号。重启后仅按已有日志核对终态，不重建在途告警、首次观测时间或实时降级状态。历史回执不能证明本次监督成功。

启用 end_to_end_us 后，预算、任务期限和端到端期限可分别越界。两条硬期限无固定先后，均含右端点。Master 复核计划边界、事件集合和回执。两条期限都错过时回执标为 Deadline，两条事件各自记录。新增线码位于原有线码之后，使用新约束时需同时更新主从双方。

[真实进程测试](../tests/runtime_timing.cpp)覆盖阻塞回调、端到端超期、跨域停止、端口截止、输出丢弃、恢复、重复、缺号、策略不符及回执冲突。

## 启动准入

[StartupGate](../include/andormu/edge/admission.hpp) 用于旧 GPU 域保持独占隔离时启动 CPU 工作。普通 RuntimeMaster(run) 继续提供不带平台校验的 CPU 参考模式。部署必须选择受控构造函数，拒绝后不得自动改用普通模式。

1. 分别给 Master 与独立监督进程预置 StartupPolicy，含唯一的 NVIDIA 功能清单、[独立保存的存储试验回执](PLATFORM.zh-CN.md)和完整切片集合。每个切片指定 RunId、域号、启动号与计划指纹。只支持同一已验证卷上的独立日志目录。试验正文须覆盖激活清单和每个域最大回执镜像，含排空和停止消息。试验条件与延迟预算由部署方单独批准。
2. 创建独立私有通道，关闭多余端点。用 `RuntimeMaster(run, StartupGate{policy, trial_directory, supervisor_pid, std::move(channel)})` 构造一次性实例。run 必须指定激活目录。各 serve_cpu 必须指定独立回执目录和 required_volume。Master 在 Load 前核对计划、实际激活目录卷标识和跨启动试验读回。收齐绑定同卷的 Ready 后再次验证存储。任一处失败均不派发 Activate。
3. 监督进程在完成经批准的[复位验证](PLATFORM.zh-CN.md)且仍持有独占权时调用 `supervise_runtime(channel, master_pid, expected, guard, timeout)`。ADM v2 请求包含完整作用域、租期与 16 字节新随机数，双方核对内核凭据。按域号排序，拒绝缺失、重复、混合代次和超出单包的清单。监督端检查同一实例的进程归属、组和设备描述符、硬件身份与配置空间。每个 guard 只准入一次，后续复核不触发复位。原 authorize_startup 只处理首包，不能独立完成受控会话。
4. 核准后才选择未来时刻并持久化激活清单，发令前再检查监督通道。监督端函数返回时关闭专用通道，但须保持 guard 至受控移交。超时或失联不得重发。多进程派发可能部分到达。同步 I/O 无法通过 IPC 超时中断。
5. 查看 RuntimeReport 的 startup、storage 和 status。Policy、Storage、Workers、Supervisor 分别定位配置、介质、工作进程握手和监督核验。Admitted 只表示通过准入，仍需检查最终状态和各域回执。历史恢复仅重建已经记录的执行事实，不生成新的准入许可。

## 持续监督

1. StartupPolicy::lease 与工作进程 max_lease 默认 1 秒。由部署方独立配置，须覆盖激活提前量及验证成本。租期使用同一主机 steady_clock。首期从请求发出时起算。Master 在半个租期后发送下一个挑战，最多一个在途，优先处理监督通道事件。每次核对原随机数、单调序号、操作和发出时间以及发送者。监督端重新检查仍持有的独占设备，失败后不能再次开放。
2. 旧期限到达前收齐应答，Master 复查激活目录卷配置，再把新的绝对期限发给尚未排空的域。等待应答的耗时计入新租期。工作进程校验卷、连续序号、本地许可上限及旧期限。重复包不能延长期限。Master 暂停时，工作进程仍独立执行截止检查。已经交接的任务允许排空，未交接的任务取消。
3. 每域单独计时。timeout 须覆盖该域最长正常静默期，含启动等待。续期、重复回执及其它域的进度均不能延长本域期限。失联、无效证据或超时使 Master 关闭本次部署的工作通道。失败原因见 fault 与 failed_domain，renewals 只统计已向工作域下发的续期。
4. 收齐 Stopped 后再核对最终挑战。最终核验失败时即使历史日志完整，实时结果仍失败。停止回执只证明本地工作结束，不能证明设备排空、换代成功或重新取得准入。实际检测延迟受调度、同步存储和驱动阻塞影响，不能把租期当作硬件排空上界。

## 本进程的授权与设备占用

在 run 前取得 [master.permit()](../include/andormu/edge/permit.hpp)，将同一对象作为 GlobalScheduler::create 和 BufferPool::create 或 CudaPool::create 的最后一个参数。授权与池必须同属这次运行，RunId 相同也不能混用两个 Master 的许可。许可仅在原进程有效。未绑定的实例保留独立运行方式。被 VFIO 独占的设备仍须隔离，不能用此许可解锁。

Master 在独立线程运行。激活前许可为 Waiting，禁止消费授权、分配槽和导出设备池。激活后同时受监督租期和每个未停止域的进度期限约束。读取方可独立判定超时。故障、到期或正常收齐 Stopped 后永久转为 Revoked，最终复核期间也不开放。该时钟独立于计划的逻辑时钟。

Global Scheduler 下一次核对时在同一锁内隔离全部 lane，取消未消费的授权，Submitting 和 Submitted 转为 Unknown，不推进其释放水位。设备所有者在线程循环中调用 GpuExec::check_supervision，即使没有新命令也要检查。accept、submit、poll 和 cancel 会主动检查。排队中的票据解除占用，未决提交保留设备引用。已取得的指针、远端映射和已发出的内核仍须单独处理，只有已有的排空或隔离证据能结清占用。Master 不跨线程修改设备表或池。

## GPU 进程只读监督

在单线程阶段、fork 和 run 之前调用 `master.gpu_watch()`。同一 Master 重复取回相同的只读对象。不同实例即使 RunId 相同，随机生成的 16 字节标识也应不同。结果为空时停止受控部署。子进程不能使用继承的本地许可，也不能创建新观察对象。valid_until 返回当前有效期的绝对单调微秒数，尚未激活、撤销或超时均返回 0。

这条路径需要 Linux memfd、文件封印和无锁的 64 位原子访问。Master 通过同一共享页发布激活时刻和原子期限。可写映射标记为 MADV_DONTFORK，禁止新增可写映射及改变长度，建立只读映射后立即关闭描述符。只读映射经 fork 继承，控制通道不传描述符。观察对象不提供分配、授权、续期或重开入口。进程突然退出可能没有写入撤销值，使用方仍须检查命令通道和绝对期限。

## Master 重启后的 GPU 核对

在所有工作进程 fork 之后、首次借用缓冲槽和提交命令之前，为每个受管 lane 的新池配置 [GpuRecovery](RECOVERY.zh-CN.md)。跨进程导入方另用 [GPU v3](GPU_IPC.zh-CN.md) 独立目录。监督者按原 RunId 分别核对 CPU 域和 GPU 账本。CPU 的 Stopped 不能证明设备已排空，GPU 的 Drained 也不能替代 CPU 回执。任一未决访问、映射或业务引用都应继续隔离。禁止把旧的观察对象、工作进程号或历史水位当作新运行的许可。
