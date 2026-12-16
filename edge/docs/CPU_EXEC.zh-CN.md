# 单进程 Local Scheduler 与 CPU Exec

[开发顺序](IMPLEMENTATION.zh-CN.md) · [接口](../include/andormu/edge/cpu.hpp) · [实现](../src/cpu.cpp) · [示例](../examples/cpu.cpp)

## 运行入口

在 `edge/` 下构建，运行 `./build/edge_cpu`。示例把 10 Hz 采样任务和 20 Hz 计算任务绑定到两个 CPU 工作线程。正常输出的四次消费依次读取 sample/0、sample/0、sample/1、sample/1，计算值为 10、10、20、20。程序同时打印计划时刻、实际启动偏差和完成时刻。

1. 用 expand 或手工方式得到 Graph，再调用 compile。保留原图用于独立检查。
2. 在 CpuProgram 显式声明 CPU lane 集合。为每个完整实例 ID 注册回调。可将同一算法函数绑定到多个实例。运行时只认这些声明，不根据 lane 名推断硬件类型。设备工作、异步提交和插件装载尚未接入。
3. 输入为带有只读 Slot、Snapshot 和端口到 CpuValue 映射的 CpuCall。回调同步返回非空 std::any。上下文引用只在回调期间有效。需要保留输入时复制 shared_ptr，任何间接引用也必须遵守不可变约定。图上的类型名只检查连线，实际 C++ 类型由回调双方约定。示例使用 std::any_cast。回调从多个 lane 共享可变状态时需自行同步。
4. 非零窗口要为每个导入版本提供对应的不可变载荷，键与 BoundaryState.outputs 一致。传入的图版本、历史时间、类型和载荷真实性由调用方保证。
5. LocalScheduler 持有图、计划和回调注册表。run 在调用线程调度，单次使用。控制方法可以从另一个线程调用。必须在 run 返回且控制调用结束后再销毁调度器。不要在工作线程里等待依赖自己的任务。

装载时先独立校验原图、边界与计划，再检查 CPU 声明、回调、导入和容量。默认最多 16 个工作线程和 100000 个任务，可通过 CpuProgram 改小或改大。装载失败返回 Diagnostic，不启动业务回调。成功返回 CpuReport，每个槽一条终态记录，按计划开始和 ID 排列。**拿到报告仍需逐项检查 outcome。** 同刻的独立任务在操作系统上的真实运行顺序允许不同。

## 调度与执行

每个活跃 lane 一个常驻工作线程、一个派发位置和一个预留回执位置。调度器独占 Timeline、任务状态和可消费结果表。命令数组在派发前固定地址，绑定本次计划内的实例、lane、序号和回调。工作线程不得写调度账本。

```mermaid
sequenceDiagram
    participant S as Local Scheduler
    participant L as Lane mailbox
    participant W as CPU worker
    participant F as Callback
    S->>S: Validate plan and freeze inputs
    S->>L: Claim slot and publish command
    L->>W: Wake
    alt Within reservation
        W->>F: Invoke outside lock
        F-->>W: Value or failure
    else Too late
        W->>W: Skip callback
    end
    W->>L: Post receipt
    L->>S: Wake
    S->>S: Match command and retire
```

- 调度器按计划时间和实例 ID 顺序处理，先消费已交付回执，再检查当前预约。没有可推进工作时用条件变量等待。收取回执的成本与活跃 lane 数有关，单轮扫描所有 lane。没有全图重排。
- 调度器与虚拟后端共用[登记计算](../src/freeze.hpp)和 resolve。登记时间为完成回执投递时刻加声明的传输成本。输入年龄、可见性、截止和最大偏差均以计划冻结点检查。迟醒不会扩大候选集合。若业务关心实际开始到执行器输出时的年龄，须另加物理时效检查。
- 激活前绑定每次调用的通道、状态和生产者地址，准备端口表、登记数组、结果元数据和独立的 std::any 共享存储。已规范排序的输入直接逐项校验，公开接口仍接受乱序输入。冻结时先检查生产者是否已发布非空值，才读取登记事实。失败、过期或取消的生产者不会因为有预留位置而变为可用。回执和回调保留的只读共享指针可以比调度器活得更久。
- 前序水位不足或实际物理释放晚于本次计划开始，当前实例拒绝。派发和工作线程各自检查预约右端。只允许在 [start,finish) 内开始，已过期的槽不会补跑。latest_start 只用来分析，当前策略无法承诺迟醒后仍有完整预算。
- 成功交接后不可取消。回调在调度锁外执行。工作线程重新取得锁并投递回执时记录 finished，含返回值封装和等锁开销。只有活动命令地址相同、状态为 HandedOff 且 Timeline 接受该序号，调度线程才能推进水位。该身份只在本对象内有效。
- 记录中的 decision、dispatched、started、finished、retired 可分别定位调度迟醒、交接等待、执行占用和回执处理延迟。缺失时间表示相应阶段没有发生。工作线程拒绝过期命令时会投递回执，started 为空。overrun 表示回执晚于预约结束。超过任务 deadline 的输出不得发布。

## 时间与停止

### 超时策略

[DAG 配置](../applications/autodrive/dag.yaml)在 `spec.timeout_policy` 声明默认值。每个节点可以用同名字段逐项覆盖。下面是局部示例，省略了周期、算子等其他字段。

```yaml
spec:
  timeout_policy: {budget: warn, missed_slot: drop, deadline: drop}
  nodes:
    monitor:
      timeout_policy: {budget: degrade, deadline: stop}
    statistics:
      skip_on_degrade: true
```

| 动作 | 违反约束时的行为 |
|---|---|
| `warn` | 仅允许用于 budget。按原有硬期限与输入契约判断结果能否发布 |
| `drop` | 禁止发布该次结果。对预算内启动、超预算但未超期限的有效返回值，记 Expired 和 Budget |
| `degrade` | 同时进入本次执行的降级状态。此后本域尚未派发且带有 `skip_on_degrade: true` 的实例取消，必需任务继续接受正常检查 |
| `stop` | 禁止该次结果，立即取消本次执行尚未交接的实例，等待已交接回调返回 |

默认 budget 为 warn，missed_slot、deadline、end_to_end、cutoff、visibility、age、skew 为 drop。禁止将硬约束改为 warn。未知动作、重复键、必需节点依赖降级时可跳过的节点均拒绝。声明变更参与计划校验和指纹，旧的默认配置保持相同指纹。虚拟执行也在越界时处理策略。

在任意节点上设置正整数 `end_to_end_us` 可限制从最早参与计算的源采样到当前节点完成的总时长。多路汇合取所有传递输入的最早时间戳，跨窗口使用已验证的历史输出。编译器拒绝不可满足的预约和时间溢出，并将最迟启动时刻约束传回上游。校验器独立重算。GPU 授权、完成和状态发布也受该期限约束。尚未启动的任务保留错槽、缺输入等原始原因。

例如[控制节点](../applications/autodrive/dag.yaml)沿用轨迹最大输入年龄 170000 微秒，另留 1000 微秒执行预算和 1000 微秒余量，设为 172000。该值用于演示，可在该节点加 `timeout_policy: {end_to_end: stop}`。qualify 记录 origin_us、end_to_end_us、end_to_end_deadline_us 和 end_to_end_misses。报告按绑定关系重算来源，列出最早采样到工作回执的 P99。模拟源使用逻辑采样时刻，测量范围不含真实传感器采集、回执后的交付或执行器响应。

降级和停止持续到本次 run 结束，不替换输入，不自动切换到另一张图。降级只跳过声明的可选工作，没有可选节点时仍记录降级状态。超预算后又超硬期限时分别执行两个动作，后续动作不能解除之前的处理。CpuReport 的 degraded、timing_stopped 记录是否触发过相关动作。已交接任务仍依各自的时间契约完成，释放水位只能由实际回执推进。

### 运行中报告时间约束

使用 [CpuHooks::timing](../include/andormu/edge/cpu.hpp) 注册时间事件观察者。调度器在互斥锁外调用它。观察者应快速复制事件并返回，不得阻塞、等待工作线程或抛出异常。启用观察或使用非默认策略时，单调时钟调度器会按最早的约束边界醒来。手动时钟下由 advance_to 触发检查。主机调度可能延迟发现，不能保证在越界的同一微秒发出通知。以下表格描述默认策略。

每个实例的每种约束最多通知一次。若工作线程先投递回执，调度器按实际投递时间判断，避免把回收延迟算成回调超时。若任务仍在执行，先报告越界，继续等待回执。警告不会提前释放资源、取消已交接的命令或改变已冻结的输入。正在执行的回调可能有自己的外部副作用，抑制调度器输出不能撤销这些副作用。

| TimingLimit | 触发条件 | 输出处理 |
|---|---|---|
| Start | 未启动且已到预约右端 | 不执行回调 |
| Budget | 已启动，完成时间或仍在执行时的观测时刻超过预约结束 | 给出警告，可能仍在执行。若未超期限则依原契约处理输出 |
| Deadline | 已启动且超过任务期限 | 禁止发布，仍须等待工作线程排空 |
| EndToEnd | 已启动且超过最早采样时刻加 end_to_end_us | 禁止发布，仍须等待工作线程排空 |
| Cutoff | 实际登记时间到达或超过端口截止 | 拒绝整组输入 |
| Visibility | 实际登记晚于冻结时刻 | 拒绝整组输入 |
| Age、Skew | 冻结时计算的年龄或偏差大于允许值 | 拒绝整组输入 |

事件包含任务、通道、相关端口、动作、边界值和首次观测值。年龄和偏差为时长，其余值为会话内绝对时间，均以微秒为单位。in_flight 表示交接后未收到回执。Pending 需要查阅后续终态，Published 表示已在调度器发布，Suppressed 表示当前结果不能发布。缺少输入与资源阻塞仍分别记录 MissingInput 和 Blocked。serve_cpu 通过[跨进程时间事件](RUNTIME.zh-CN.md#跨进程时间事件)接入 Runtime Master。

[回归测试](../tests/timing_events.cpp)令工作线程等待硬期限告警才返回，检查预算警告、期限错误、截止相等、启动边界、截止后抑制输出和去重。

### 可选的工作线程提前唤醒

`CpuProgram::wake_ahead_us` 默认为 0。单调时钟允许配置 1 到 1000 微秒，手动时钟拒绝非零值。调度器等待下一组同刻预约时，可提前通知该组空闲线程。若已经到达计划时刻，直接走正常派发。没有等待间隙的首组任务通常收不到提示。

工作线程收到提示后放开调度锁，短暂轮询提示标志。x86-64 采用 PAUSE，其他架构调用 `std::this_thread::yield()`。提示最迟在发出后两倍提前量到期，线程恢复运行后会检查时钟。原子标志只控制这一段等待，实际命令、回执和关闭状态仍在原互斥锁内处理。提示既不占用资源序号也不携带输入。调度器在提示后重新读取时钟并检查监督许可，到原计划时刻才允许冻结输入和派发。取消的槽不会执行回调。

该策略增加 CPU 调度和唤醒开销，可能加重争用。可独立设置下面的线程参数。应通过[配对测量](QUALIFICATION.zh-CN.md)评估收益。

### Linux 线程调度

默认继承运行环境，由内核选择 CPU。只在有测量依据时添加 Deployment 的 `spec.cpu`。下例仅调整调度线程唤醒精度和一个工作线程的调度策略，保留所有线程在允许集合内迁移的能力。

```yaml
  cpu:
    timer_slack_ns: 1
    workers:
      imu_io: {policy: rr, priority: 1}
```

`dispatcher` 和各 `workers.<lane>` 均接受 `cpu`（可选的逻辑 CPU 编号 0 到 1023）、`policy`（默认 other）以及 `priority`（other 必须为 0，fifo 和 rr 必须指定 1 到 99）。例如 `dispatcher: {cpu: 12}` 仅适用于启动线程允许使用 CPU 12 的主机。绑核不独占核心。timer_slack_ns 仅作用于调度线程，范围 1 到 1000000，不能保证唤醒时刻。

仅支持单调时钟。显式配置调度线程或 timer slack 时会创建私有调度线程，包括 arm、监督和观察者回调。各工作线程在调度线程改动前创建，空闲等待期间完成设置及回读校验。任何错误都会在 arm 或 Ready 之前停止启动，返回 WorkerUnavailable，不降级重试。调用线程设置不变。配置参与计划指纹，qualify 在摘要中记录已通过启动校验的配置。部署时应为系统服务和监督线程保留运行时间，避免高优先级忙等使其饥饿。可先用 other 测量，再在已有实时权限的专用主机验证实时策略。

使用 steady_clock 时，CpuHooks::supervise 在派发线程锁外检查是否仍允许工作。每次决策前和等待下一次检查时执行。拒绝或截止时刻已过时设置 supervision_stopped，取消未交接的槽并保留已交接任务的真实回执。回调必须有界，不可阻塞调度。手动时钟不接受这个钩子。

默认使用 steady_clock。所有工作线程就绪后，以窗口起点为逻辑时间原点。Manual 只用于可控测试，起始值是 boundary.at。advance_to 只接受单调推进，控制方用同步信号或 wait_terminal 等待目标事实后再推进时间。相同逻辑时间下的真实线程仍有竞争，测试应显式规定先后关系。

| 场景 | 行为 |
|---|---|
| 取消待派发任务 | cancel 返回 true。到达预约时关闭该槽。重复取消、未知任务和已交接任务返回 false |
| 上一任务未结束 | 该 lane 不排第二份命令。冲突实例以 Blocked 拒绝，前序尚未释放时水位不能跨过它 |
| 回调抛异常或返回空值 | 记录 CallbackFailed，不发布载荷。后继缺输入时拒绝，其它独立实例可以执行 |
| 超预算但仍在自身期限内 | 标记 overrun，继续按真实登记时间判断各条出边 |
| request_stop | 唤醒调度器，取消全部未交接任务，无需继续推进手动时钟。已经交接的命令排空后 join 所有线程 |
| 回调永久阻塞 | run 会等待。单进程不能强制回收未知执行状态，生产环境需要进程隔离与外部监督 |

## 验证与范围

[受控回归](../tests/cpu.cpp)覆盖时间边界、历史版本、迟醒、异常、取消、超期与停机。[并行回归](../tests/cpu_parallel.cpp)要求两个工作线程均进入回调后才能返回，再对照虚拟后端检查两路汇合。可使用以下命令重复测试。

```sh
ctest --test-dir build -R '^cpu' --output-on-failure
ctest --test-dir build -R '^cpu$' --repeat until-fail:100 --output-on-failure
```

预分配会增加启动时的内存和准备成本，尤其是长窗口和大量取消的场景。持有整个窗口的结果，容量限制约束实例和线程数量，不限制任意载荷的字节数。[分配回归](../tests/cpu_allocations.cpp)只检查内联整数载荷的正常执行路径。业务载荷、错误诊断、告警和观察者仍可能分配内存。线程调度配置无法提供硬件隔离或车端最坏时延证明。
