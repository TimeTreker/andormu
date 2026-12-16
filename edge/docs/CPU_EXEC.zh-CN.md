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
- 调度器与虚拟后端共用 [freeze](../src/freeze.hpp) 和 resolve。登记时间为完成回执投递时刻加声明的传输成本。输入年龄、可见性、截止和最大偏差均以计划冻结点检查。迟醒不会扩大候选集合。若业务关心实际开始到执行器输出时的年龄，须另加物理时效检查。
- 前序水位不足或实际物理释放晚于本次计划开始，当前实例拒绝。派发和工作线程各自检查预约右端。只允许在 [start,finish) 内开始，已过期的槽不会补跑。latest_start 只用来分析，当前策略无法承诺迟醒后仍有完整预算。
- 成功交接后不可取消。回调在调度锁外执行。工作线程重新取得锁并投递回执时记录 finished，含返回值封装和等锁开销。只有活动命令地址相同、状态为 HandedOff 且 Timeline 接受该序号，调度线程才能推进水位。该身份只在本对象内有效。
- 记录中的 decision、dispatched、started、finished、retired 可分别定位调度迟醒、交接等待、执行占用和回执处理延迟。缺失时间表示相应阶段没有发生。工作线程拒绝过期命令时会投递回执，started 为空。overrun 表示回执晚于预约结束。超过任务 deadline 的输出不得发布。

## 时间与停止

### 可选的工作线程提前唤醒

`CpuProgram::wake_ahead_us` 默认为 0。单调时钟允许配置 1 到 1000 微秒，手动时钟拒绝非零值。调度器等待下一组同刻预约时，可提前通知该组空闲线程。若已经到达计划时刻，直接走正常派发。没有等待间隙的首组任务通常收不到提示。

工作线程收到提示后放开调度锁，短暂轮询提示标志。x86-64 采用 PAUSE，其他架构调用 `std::this_thread::yield()`。提示最迟在发出后两倍提前量到期，线程恢复运行后会检查时钟。原子标志只控制这一段等待，实际命令、回执和关闭状态仍在原互斥锁内处理。提示既不占用资源序号也不携带输入。调度器在提示后重新读取时钟并检查监督许可，到原计划时刻才允许冻结输入和派发。取消的槽不会执行回调。

该策略增加 CPU 调度和唤醒开销，可能加重争用。它不设置实时优先级、不调整进程亲和性，也不延长预约。应通过[配对测量](QUALIFICATION.zh-CN.md)评估收益。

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

此实现仍在主机上动态分配对象、持有整个窗口的结果并使用互斥锁。容量限制约束实例和工作线程数量，不限制任意载荷的字节数。线程没有绑定物理核心，没有实时优先级、硬件隔离、设备超时恢复或车端最坏时延证明。
