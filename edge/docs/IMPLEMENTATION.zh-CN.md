# Andormu Edge 详细设计与实现顺序

[交付清单与验收进度](DELIVERY.zh-CN.md)

[架构](DESIGN.zh-CN.md) · [协议场景](TRACES.zh-CN.md) · [参考实现决策](../adr/0003-static-reference.md) · [GPU 跨启动恢复决策](../adr/0004-gpu-cold-recovery.md)

## 应用接入边界

应用经 [C++ SDK](OPERATORS.zh-CN.md#独立构建与线程部署) 注册算子并定义数据类型。DAG 文件连接端口，Deployment 文件把节点分配到工作线程，Linux 多进程部署再按 Processes 文件分组。自动驾驶是应用之一，车辆数据和 GNSS 优先顺序等选择留在应用配置中。框架不得按应用或算子名称作特殊调度。参见[决策 0006](../adr/0006-dag-application-sdk.md)。

## 首个可运行目标

开发机接受周期模板或已经展开的有限 DAG。模板按声明生成固定资源顺序和精确输入版本。编译器给出计划或带对象身份的错误。模拟器只在计划时刻尝试执行，生成输入快照、执行与释放事实。第一批实现先验证规则能否组合起来，不测量目标硬件的最坏执行时间。

| 开发单元 | 输入 → 产物 | 验收与后续依赖 |
|---|---|---|
| [Graph IR 与编译器](GRAPH_COMPILER.zh-CN.md) | Graph → Plan 或 Diagnostic | 输入声明重排不影响时刻。加入资源边后的环、错误端口、版本不一致、不可行窗口均需拒绝 |
| [输入选择与时间契约](TIMING_INPUTS.zh-CN.md) | 已绑定的输入与登记事实 → 完整 Snapshot 或拒绝原因 | D−1、D、D+1，跨频率、年龄、偏差、时钟和标定。编译和运行共用纯校验函数 |
| [资源与执行](RESOURCE_EXECUTION.zh-CN.md) | 单域提交、撤销、完成 → 连续释放水位 | 覆盖连续撤销、乱序和重复回执。在途任务阻断后继 |
| [虚拟执行](SIMULATOR.zh-CN.md) | Plan 与实际耗时 → 有序 Trace | 不用未来耗时做调度。比较正常、缺失、超期、取消及输入次序扰动 |
| [周期展开与计划校验](PERIODIC.zh-CN.md) | 模板、初值、窗口 → 展开图与计划校验结果 | 逐窗口检查跨界输入与资源占用。无限周期不变量仍待证明 |
| [进程与线程](RUNTIME.zh-CN.md) | 计划切片与域身份 → CPU Exec 实际回执 | 先单进程、再双进程。注入重复、卡顿、失联、队列满。保留虚拟后端作为对照 |
| 设备与内存 | 加载清单、共享池、Stream → 匹配代次的完成凭据 | 首先单一提交域。验证跨流汇合、过期隔离与内存归还，再开放多进程 GPU |
| [模式与恢复](MODES.zh-CN.md) | 模式请求、边界状态 → 激活决定 | 证明接管前提、状态继承和容量。未经验证的路径保持关闭 |
| 可选优化 | 已验证的静态基线 → 候选动态计划 | 先在原预约内提前派发，再做增量修复，最后评估滚动优化。任何优化都应独立开关 |

## 对应源码

在 `edge/` 下按[构建说明](../README.md)运行。使用 [Graph](../include/andormu/edge/graph.hpp) 组装输入，调用 [compile](../include/andormu/edge/compiler.hpp) 获取只读计划。保存编译结果的生命周期，检查 `std::get_if<Diagnostic>` 后再读取计划。对同一计划多次调用 [simulate](../include/andormu/edge/simulator.hpp) 时，每次调用独立分配事件队列和资源账本。调用方不得保留已销毁 Plan 内的槽引用。

| 单元 | 代码 | 回归测试 |
|---|---|---|
| 输入与资源 | [inputs.cpp](../src/inputs.cpp) · [timeline.cpp](../src/timeline.cpp) | [contracts](../tests/contracts.cpp) |
| 有限图编译 | [compiler.cpp](../src/compiler.cpp) | [compiler](../tests/compiler.cpp) |
| 静态执行 | [simulator.cpp](../src/simulator.cpp) | [simulator](../tests/simulator.cpp) · [multirate](../tests/multirate.cpp) |
| 周期展开 | [periodic.cpp](../src/periodic.cpp) | [periodic](../tests/periodic.cpp) · [multirate](../tests/multirate.cpp) |
| 独立校验 | [validator.cpp](../src/validator.cpp) | [validator](../tests/validator.cpp) |
| [CPU 运行时](CPU_EXEC.zh-CN.md) | [cpu.cpp](../src/cpu.cpp) · [线程启动校验](../src/cpu_schedule.hpp) | [cpu](../tests/cpu.cpp) · [cpu_parallel](../tests/cpu_parallel.cpp) · [cpu_schedule](../tests/cpu_schedule.cpp) |
| [单通道唤醒](CPU_EXEC.zh-CN.md#本地单通道源任务) | [负载对照](../benchmarks/cadence/README.zh-CN.md#负载下的周期抖动) | [cpu_direct](../tests/cpu_direct.cpp) · [cpu_allocations](../tests/cpu_allocations.cpp) · [cpu_handoff](../tests/cpu_handoff.cpp) |
| [本地回执与多通道调度](CPU_EXEC.zh-CN.md#本地回执回收) | [自适应等待](../src/cpu_wait.hpp) · [配对测量](../benchmarks/cadence/groups.py) | [cpu_group](../tests/cpu_group.cpp) · [重载对照](../review/PRESSURE.zh-CN.md) · [回执延迟与调度锁](../review/RECEIPT_LATENCY.zh-CN.md) |
| [调度器与工作线程分别计时](CPU_EXEC.zh-CN.md#分别配置调度与工作线程的提前量) | [错开唤醒的部署](../applications/autodrive/deployment-staggered.yaml) · [计划指纹](../src/identity.cpp) | [直接等待与阻塞回调](../tests/cpu_direct.cpp) · [领命延迟、错槽和抖动](../review/WAKE_JITTER.zh-CN.md) |
| [按调度偏差调整唤醒](CPU_EXEC.zh-CN.md#根据调度偏差调整唤醒) | [压力感知部署](../applications/autodrive/deployment-pressure.yaml) · [切换记录校验](../tools/qualification_report.py) | [负载切换](../benchmarks/cadence/pressure.py) · [轻载和重载对照](../review/WAKE_PRESSURE.zh-CN.md) |
| [轮询名额与饥饿](CPU_EXEC.zh-CN.md#轮询名额与饥饿) | [按参与份额分配](../applications/autodrive/deployment-fair.yaml) · [名额申请与归还](../src/cpu_wait.hpp) | [同步申请与多频率轮换](../tests/cpu_group.cpp) · [分配误差、错槽与 CPU 占用](../review/WAKE_FAIRNESS.zh-CN.md) |
| [短轮询与节点抖动](CPU_EXEC.zh-CN.md#根据调度偏差调整唤醒) | [共享 CPU 部署](../applications/autodrive/deployment-short-poll.yaml) · [逐节点测量](../benchmarks/cadence/groups.py) | [Mock 输出分配](../tests/mock_allocations.cpp) · [IMU、车辆状态与控制实测](../review/PREEMPTION.zh-CN.md) |
| [按压力扩展轮询](CPU_EXEC.zh-CN.md#根据调度偏差调整唤醒) | [候选部署](../applications/autodrive/deployment-pressure-poll.yaml) · [并发上限](../src/cpu_wait.hpp) | [常态与压力切换](../tests/cpu_group.cpp) · [配置对照](../tests/cadence_groups.py) · [时限与监督复核](../review/PRESSURE_POLL.zh-CN.md) |
| [CPU 准入与执行预算](CPU_EXEC.zh-CN.md#可选-cpu-准入) | [静态容量](../src/cpu_admission.hpp) · [部署示例](../applications/autodrive/deployment-limited.yaml) | [跨进程过载](../tests/dag_trial.py) · [轮询机会与容量实测](../review/CPU_CAPACITY.zh-CN.md) |
| [端到端时限与监督](RUNTIME.zh-CN.md#跨进程时间事件) | [时限事件](../src/cpu_timing.hpp) · [Master 复核](../src/runtime_timing.cpp) | [timing_events](../tests/timing_events.cpp) · [runtime_timing](../tests/runtime_timing.cpp) |
| [YAML GPU 负载](QUALIFICATION.zh-CN.md) | [CUDA 与 GPU Exec](../tools/cuda_workload.cpp) | [dag_trial](../tests/dag_trial.py) |
| [跨框架周期测量](../benchmarks/cadence/README.zh-CN.md) | [依次运行](../benchmarks/cadence/compare.py) | [cadence](../tests/cadence.py) |
| [进程与 IPC](RUNTIME.zh-CN.md) | [runtime.cpp](../src/runtime.cpp) · [ipc.cpp](../src/ipc.cpp) | [runtime](../tests/runtime.cpp) · [ipc](../tests/ipc.cpp) |
| [启动准入](RUNTIME.zh-CN.md) | [admission.cpp](../src/admission.cpp) | [admission](../tests/admission.cpp) |
| [持续监督](RUNTIME.zh-CN.md) | [runtime.cpp](../src/runtime.cpp) · [admission.cpp](../src/admission.cpp) | [supervision](../tests/supervision.cpp) |
| [运行时回执对账](RECOVERY.zh-CN.md) | [receipts.cpp](../src/receipts.cpp) · [reconciliation.cpp](../src/reconciliation.cpp) | [reconciliation](../tests/reconciliation.cpp) |
| [进程退出与回执恢复](RECOVERY.zh-CN.md) | [journal.cpp](../src/journal.cpp) | [recovery](../tests/recovery.cpp) |
| [全局授权](RESOURCE_EXECUTION.zh-CN.md) | [global.cpp](../src/global.cpp) | [global](../tests/global.cpp) |
| [GPU 执行](GPU_EXEC.zh-CN.md) | [gpu.cpp](../src/gpu.cpp) | [gpu](../tests/gpu.cpp) |
| [GPU 崩溃对账](RECOVERY.zh-CN.md) | [gpu_recovery.cpp](../src/gpu_recovery.cpp) | [gpu_recovery](../tests/gpu_recovery.cpp) |
| [GPU 跨启动核对与结清](RECOVERY.zh-CN.md) | [gpu_recovery.hpp](../include/andormu/edge/gpu_recovery.hpp) | [gpu_power](../tests/gpu_power.cpp) |
| [独立 GPU 见证账本](RECOVERY.zh-CN.md) | [gpu_witness.cpp](../src/gpu_witness.cpp) | [gpu_witness](../tests/gpu_witness.cpp) |
| [独立 GPU 见证服务](../review/GPU_WITNESS.md) | [gpu_witness_client.hpp](../include/andormu/edge/gpu_witness_client.hpp) · [gpu_witness.cpp](../examples/gpu_witness.cpp) | [witness_tls](../tests/witness_service.py) |
| [双机账本时延试验](../review/GPU_WITNESS.md#measure-journal-and-witness-latency) | [witness_trial.cpp](../examples/witness_trial.cpp) | [witness_trial](../tests/witness_service.py) |
| [跨进程持久化解除映射](GPU_IPC.zh-CN.md) | [gpu_ipc.cpp](../src/gpu_ipc.cpp) | [gpu_crash](../tests/gpu_crash.cpp) |
| [可选 CUDA](GPU_EXEC.zh-CN.md) | [cuda.cpp](../src/cuda.cpp) | [cuda](../tests/cuda.cpp) |
| [缓冲池](BUFFER_POOL.zh-CN.md) | [pool.cpp](../src/pool.cpp) | [pool](../tests/pool.cpp) |
| [跨进程 GPU](GPU_IPC.zh-CN.md) | [gpu_ipc.cpp](../src/gpu_ipc.cpp) | [gpu_ipc](../tests/gpu_ipc.cpp) · [gpu_supervision](../tests/gpu_supervision.cpp) |
| [专用 NVIDIA 设备复位验证](PLATFORM.zh-CN.md) | [pci_reset.cpp](../src/pci_reset.cpp) | [pci_reset](../tests/pci_reset.cpp) |
| [可选 CUDA IPC](GPU_IPC.zh-CN.md) | [cuda.cpp](../src/cuda.cpp) | [cuda_ipc、cuda_queued、cuda_supervision、cuda_completion、cuda_durable 与 cuda_durable_power](../tests/cuda_ipc.cpp) |
| [故障与切换预算](MODES.zh-CN.md) | [modes.cpp](../src/modes.cpp) | [modes](../tests/modes.cpp) |
| [分区状态与联动提交](MODES.zh-CN.md) | [state.cpp](../src/state.cpp) | [state](../tests/state.cpp) |
| [模式切换与授权代次](MODES.zh-CN.md) | [transition.cpp](../src/transition.cpp) | [transition](../tests/transition.cpp) |
| [Linux 仲裁进程](MODES.zh-CN.md) | [arbiter.cpp](../src/arbiter.cpp) | [arbiter](../tests/arbiter.cpp) |
| [持久化与恢复](RECOVERY.zh-CN.md) | [durable.cpp](../src/durable.cpp) | [durable](../tests/durable.cpp) |
| [NVMe 与 ext4 验证](PLATFORM.zh-CN.md) | [storage.cpp](../src/storage.cpp) · [storage_trial.cpp](../src/storage_trial.cpp) | [storage](../tests/storage.cpp) |
| [掉电后的授权恢复](RECOVERY.zh-CN.md) | [power.hpp](../include/andormu/edge/power.hpp) · [arbiter.cpp](../src/arbiter.cpp) | [power](../tests/power.cpp) |
| [终态检查点](RECOVERY.zh-CN.md) | [checkpoint.cpp](../src/checkpoint.cpp) | [checkpoint](../tests/checkpoint.cpp) |
| [可选 CUDA 进程恢复](RECOVERY.zh-CN.md) | [checkpoint.cpp](../src/checkpoint.cpp) · [cuda.cpp](../src/cuda.cpp) | [cuda_recovery](../tests/cuda_transition.cpp) |

## 下一开发单元的接口

当前 Linux 主机基线为 Runtime Master 与独立的 CPU 执行进程。按 README 构建并运行全部测试。用 [CPU 示例](../examples/cpu.cpp)核对输入版本与实际时间，进程对照测试另行报告通信延迟。真实设备、主机与受控时钟的证据分别记录。

Global Scheduler 已覆盖静态预约、连续释放和撤销。单一提交域的 GPU Exec 已接入受控后端和可选 CUDA 后端。有界缓冲池支持消费引用回收、设备访问登记和失联隔离。Linux 单卡单导入者使用独占交接，支持[旧代封锁与共同边界激活](MODES.zh-CN.md)、[独立通道对账和受管子进程强制隔离](GPU_IPC.zh-CN.md)。

[掉电恢复](RECOVERY.zh-CN.md)核对旧仲裁记录、封存的 GPU 终态和 CPU 历史。主机回归模拟旧启动身份和存储中断。CUDA 回归实际终止受管导入者，并独立验证新上下文加载旧状态。[平台工具](PLATFORM.zh-CN.md)覆盖独占 NVIDIA VFIO 功能复位验证与 ext4 直连 NVMe 试验。仍须在目标台架验证实际复位范围、物理断电一致性和存储延迟上界。

## 依赖方向

```mermaid
flowchart TD
    E["Periodic expansion"] --> G["Graph"]
    G --> C["Compiler"]
    I["Snapshot validation"] --> C
    C --> P["Immutable plan"]
    G --> A["Plan validation"]
    P --> A
    A --> R["Reference runtime"]
    A --> L["Local Scheduler"]
    L --> C1["CPU workers"]
    I --> L
    W --> L
    I --> R
    W["Resource timeline"] --> R
    R --> T["Trace"]
    F["Injected outcomes"] --> V["Virtual Exec"]
    R --> V
    V -->|completion| R
```

编译器拒绝的是当前声明的计划。运行期发现超预算时应保留发生过的执行事实和实际占用。禁止将模拟失败改写成编译失败。测试依赖行为和结构化错误码，不依赖文案或容器遍历顺序。

## 扩展约束

- 第一版按完整实例路径和固定源 ID 输入，禁止隐式 latest 或猜测缺失初态。设备描述、模板展开和外部序列化各自作为适配层，不能改变输入选择语义。
- 业务边只由图定义决定。资源边只约束执行顺序。取消了资源前驱不等于取消数据消费者以外的任务。
- 生产环境的 Session、启动身份、授权代次及重发窗口仍遵守架构第 4、8、13 节。主机参考实例只运行一个会话，禁止将内部下标作为跨进程凭据。
- 保持测试分层。纯规则、虚拟时钟、真实进程、目标设备分别出具证据。修改规则时同时更新场景、代码和断言。
