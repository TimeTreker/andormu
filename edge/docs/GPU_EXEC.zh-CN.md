# 单提交域 GPU Exec

[全局授权](RESOURCE_EXECUTION.zh-CN.md) · [接口](../include/andormu/edge/gpu.hpp) · [实现](../src/gpu.cpp) · [受控回归](../tests/gpu.cpp)

每条受管 GPU lane 由同一进程的单个 GpuExec 串行调用后端，所有权与时钟来自 GlobalScheduler。调用方保持两者存活至全部查询结束，并在未决故障时保留设备上下文和相关内存。主机实现允许按有限计划动态分配，每实例至多一个命令、一个冻结快照和一个回执。每个 lane 一次最多一个在途设备任务。

1. accept 核对完整 Grant、所有者、非零 attempt 和 dispatch、已装载算法与精确输入。按原逻辑 start 调用 resolve。同域输入须有已完成的本地回执，核对原始 Stamp 并拒绝早于完成加传输的登记。其它输入由受信本地数据路径提供。相同命令重传读回当前状态，同实例换命令、复用命令号或篡改输入拒绝。接收不消费额度。
2. submit 进入全局串行裁决。前序未释放或尚未到 E 时保持 Accepted，调用方须在有效窗口内等待对应事件再尝试。超过 L 或达到 X 则永久关闭。取消只能在消费前获胜。消费后即为 Submitting，不能把驱动异常当成未提交。
3. 后端 enqueue 成功表示设备命令和覆盖所有流的完成凭据均已记录，才能报告 Submitted。Ticket 中的运行、lane、槽代次、尝试和命令共同标识唯一事件。poll 只查询同一已提交命令。Pending 保留占用。只有 Complete 或明确已排空的 FailedAndDrained 允许退休。部分提交、记录或查询错误均进入 Unknown 并隔离，禁止重试和复用。
4. receipt 区分提交与观察完成时刻，overrun 比较实际占用与预算。超期 Late、失败 Failed 或隔离后的完成 Isolated 只结清设备占用。Completed 也只表示执行成功，实际数据发布与跨进程引用另需数据运行时。应用不可将排空推断为下游已读。

后端只允许受控插件。单写入口不能防止其它进程、线程或库绕过约束。缺少硬件排他和外部隔离证明时不支持故障后的同设备接管。
