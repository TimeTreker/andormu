# Linux 有状态 CPU 服务

[SDK](../include/andormu/edge/stream_service.hpp) · [独立测试](../tests/stream_service.cpp) · [检查点协议](OPERATORS.zh-CN.md#有状态多进程恢复)

应用注册算子并提供载荷编解码器、状态格式身份和可选的业务对账函数。监督器负责运行一个多进程 DAG，在确认 Master 丢失后判断能否从上个检查点接续。此接口不需要 Mock 数据或测试宿主。

```cpp
#include <andormu/edge/stream_service.hpp>

using namespace andormu::edge;
Result<StreamServiceReport> serve(const Dag& dag, const OperatorRegistry& registry,
                                  const ProcessLayout& layout, const PayloadCodec& codec,
                                  RunId first, StreamCheckpoint state) {
    StreamServiceOptions options{std::move(state)};
    options.max_restarts = 2;
    options.progress_timeout = std::chrono::seconds(5);
    return supervise_stream(dag, registry, layout, first, 0, codec, std::move(options));
}
```

- 使用专用单线程 Linux 监督进程，保留默认 SIGCHLD，独占其子进程回收。运行期间临时接管孤儿后代，结束时恢复原设置。不要在多线程宿主或同时管理其他服务的进程里调用。每个 Master 有一个私有进程组。受信算子不得脱离该组、另行派生进程或更改回收和死亡信号设置。
- 使用已创建的受信私有检查点目录，首次运行不得有旧镜像。应用提供稳定的部署、数据格式和算子实现身份。所有算子都要支持 `Checkpointable`。外部副作用仍需应用自己的权威流水和围栏。监督器不能证明跨系统事务只执行一次。
- 首次启动使用传入的 RunId。每次自动接续将 session、master_boot、epoch 分别加一，version 从 1 开始。调用者为这次服务独占预留这些身份。默认不重启，区间溢出在启动前拒绝。服务进程自身重启后，调用方需分配新的独占身份，明确设置 `resume` 和已核对的 `expected`。
- 窗数为零时持续执行，直到 `stop` 在边界请求停止或发生故障。有限运行只执行剩余窗口。回调在 Master 中执行，跨进程状态通过检查点或独立控制渠道传递。进度超时从启动和每次提交回执起算，须覆盖整窗、规划、同步与回收开销。它独立于工作进程的协议超时和每个节点的执行预算。
- `retired` 在检查点提交并发送进度后触发。它接收原始绝对窗号和整窗报告，不持有跨 Master 的本地状态。拒绝或抛出异常会导致服务失败。返回报告累计本次调用提交的窗口数和任务数，不包含启动前的历史。

## 接续条件

```mermaid
flowchart TD
    A[Master 完成全域排空和检查点提交] --> B[监督器验证带发送者凭据的进度回执]
    B --> C{Master 如何结束}
    C -->|正常完成或请求停止| D[核对总数并返回]
    C -->|收到 SIGKILL| E[回收旧进程组]
    C -->|协议错误、超时或其他退出| X[报告失败并停止]
    E --> F{本轮有中间提交且仍有重启额度}
    F -->|否| X
    F -->|是| G{持久化状态与回执相同且下一窗未过期}
    G -->|否| X
    G -->|是| H[新 Master 获得独占租约并复查]
    H -->|状态、时间和对账通过| I[恢复算子和跨窗输入后按原时轴运行]
    H -->|任一失败| X
```

在途标记、未知提交、清理不完整、超过时限或最后一个窗口之后缺少正常终态，均不能根据更早的回执推断成功。故障时返回 Diagnostic，任何重新启动前仍须核对磁盘实际状态。该路径针对同一次 Linux 启动，受可用窗间余量约束。磁盘无缝热备、GPU 故障恢复和跨启动恢复另行验收。

## 失败与退出验收

| 触发条件 | 必须观察到的结果 |
|---|---|
| 第二窗执行中失去工作进程或 Master | 拒绝恢复，状态目录不能再给出第一窗的可用恢复点 |
| 业务对账不通过 | 不运行接替窗，保留原检查点与对账要求 |
| 观察者返回 false | 返回原始回调错误和原因，不消耗重启机会 |
| 观察者阻塞且进度超时 | 终止本次进程组并确认清理，清理无法证明时单独报告 |
| 最后一窗已提交但缺少正常退出 | 返回服务错误，不伪造完成或启动额外的窗口 |
| 重启额度耗尽 | 保留最后确认的检查点。新调用须明确采用该点并传入新身份 |
| 持续运行时 stop 请求停止 | 正常排空，报告本次实际窗口数，不重复计算旧提交 |

测试覆盖身份区间溢出、恢复点缺失和退出后的孤儿回收。每组都用独立目录与新进程，SIGKILL 只针对测试子进程。可在启用 YAML、关闭测试宿主的 Linux SDK 构建中运行。

```bash
cmake -S . -B build-service -DANDORMU_EDGE_YAML=ON -DANDORMU_EDGE_DAG_HOST=OFF -DBUILD_TESTING=ON
cmake --build build-service --target test_stream_service
(cd build-service && ctest -R '^stream_(expected|service.*)$' --output-on-failure)
```
