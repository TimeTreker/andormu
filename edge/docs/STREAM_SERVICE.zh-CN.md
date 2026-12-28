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

## 100 ms 连续故障验证

在可写的本机文件系统上指定测试父目录。程序只在父目录内创建专用临时目录，成功后清理。运行约一分钟。此项按实际墙钟执行，单列于常规 CTest 之外。

```bash
mkdir -p build-service/campaign
build-service/test_stream_service --campaign build-service/campaign > build-service/recovery.csv
```

[测试图](../tests/stream_service.cpp)包含两个跨进程节点，每 50 ms 各执行一次。消费者从第 1 拍开始，每次读取生产者的前一拍。载荷低字节可以回绕，检查点保存完整计数。每个节点的预算为 18 ms，相对截止为 32 ms。进程按以下条件返回成功。

- 600 个窗口的原始窗号逐个连续，时轴保持同一原点。生产者 1200 次、消费者 1199 次，每次校验状态，消费者同时校验载荷和采样时刻。
- 每提交 50 个窗口就终止一次 Master，最后一窗正常结束，共 11 次故障。每次按原时间边界接续，Master 对全部工作进程的激活发送检查均在边界前通过。各域的会话、Master、Epoch 和版本与预定序列相同。
- 每个提交都通过运行时严格计时和完整性检查，最后恢复点与监督器的提交记录一致。停止后测试进程没有未回收子进程。

CSV 的 window 是接续后的首个窗口，从 0 编号。commit_to_last_grant_us 从上一窗的提交回调内采样到 Master 对最后一个域做激活发送检查，包含注入前记录观测值的开销。grant_slack_us 是该检查到原定激活时刻的剩余时间。两者都不是工作线程完成时间。CSV 只在成功运行后用于统计，须同时核对程序退出码。

该测试为单机功能与短时稳定性验证。没有施加额外的固定竞争负载。时间余量取决于本图的窗内安排，不能据此承诺其他图或设备的最坏时延。参见[监督协议决策](../adr/0007-stream-service.md)。

## 资源准入

`options.limits = {2, 256, 128, 1024ull*1024*1024};` 依次限制工作进程数、配置的共享载荷字节数、单进程文件描述符编号上界（不含）和单进程虚拟地址空间字节数。各项默认为 0，沿用原有约束。

- 前两项在 fork 之前根据不同进程名和整个池的配置容量判定。同进程的多条 lane 只计一次。池元数据和对齐仍受部署层原有上限约束。
- 每个 Master 在打开检查点之前检查已有文件描述符和虚拟映射，以请求值和继承软限制的较小值设置 Linux 软硬限制并回读。工作进程继承这两项限制。准入或设置失败报告 Capacity。运行中用尽资源沿用相应的部署、分配和工作进程故障路径。
- 监督器及其调用者的限制不变。地址空间包含共享映射与线程栈预留。独立进程的 RSS、文件系统占用和整组总量需要另行观测。内存检测工具会预留大范围映射，限额验证时应使用普通构建。
