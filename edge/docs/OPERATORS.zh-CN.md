# 注册和运行算子

[接口](../include/andormu/edge/operators.hpp) · [可编译示例和故障测试](../tests/operators.cpp) · [Mock 适配器](../src/mock_registry.cpp)

宿主程序链接 `andormu_edge_dag`，用 `load_dag` 读取拓扑与部署，用 `OperatorRegistry::add` 登记算子名称、端口类型、输出类型和工厂。YAML 的 `operator` 只用于查找。运行时不从配置加载动态库或执行命令。

```cpp
using namespace andormu::edge;
class Counter final : public StatefulOperator {
    std::int64_t value = 0;
public:
    std::any process(const CpuCall&) override { return ++value; }
};

Result<RollingReport> count(const Dag& dag) {
    OperatorRegistry registry;
    if (auto d = registry.add("counter",{{},"Count.v1"},[](const PeriodicTask&) {
        return std::make_unique<Counter>();
    })) return *d;
    return run_registered(dag,registry,{0,3});
}
```

这里的拓扑仅含使用 `counter` 且输出 `Count.v1` 的源节点。多个节点可共用同一个工厂，各自拥有一个跨窗实例。示例中 0 表示沿用部署窗口，3 表示执行三窗。端口和类型比对使用声明的模式名称，C++ 载荷类型由受信工厂保证。需要手动准备每次调用的内存时实现 `Operator::bind`，该函数可能与前一次调用并发。

1. 拒绝重复注册。核对所有节点的实现和端口并编译、验证首窗，之后才调用工厂。
2. 按模板节点顺序逐个创建和启动。工厂返回空或抛出时，已建实例逆序停止并析构。启动失败的实例也会先收到一次 `stop`。该函数必须能处理部分初始化并遵守 noexcept。
3. 执行期回调按节点所在的通道串行运行，其他通道可以并行。空值或异常记为失败，状态由实例持有。运行作用域内的绑定不能外泄。
4. 正常停止和错误路径都等待调度、规划及工作线程退出，随后逆序停止并释放实例。排空依赖用户回调最终返回。

`edge_dag run` 使用同一个注册入口，允许的实现来自内置 Mock 解释器，字段模板来自独立测试配置。

## 有状态多进程恢复

[完整计数器与恢复测试](../tests/stream_cut.cpp) · [接口](../include/andormu/edge/deployment.hpp) · [存储边界](../src/stream_cut.cpp)

通过 C++ 的 `deploy_stream` 显式启用。应用提供已创建的私有目录，每个部署一处。每个算子都必须同时实现 `Checkpointable`。启动、恢复、绑定、保存和停止都不能产生外部副作用。使用新的 Master 和会话，Epoch 严格增加一。示例中的身份字符串应由应用绑定部署内容、实际实现、状态格式和载荷编解码器版本。默认 CLI 和 Python Mock 服务没有开启这项能力。

```cpp
StreamHooks hooks;
hooks.checkpoint = StreamCheckpoint{directory, deployment_identity, resume};
auto result = deploy_stream(dag, registry, layout, new_run_id, windows, codec, hooks);
```

- 首次使用 resume=false。恢复使用 resume=true，只接受同一次 Linux 启动、旧进程全部释放锁、下一窗边界尚未过去的完整镜像。恢复时在新池里重新建立仍然可读的代次，不继承旧控制通道或指针。先启动并恢复每个算子，全部确认后才允许申请执行。算子拒绝恢复时保留已保存的边界。
- 激活前同步持久化在途标记，覆盖上一份可恢复镜像。随后发生失联、超时、缺输入、任务失败或保存不完整时，拒绝从更早的状态重放。存储同步失败时停止本次运行，重新打开时核对实际落盘的镜像。没有外部事务系统，无法裁决不确定副作用。
- 完成整窗、核对回执、确认所有读者排空后，收集各进程的节点状态、跨窗有效期、载荷、采样和实际发布时间。每进程状态包最多 16 KiB，含名称及封装。整个镜像最多 8 MiB。文件和目录同步完成后才通知 retired。观察者收到原始绝对窗号，返回的窗口计数只含本轮。
- 状态保存和存储同步占用实际窗间余量，不能推迟下个边界。只恢复业务状态、载荷和时间原点，调度等待估计从新进程初值开始。此功能依赖受信本地目录，无法防止整目录回滚。没有跨 Linux 启动或掉电恢复承诺。

### 接入服务管理器的对账

需要业务核对的部署在第一次启动时就提供 `StreamCheckpoint::reconcile`。是否要求对账会写入每次完整的检查点。恢复必须沿用同一模式，旧格式仍按无回调方式读取。不得通过替换身份或使用空校验器放行。

1. 服务管理器可用 `inspect_stream_checkpoint(directory)` 只读查看上一轮 RunId、部署身份、时间原点、下一窗逻辑起点与是否要求对账。存在占用、在途记录、旧启动记录或校验和失败时没有结果。只读结果允许包含已过期的边界，不能据此直接执行。
2. 分配不同的会话与 Master 标识，Epoch 增一。将预期边界与业务流水核对逻辑传给新 Master。Master 获得独占锁后重新读取记录、验证配置、状态包和共享载荷，再把当前的 `StreamRecoveryPoint` 交给回调。回调要比对部署、上一轮全部身份、时间原点及下一窗起点，确认业务流水正好覆盖已完成的窗口。读取后若发生了新提交，必须以锁内实际读到的边界重新决定。
3. 在创建工作进程之前执行对账。回调返回 false、抛出异常或返回时错过边界，均拒绝恢复，已提交镜像仍保留。工作进程恢复结束、准备写入新的在途记录前再次检查时间。回调必须自行限制外部查询时长，不产生副作用，不启动遗留线程。框架不会强制中止阻塞的回调。
4. [测试中的计数器](../tests/stream_cut.cpp)使用本地追加记录核对拍号。它只展示受信服务接入方式。真实事务需要业务系统提供权威流水和围栏，且必须验证落盘顺序。在途标记没有完整提交点，校验回调无权覆盖该状态。默认 Python Mock 服务仍只恢复无外部副作用的部署。

### 测量接管余量

在 Linux 的 edge 目录用启用测试和 YAML 的构建执行。以下为独立实测，不计入通用 CTest 通过数。每次使用新的私有临时目录。探针进程预先装载同一份 YAML，创建初始 Master，在首窗检查点落盘并核对实例后让该 Master 退出。探针收回其工作进程，检查镜像，作为新 Master 尝试接续一窗。两次使用不同会话与 Master 身份，Epoch 加一。没有模拟外部服务管理器的启动或事务查询时间。

```sh
cmake --build build --target test_stream_takeover
t=tests/takeover
build/test_stream_takeover "$t/dag.yaml" "$t/deployment.yaml" "$t/mock.yaml" "$t/processes.yaml"
build/test_stream_takeover "$t/dag.yaml" "$t/deployment.yaml" "$t/mock.yaml" "$t/processes.yaml" --expire

app=applications/autodrive
for profile in spaced advance advance spaced; do
    build/test_stream_takeover "$app/dag.yaml" "$app/deployment-timer.yaml" \
        "$app/mock.yaml" "$app/processes-$profile.yaml"
    echo "exit=$?"
done
```

每个探针算子使用 YAML Mock 生成载荷，另存下一拍编号。绑定可提前完成，计数只在执行时递增。成功须逐一匹配两窗展开的实例、核对实际跨域发布、原始激活时间和后继检查点。探针的对账回调仅复核镜像身份与时刻。此处没有业务写入。上例后半段可重复 10 组用于对照。

[逐次记录](../review/stream-takeover.txt)每行前五列为构建、模式、组号、配置和返回码。其后为以下结果。时间单位为微秒，余量等于下一窗原定边界减去当前单调时刻，负值表示已经过期。

| 结果 | 后续各列 | 返回码 |
|---|---|---|
| resumed | 只读检查后余量、第二窗首次实际启动距边界的时间 | 0 |
| expired_rejected | 只读检查后余量。特意等到过期，复核旧镜像仍在且没有进入对账 | 0 |
| no_cut | 首窗没有可接管的提交点 | 3 |
| rejected | 只读检查后余量、进入对账次数、恢复调用返回时余量 | 3 |

返回 1 或 2 表示执行或参数错误。返回 3 的轮次须保留，不得按成功接管计算。两次余量的差包含准备与拒绝清理耗时，不能用它估计一次成功接管的完整耗时。
