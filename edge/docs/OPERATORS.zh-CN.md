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
