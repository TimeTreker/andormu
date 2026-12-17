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
