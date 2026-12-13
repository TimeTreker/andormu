# Andormu Edge 详细设计与实现顺序

[架构](DESIGN.zh-CN.md) · [协议场景](TRACES.zh-CN.md) · [参考实现决策](../adr/0003-static-reference.md)

## 首个可运行目标

开发机输入一个已经展开的有限 DAG、固定资源映射、每条串行时间线的顺序和时间预算。编译器给出计划或带对象身份的错误。模拟器只在计划时刻尝试执行，生成输入快照、执行与释放事实。第一批实现先验证规则能否组合起来，不测量目标硬件的最坏执行时间。

| 开发单元 | 输入 → 产物 | 验收与后续依赖 |
|---|---|---|
| [Graph IR 与编译器](GRAPH_COMPILER.zh-CN.md) | Graph → Plan 或 Diagnostic | 输入声明重排不影响时刻。加入资源边后的环、错误端口、版本不一致、不可行窗口均需拒绝 |
| [输入选择与时间契约](TIMING_INPUTS.zh-CN.md) | 已绑定的输入与登记事实 → 完整 Snapshot 或拒绝原因 | D−1、D、D+1，跨频率、年龄、偏差、时钟和标定。编译和运行共用纯校验函数 |
| [资源与执行](RESOURCE_EXECUTION.zh-CN.md) | 单域提交、撤销、完成 → 连续释放水位 | 覆盖连续撤销、乱序和重复回执。在途任务阻断后继 |
| [虚拟执行](SIMULATOR.zh-CN.md) | Plan 与实际耗时 → 有序 Trace | 不用未来耗时做调度。比较正常、缺失、超期、取消及输入次序扰动 |
| 周期展开与计划校验 | 模板、初值、运行模式 → 带边界条件的周期计划 | 先复用有限图编译器验证各展开窗口，再独立证明跨窗口不变量 |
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

## 下一开发单元的接口

周期展开器接受 `TemplateGraph`、半开 `[begin,end)` 窗口和 `BoundaryState`。首批仅接受整数微秒周期、固定相位和显式索引绑定。先用整数运算计算落入窗口的 tick 范围，检查实例上限再分配。禁止负索引转换为无符号数。对每个输入按采样时间找指定的生产实例，窗口外版本须有边界记录，缺少预热源则给出诊断。初版拒绝非整微秒周期，后续以有理数时基扩展。展开产物仍使用当前 Graph，任何省略、补帧或降级都需显式配置。

独立计划校验器输入展开图和 Plan，分别比对实例全集、每个槽的成本与释放窗口、同域区间、每条边的传输与生效、静态输入版本、跨窗引用和状态父版本。使用按 lane 起点排序的扫描与逐边检查，不调用编译器的同一前推实现。测试应破坏一个边界条件并断言具体拒绝原因。先让模板版本与手工展开的 [48 实例基线](../tests/multirate.cpp)逐项一致，再扩展到非零窗口起点、跨窗状态和前序未释放的情况。

## 依赖方向

```mermaid
flowchart TD
    G["Graph"] --> C["Compiler"]
    I["Snapshot validation"] --> C
    C --> P["Immutable plan"]
    P --> R["Reference runtime"]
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
