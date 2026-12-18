# 连续主组的在途标记、就绪与接管余量

2026-12-18，上海时间第 2 轮。本机 Linux 普通用户，业务为 CPU Mock。**生产验收未通过。** [上轮复测](STREAM_ROTATION.zh-CN.md#前窗落盘与下一窗授权)发现部分窗口落盘成功后仍错过下一次授权。本轮在同一个单调时钟下测量标记写入、就绪和激活回调，保持原始时限、输入契约、租约和同步顺序。

[接管协议](../adr/0005-stream-standby.md) · [配置和测量字段](../docs/OPERATORS.zh-CN.md#测量接管余量) · [逐轮记录](stream-intent.jsonl) · [剩余工作](../docs/DELIVERY.zh-CN.md#剩余工作)

## 持久化与就绪

```mermaid
sequenceDiagram
    participant P as 主 Master
    participant L as 规划线程
    participant W as 工作进程
    participant S as 备用 Master
    P->>P: 前窗持久化、观察回调、检查停止条件
    P->>W: 准备下一窗
    P->>L: 取走已准备的计划，交付当前版本标记
    par 写在途标记
        L->>L: 核对预写记录、原子替换、同步目录
    and 等待就绪
        W-->>P: 注册与 Ready
        P->>P: 核验计划和进程身份
    end
    L-->>P: 返回本次持久化结果
    alt 标记成功且全部就绪
        P->>S: 发送预告
        P->>L: 准备再下一窗
        P->>W: 按原时间轴授权
    else 写入失败
        P->>P: 拒绝预告和执行，回收工作组
    end
```

只有已提交过一窗并配置了热备预告的主组使用并行路径。规划线程一次最多处理一个标记，收到完成结果前不能承担下一次规划。测试在第一窗提交后占住 pending，验证第二窗即使全组 Ready 也不会执行。恢复仍先核对旧组退出、独占租约、实际镜像与业务状态，再持久化新标记。没有复位或断电。

## 自动驾驶图对照

[15 节点 DAG](../applications/autodrive/dag.yaml) · [timer](../applications/autodrive/deployment-timer.yaml) · [Mock](../applications/autodrive/mock.yaml) · [spaced](../applications/autodrive/processes-spaced.yaml) · [advance](../applications/autodrive/processes-advance.yaml)

每组在两种布局上分别按 A、B、B、A 运行，每组交换先后布局。每次使用全新私有目录，首启动偏差示例上限 1,000 微秒。hot 在第一窗提交后退出主进程，paired 在第三窗提交后退出。未提交与拒绝全部计入分母。分项中位数仅取到达该阶段的样本。独立批次之间的差异受系统负载、存储和样本量影响。内存盘只能用于对照。

| 记录系列 | 介质和模式 | A → B | 两侧各测 | 目标提交点 A → B | 成功接管 A → B |
|---|---|---|---:|---:|---:|
| paired | ext4 双组 | serial → overlap | 32 | 1 → 3 | 0 → 0 |
| memory | tmpfs 双组 | serial → overlap | 16 | 10 → 10 | 6 → 7 |
| store | ext4 单窗 | overlap → collect | 24 | 15 → 15 | 0 → 0 |
| collect-pair | ext4 双组 | overlap → collect | 24 | 0 → 4 | 0 → 0 |
| validate | ext4 双组 | collect → indexed | 32 | 3 → 3 | 0 → 0 |

记录共有 256 次，每段首行保留版本、程序和 YAML 摘要、介质设备号、轮次与模式。使用 [验收程序](../benchmarks/stream_takeover.py)中的 parse、validate_trace 和 validate_handoffs 验证每次退出与时钟关系，运行前后核对程序和配置摘要。下表使用微秒。

| 系列与测量范围 | 样本 A → B | 中位数 A → B |
|---|---:|---:|
| paired，第一窗落盘至第二窗激活回调结束 | 25 → 21 | 1,608 → 1,200 |
| paired，第二窗标记本身 | 25 → 21 | 632 → 813 |
| paired，第二窗回调结束时剩余 | 25 → 21 | −903 → −698 |
| store，状态和载荷收集 | 15 → 15 | 368 → 335 |
| store，保存总耗时 | 15 → 15 | 1,809 → 1,668 |
| store，旧组退出及回收 | 15 → 15 | 1,495 → 1,575 |
| collect-pair，未提交目标的前一窗收集 | 16 → 12 | 390 → 326 |
| validate，第一窗落盘至第二窗全组就绪 | 22 → 25 | 1,124.5 → 1,029 |
| validate，第一窗落盘至第二窗激活回调结束 | 22 → 25 | 1,186 → 1,152 |
| validate，第二窗回调结束时剩余 | 22 → 25 | −431 → −491 |

serial 对应 f811c77 的串行路径，overlap 对应 c9fc271 的并行写入。第二窗交接耗时中位数下降 25.4%，标记本身耗时增加。并行组的 21 次第二窗交接中有 7 次先看到全部 Ready，仍须等标记落盘。两侧第二窗回调均已晚于边界。当前时限允许部分普通任务尚可执行，未达标的窗口不发布恢复点。

collect 对应 3728462，排空后在工作组提供算子快照期间编码跨窗历史，直接从核验后的共享池代次写入有界缓冲。保持 v1/v2 布局和总容量。单窗收集中位数下降，旧组回收却变慢。collect-pair 有 4 次到达目标提交点，3 次回收后原边界已过，另一次余量 588 微秒，仍未完成核验。

indexed 使用本轮 T91 校验索引。第二窗的 25 次观测中有 16 次先看到全组 Ready，23 次激活回调结束时已晚。3 个目标提交点都在旧组回收时过期。优化单个校验过程不能代替端到端验收。

## 校验器差分检查

[对照程序](../benchmarks/validator_compare.cpp)生成 100 张各 80 个任务的图。按固定种子打乱声明，对候选计划依次改变余量、身份、顺序、时间、执行通道、端口与依赖。63,655 次比对均匹配，包括成功或失败、错误码、任务与详情。另有[独立回归](../tests/validator.cpp)覆盖跨窗与远端标识冲突、重复端口和引用未来结果。

在 edge 目录使用 Release 构建。对照程序仅用于本地测试。参考实现从已固定的历史版本编译，独立符号与当前库在同一个进程内比较。

```sh
d=$(mktemp -d build/compare-XXXXXXXX)
git show 3728462:edge/src/validator.cpp > "$d/base.cpp"
c++ -std=c++17 -DNDEBUG -O3 -Iinclude -Dvalidate_slots=previous_validate_slots \
    -Dvalidate=previous_validate -c "$d/base.cpp" -o "$d/base.o"
c++ -std=c++17 -DNDEBUG -O3 -Iinclude benchmarks/validator_compare.cpp \
    "$d/base.o" build/libandormu_edge.a -lpthread -o "$d/compare"
"$d/compare"
```

前两张图按旧、新、新、旧顺序分别执行 1,000 次，输出图号、版本、单次普通 operator new 调用数和平均耗时（纳秒）。长任务名样本每次调用数从 639 降到 217，短任务名样本从 423 降到 232。结果仅覆盖这两个输入的单线程校验，不代表整个运行时的分配次数。
