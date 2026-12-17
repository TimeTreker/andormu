# 单机连续调度

从 `edge/` 构建带 YAML 的版本。使用[自动驾驶拓扑](../applications/autodrive/dag.yaml)、[图与端口说明](AUTODRIVE.zh-CN.md)、[压力轮询部署](../applications/autodrive/deployment-pressure-poll.yaml)和 [Mock 数据](../applications/autodrive/mock.yaml)。

```sh
cmake -S . -B build -DANDORMU_EDGE_YAML=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel --target edge_dag
app=applications/autodrive
./build/edge_dag run "$app/dag.yaml" "$app/deployment-pressure-poll.yaml" "$app/mock.yaml" --windows 3 --receipts
python3 benchmarks/rolling.py build/edge_dag "$app/dag.yaml" "$app/deployment-pressure-poll.yaml" "$app/mock.yaml" --windows 1300 > build/rolling.jsonl
```

省略 `--windows` 持续运行，收到 SIGINT 或 SIGTERM 后在窗口边界退出。每窗输出一行 JSON，最后一行是汇总。`--receipts` 额外输出每个任务的终态及测试值。观察者耗时和管道阻塞会影响下一窗口。返回 0 表示已报告的任务全部完成且无预算超限，3 表示计时或完成情况未通过，1 表示运行错误，2 表示参数错误。检查实际窗数及停止原因。Linux 采样器额外读取进程 RSS（KiB）、线程数和文件描述符数，保留计时退出码。最后一窗的采样可能与线程退出重合。

## 执行契约

- [run_rolling](../include/andormu/edge/rolling.hpp) 使用同一个单调时钟原点、一个调度线程、一个规划线程、每个通道一个常驻工作线程。预备下一窗与执行当前窗可以重叠。回调绑定函数只准备资源，避免访问运行中的可变状态。
- 规划按周期、可见性及 lag 计算确切生产者。对于释放时刻 r、周期 P、可见偏移 V、滞后 L，最晚可选择区间的右开端点是 r + V + (L + 1) × P。按所有读者中最晚的端点淘汰历史。限制每窗任务数、通道数及边界保留项数。字节用量仍取决于算子输出，外部持有的引用独立计费。
- 规划边界的 imports 是所需版本数。窗口排空后只移交实际发布的不可变值、来源和完成时刻。执行时检查输入与通道的真实可用性。失败不会退回旧版本。调度压力、轮询轮换、占用和降级跨界保留。迟到造成的错槽按原时限记录。
- 当前支持每窗都有释放且计划预约完整落在窗内的周期模板，起始无外部种子。规划失败时停止，已开始的窗口排空后返回错误。未返回的用户回调可阻塞排空。需要强制终止的任务应独立部署。
- 该命令运行 CPU 测试算子。目标平台时限、真实算法与硬件验收见[交付清单](DELIVERY.zh-CN.md)。
