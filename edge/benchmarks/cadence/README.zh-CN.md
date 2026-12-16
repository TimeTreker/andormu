# 单周期回调基准

这个基准回答一个问题。在相同周期和计算量下，连续两次进入回调的时间间隔与目标周期相差多少？

[本机三框架实测与不绑核试验](../../review/CADENCE.zh-CN.md)记录了运行环境及每一轮的结果。

三个程序复用[采样代码](probe.hpp)。工作线程取得互斥锁后用单调时钟记录时间，执行指定轮数的无符号整数运算，排空后才输出。相同调用次数的校验和必须一致。Edge 通过[拓扑](dag.yaml)和[部署](deployment.yaml)加载一个周期源。ROS 2 采用 [rclcpp 的墙钟定时器](https://github.com/ros2/rclcpp/blob/jazzy/rclcpp/include/rclcpp/node.hpp)和单线程执行器。Apollo 采用 [Cyber RT Timer](https://github.com/ApolloAuto/apollo/blob/master/cyber/timer/timer.h) 的周期模式。

## 构建和运行

Edge 在启用 ANDORMU_EDGE_YAML 时构建 edge_cadence。另两个程序分别在对应 SDK 环境下构建，独立于 Edge 的 CMake 配置。以下示例从 edge 目录运行。

```bash
cmake --build build --target edge_cadence
cmake -S benchmarks/cadence -B build/ros2 -DWITH_ROS2=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build/ros2
cmake -S benchmarks/cadence -B build/cyberrt -DWITH_CYBERRT=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build/cyberrt
python3 benchmarks/cadence/compare.py --edge build/edge_cadence \
  --ros2 build/ros2/cadence_ros2 --cyberrt build/cyberrt/cadence_cyberrt \
  --warmup 50 --samples 500 --rounds 3 --iterations 2048 --period-ms 10 \
  --require-all --raw build/cadence-samples > build/cadence.json
```

Cyber RT 需要能解析 cyber/timer/timer.h 的头文件根目录和 libcyber_core.so 或 libcyber.so。非标准安装可显式设置 CYBER_INCLUDE_DIR、CYBER_LIBRARY、CPLUS_INCLUDE_PATH 和 LD_LIBRARY_PATH。配置 CYBER_PATH 使进程可读取调度配置。若两个 SDK 依赖不同版本的通信库，分别使用启动脚本设置环境，原样传递三个参数。脚本的标准输出只能包含探针记录。

没有 SDK 时可以只指定 Edge。对照程序找不到时报告 unavailable，指定 --require-all 则返回 3。已提供的程序启动失败、超时、回调时间倒退、协议或校验和不一致均返回 1。原始输出包含参数、工作校验和、失效次数和逐次纳秒时间戳。改变周期需同时调整拓扑的 period、budget、deadline 与 --period-ms，并保持测试环境一致。可通过 --deployment 指定另一份线程调度配置。

## 如何解读

- 默认三轮，每轮顺序左移一位。每个进程请求 550 次回调，丢弃前 50 次实际调用，剩余 500 次得到 499 个间隔。每轮独立按最近秩计算绝对误差 P50、P99 和最大值。gaps 为超过目标的 1.5 倍的间隔数。drift_us 为观测总跨度减去理想跨度，保留正负号。
- Edge 固定实例数，missed 统计未进入回调的实例，expired 统计已调用但未完成发布的实例，均包含预热阶段。另两个运行时收到指定回调数后停止，未取得对应的逻辑发布计数，这两项保留为空。长间隔不自动归因为丢帧。
- 结果受主机负载、SDK 版本和调度参数影响。该实验不测绝对唤醒偏差、跨进程通信、整图尾延迟或 GPU 性能。固定相位偏移可能在间隔差分时抵消。整图时限应另看 [Mock 验证](../../docs/QUALIFICATION.zh-CN.md)。
