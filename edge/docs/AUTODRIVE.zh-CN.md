# 自动驾驶应用 DAG

审阅入口为 [dag.yaml](../applications/autodrive/dag.yaml) 和 [deployment.yaml](../applications/autodrive/deployment.yaml)。前者声明模块、数据和周期，后者把模块映射到主机执行通道。所有频率和预算均为演示假设。应用以周期任务持续接收输入，控制链终点是进程内的请求值，未接车辆执行器。

## 数据流

圆角节点是独立输入源，箭头标注消费者端口。图由 `edge_dag diagram` 生成，[回归测试](../tests/dag.cpp)逐字核对连线。车辆状态来自独立采样，同一时刻的控制结果不会作为本次状态输入。

```mermaid
flowchart TD
    n0(["camera<br/>20 Hz"])
    n1(["lidar<br/>20 Hz"])
    n2(["imu<br/>200 Hz"])
    n3(["gnss<br/>10 Hz"])
    n4(["vehicle_status<br/>100 Hz"])
    n5["localization<br/>200 Hz"]
    n6["image_preprocess<br/>20 Hz"]
    n7["point_cloud_preprocess<br/>20 Hz"]
    n8["object_detection<br/>20 Hz"]
    n9["lane_detection<br/>20 Hz"]
    n10["detection_3d<br/>20 Hz"]
    n11["sensor_fusion<br/>20 Hz"]
    n12["prediction<br/>20 Hz"]
    n13["planning<br/>10 Hz"]
    n14["control<br/>100 Hz"]
    n2 -->|inertial| n5
    n3 -->|fix| n5
    n4 -->|chassis| n5
    n0 -->|frame| n6
    n1 -->|cloud| n7
    n6 -->|image| n8
    n6 -->|image| n9
    n7 -->|cloud| n10
    n8 -->|objects| n11
    n9 -->|lanes| n11
    n10 -->|obstacles| n11
    n5 -->|ego| n11
    n11 -->|scene| n12
    n12 -->|forecast| n13
    n5 -->|ego| n13
    n4 -->|chassis| n13
    n13 -->|trajectory| n14
    n5 -->|ego| n14
    n4 -->|chassis| n14
```

| 模块 | 数据含义 | 直接消费者 |
|---|---|---|
| `imu` | 惯性测量，包括加速度和角速度 | 定位 |
| `gnss` | 卫星定位、速度和定位质量 | 定位 |
| `vehicle_status` | 车速、转角、制动和挡位 | 定位、规划、控制 |
| `localization` | 车辆位姿、速度和质量 | 感知融合、规划、控制 |

定位每 5 ms 计算一次。在 100 ms 内，20 次定位各取一帧 IMU，每两次定位共享一帧车辆状态，20 次定位共享一帧 GNSS。融合读取图像与点云采样时刻对应的定位。规划和控制分别读取更新的定位和车辆状态。详见[跨频率推演](TRACES.zh-CN.md)。

## 在 Edge 目录检查配置

需要 C++17、CMake 和提供 `yaml-cpp::yaml-cpp` 的 yaml-cpp。可用 `-Dyaml-cpp_DIR=...` 指向其 CMake 包目录。默认构建不依赖 YAML。

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DANDORMU_EDGE_YAML=ON
cmake --build build --parallel --target edge_dag test_dag
app=applications/autodrive
./build/edge_dag check "$app/dag.yaml" "$app/deployment.yaml"
./build/edge_dag diagram "$app/dag.yaml" "$app/deployment.yaml"
(cd build && ctest -R '^dag' --output-on-failure)
```

`check` 调用 [expand](PERIODIC.zh-CN.md)、[compile](GRAPH_COMPILER.zh-CN.md) 和独立的 validate。三个连续窗口从零开始，共 300 ms、232 个实例，覆盖启动和两次轨迹交接。这项检查只证明指定范围内的静态计划可行。

## 通用配置约定

- 两份文件各含一个 `andormu.edge/v1` 文档，`kind` 分别为 `DAG` 和 `Deployment`，`name` 与 `revision` 必须一致。更改契约或部署时一并更新版本。标识符允许 ASCII 字母、数字、下划线、点和连字符，最长 128 字节。
- `spec.nodes` 以节点名为键。每个节点声明 `operator`、单个 `output` 类型、`period`、`budget` 与相对 `deadline`。可选 `phase` 和 `first_tick` 默认为零。所有时间均为整数微秒。
- 源声明 `source: true`。计算节点的 `inputs` 以端口名为键，逐个指定上游节点 `from`、匹配的 `type` 和 `max_age`，可选 `transfer` 与 `timing`。年龄沿路径追溯到最早采样，`max_skew` 限制组内采样偏差。[定时边](TIMING_INPUTS.zh-CN.md)的 cutoff、visible、guard 相对生产者释放时刻计算。
- 部署中的 `lanes` 为每个节点指定一个串行通道。`window_us` 是检查窗口大小，每个节点在首窗至少释放一次。`clock_epoch` 和 `calibration` 标识共同的时钟和标定版本。通道名不自动选择 GPU 或打开设备。
- [加载器](../src/dag.cpp)拒绝重复键、未知字段、缺失端口来源、类型不符和无效的首拍绑定。任何配置都不能指定要执行的系统命令。
