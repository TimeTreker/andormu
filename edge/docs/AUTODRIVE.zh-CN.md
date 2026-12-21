# 自动驾驶应用 DAG

审阅入口为 [dag.yaml](../applications/autodrive/dag.yaml)、[deployment.yaml](../applications/autodrive/deployment.yaml) 和 [mock.yaml](../applications/autodrive/mock.yaml)。三份文件分别声明数据流、主机执行通道和各模块的测试数据。当前 15 个模块全部使用 Mock。控制链终点是进程内的测试请求，未接车辆执行器。

Linux 多进程运行还需 [processes.yaml](../applications/autodrive/processes.yaml)，按采集、感知、驾驶三个工作进程拆分，见[共享池与进程图](PROCESSES.zh-CN.md)。

## 8 CPU 进程分布

![算子分布与数据流](autodrive-8cpu.zh-CN.svg)

[打开矢量图](autodrive-8cpu.zh-CN.svg) · [运行架构](DESIGN.zh-CN.md#当前实现与评审入口) · [进程配置](../applications/autodrive/processes-disk-8cpu.yaml) · [通道映射](../applications/autodrive/deployment-window-brief.yaml)

上图展示可选的 8 CPU 布局。IMU 与定位同进程，车辆状态与 GNSS 共用采集进程，摄像头和激光雷达与各自的预处理同进程。每个节点的颜色表示进程归属。虚线按消费者端口分别绘制，一条样本可由多个端口读取。图中频率来自声明，首次触发、滞后量、传输和时限以 YAML 为准。完整的[输入端口图](#数据流)适用于两种布局。

### 车辆状态与消费者同进程

[另一份进程配置](../applications/autodrive/processes-disk-chassis.yaml)把车辆状态放到驾驶进程，定位、规划和控制都在本域取车辆状态。IMU 与 GNSS 在采集进程，改为向驾驶进程发布两路数据。跨进程的输入端口从 6 个减到 4 个。两图共用同一份 DAG，依赖和输入版本选择不变。不能用跨进程端口数直接推算字节数或等待时间。

![车辆状态与下游同进程](autodrive-chassis.zh-CN.svg)

[打开矢量图](autodrive-chassis.zh-CN.svg) · [查看主机对照与独立验收](ACCEPTANCE.zh-CN.md#车辆状态与下游同进程)

维护图时可在 Edge 目录运行[离线核对](../tools/check_dag_diagram.py)，需要 PyYAML。它检查标注的节点、频率、输入端口、进程归属和跨进程虚线。布局和连线的实际位置仍需目视检查。

```bash
p=applications/autodrive
python3 -B tools/check_dag_diagram.py docs/autodrive-8cpu.zh-CN.svg \
  "$p"/{dag,deployment-window-brief}.yaml "$p"/processes-disk-8cpu*.yaml
python3 -B tools/check_dag_diagram.py docs/autodrive-chassis.zh-CN.svg \
  "$p"/{dag,deployment-window-brief}.yaml "$p"/processes-disk-chassis*.yaml
```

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

需要 C++17、CMake 和提供 `yaml-cpp::yaml-cpp` 的 yaml-cpp。可用 `-Dyaml-cpp_DIR=...` 指向其 CMake 包目录。测试还需要 Python 3.8 或更高版本。默认构建不依赖 YAML。

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DANDORMU_EDGE_YAML=ON
cmake --build build --parallel --target edge_dag test_dag
app=applications/autodrive
./build/edge_dag check "$app/dag.yaml" "$app/deployment.yaml"
./build/edge_dag diagram "$app/dag.yaml" "$app/deployment.yaml"
(cd build && ctest -R '^dag' --output-on-failure)
```

`check` 调用 [expand](PERIODIC.zh-CN.md)、[compile](GRAPH_COMPILER.zh-CN.md) 和独立的 validate。三个连续窗口从零开始，共 300 ms、232 个实例，覆盖启动和两次轨迹交接。这项检查只证明指定范围内的静态计划可行。

## 运行全链路 Mock

在 `edge/` 下运行以下命令。每个窗口结束后，标准输出按计划顺序给出每次调用的 JSON 记录。省略 `--windows 3` 可持续运行，按 Ctrl+C 结束当前窗口后退出。`--slowdown 10` 可以把显示速度降为十分之一，逻辑时间和数据不变。

```sh
app=applications/autodrive
./build/edge_dag demo "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 3
```

例如，80 ms 的第一条模拟控制请求为

```json
{"mock":true,"task":"control/8","type":"ControlRequest.v1","planned_us":80000,"oldest_sample_us":0,"inputs":{"chassis":"vehicle_status/7","ego":"localization/15","trajectory":"planning/0"},"output":{"plan_id":0,"pose_id":15,"request_id":8,"speed_mm_s":10010,"steering_mdeg":110,"target_speed_mm_s":10000,"test_only":1,"yaw_rate_mrad_s":1}}
```

沿 `inputs` 找到 `localization/15`，它读取 `imu/15`、`gnss/0` 和 `vehicle_status/7`。把 Mock 中的 `imu.measure.yaw_rate_mrad_s` 改为 `[-9]` 后，三条记录中对应的角速度都会变为 −9。摄像头和激光雷达只产生帧号、尺寸或点数等元数据。检测数、轨迹点数和请求字段均为测试值，不包含图像推理、真实定位、轨迹求解或底盘控制算法。

### 配置测试数据

`Mock` 文档与应用的名称和版本必须匹配。`spec.operators` 以 DAG 中的 `operator` 为键。每个输出字段可选整数常量、全局节点序号 `tick`、按序号循环取值的非空整数列表或 `端口.字段`。字段名不得包含点。每条输入边都必须贡献至少一个字段。缺少算子、引用不存在的字段、漏读端口或额外的算子会在启动前报错。修改字段值无需重新编译。

[演示程序](../tools/demo.cpp)使用 [LocalScheduler](CPU_EXEC.zh-CN.md) 的受控时钟和 CPU 工作线程。相同开始时刻的回调可以并发运行，收到该组全部终态后才推进逻辑时间。跨窗口只保留上一窗口实际完成的回调值和采样来源，逻辑发布时间取预约结束时刻。预约越过窗口末尾、所需历史不可用或回调失败时停止，不输出该窗口的结果。当前演示最多支持 16 条活跃 CPU 通道。

配置中的频率、预算和发布时间均为演示假设，JSON 中的时刻是逻辑时间。主机时钟仅控制演示速度，不能据此评估实车延迟或实时性。[端到端测试](../tests/dag_demo.py)核对跨窗值、输入来源、修改 IMU 测试值后的传递以及一个独立的双节点图。

## 通用配置约定

- `spec.timeout_policy` 声明图的超时动作。节点上的 `timeout_policy` 按键覆盖继承值。参见[策略、降级范围和示例](CPU_EXEC.zh-CN.md#超时策略)。

- 两份文件各含一个 `andormu.edge/v1` 文档，`kind` 分别为 `DAG` 和 `Deployment`，`name` 与 `revision` 必须一致。更改契约或部署时一并更新版本。标识符允许 ASCII 字母、数字、下划线、点和连字符，最长 128 字节。
- `spec.nodes` 以节点名为键。每个节点声明 `operator`、单个 `output` 类型、`period`、`budget` 与相对 `deadline`。可选 `phase` 和 `first_tick` 默认为零。所有时间均为整数微秒。
- 源声明 `source: true`。计算节点的 `inputs` 以端口名为键，逐个指定上游节点 `from`、匹配的 `type` 和 `max_age`，可选 `transfer` 与 `timing`。年龄沿路径追溯到最早采样，`max_skew` 限制组内采样偏差。[定时边](TIMING_INPUTS.zh-CN.md)的 cutoff、visible、guard 相对生产者释放时刻计算。
- 部署中的 `lanes` 为每个节点指定一个串行通道。`window_us` 是检查窗口大小，每个节点在首窗至少释放一次。`clock_epoch` 和 `calibration` 标识共同的时钟和标定版本。通道名不自动选择 GPU 或打开设备。
- [加载器](../src/dag.cpp)拒绝重复键、未知字段、缺失端口来源、类型不符和无效的首拍绑定。任何配置都不能指定要执行的系统命令。
