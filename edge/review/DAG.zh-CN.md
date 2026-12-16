# Andormu Edge 本机 DAG 审阅

自动驾驶应用使用外部 [DAG 配置](../applications/autodrive/dag.yaml)和[部署配置](../applications/autodrive/deployment.yaml)。请先看[自动生成的应用图](../docs/AUTODRIVE.zh-CN.md)。下文仅记录原有的独立测试程序。

这次运行的各个程序分别构造自己的图。DAG 是带方向且没有回路的任务依赖图。下面的箭头表示数据从生产者流向消费者，时间统一换算成毫秒。源码使用整数微秒。

## 从哪里看配置

| 运行入口 | 实际配置源码 | 核对内容 |
|---|---|---|
| `test_cuda_ipc` | [cuda_ipc.cpp 第 446–455 行](../tests/cuda_ipc.cpp#L446) · [任务构造函数](../tests/fixtures.hpp#L7) | `exchange` 的 5 个任务、前驱、释放时刻和进程归属 |
| `edge_cpu` | [cpu.cpp 第 14–23 行](../examples/cpu.cpp#L14) · [计算回调](../examples/cpu.cpp#L25) | `demo` 的两个周期任务、输入可见时间和计算 |
| `test_runtime` | [runtime.cpp 第 17–29 行](../tests/runtime.cpp#L17) | Runtime Master 管理的独立 CPU 进程，每个进程有一条 `read → scale` 链 |
| `edge_periodic` | [periodic.cpp 第 15–20 行](../examples/periodic.cpp#L15) | 周期展开和固定输入版本，虚拟执行 |
| `edge_replay` | [replay.cpp 第 9–19 行](../examples/replay.cpp#L9) | 轨迹到控制的登记截止边界，虚拟执行 |
| `witness_trial` | [witness_trial.cpp 第 16–26 行](../examples/witness_trial.cpp#L16) | 独立的见证时延试验，脚本后端，同一资源上的 8 个源任务无数据依赖 |

这些例子把配置编译进程序，没有加载外部 YAML 或 JSON。修改节点、依赖或预算后需要重新编译。周期模板使用 [TemplateGraph](../include/andormu/edge/periodic.hpp)，经 expand 展开成 [Graph](../include/andormu/edge/graph.hpp)，再由 compile 生成 [Plan](../include/andormu/edge/compiler.hpp)。GPU 示例直接构造 Graph。见证服务的 MANIFEST 只绑定试验或计划身份，不定义 DAG。

## 跨进程 CUDA 计算

两个 Linux 进程共享一块显卡，全部任务使用同一条串行 `gpu` 通道。蓝色节点在本地进程，绿色节点在导入共享内存的子进程。每次都只读指定前驱的输出。

```mermaid
flowchart LR
    A["seed<br/>写入 21"] --> B["double1<br/>21 × 2"]
    B -->|42| C["increment<br/>42 + 1"]
    C -->|43| D["double2<br/>43 × 2"]
    D -->|86| E["read<br/>复制到主机"]
    classDef local fill:#e3efff,stroke:#346bad,color:#15375c
    classDef remote fill:#e0f5ec,stroke:#25845f,color:#164f3a
    class A,C,E local
    class B,D remote
```

| 授权顺序 | 节点 | 所属进程 | 最早释放时间 | 读入 | 写出 |
|---:|---|---|---:|---|---|
| 1 | seed | 本地 | 0 | 初值 21 | 槽 0，第 1 代 |
| 2 | double1 | 导入 | 3000 | 槽 0，第 1 代 | 槽 1，第 1 代 |
| 3 | increment | 本地 | 3300 | 槽 1，第 1 代 | 槽 0，第 2 代 |
| 4 | double2 | 导入 | 3600 | 槽 0，第 2 代 | 槽 1，第 2 代 |
| 5 | read | 本地 | 3900 | 槽 1，第 2 代 | 主机校验值 86 |

全部任务的执行预算均为 100 ms，绝对截止时刻和租约到期时刻均为 8000 ms。表中时间是配置值，不能据此推算实测 CUDA 运算耗时。共享池[配置](../tests/cuda_ipc.cpp#L25)为两个 1 MiB 槽，每槽最多两名读者，本例只传一个 32 位整数。程序[核对](../tests/cuda_ipc.cpp#L347)最终值、设备访问数、槽归还和解除映射。中间数值按算子推导，程序没有逐步从显卡复制并校验每个中间值。

### 同一张图的故障测试

`cuda_witness_revoke` 在第 2 项远端提交获得见证确认后、回调返回前触发测试 CPU 工作进程退出。CPU 进程和见证服务参与监督，不是计算链中的输入节点。

```mermaid
flowchart TD
    A["seed 已完成"] --> B["double1 已入队"]
    B --> C["许可撤销，返回 Unknown"]
    C --> D["保留两个设备访问，释放水位为 1"]
    C --> E["取消 increment、double2、read"]
    D --> F["导入进程排空并解除映射"]
    F --> G["替换进程验证凭据，double1 转为 Drained"]
    G --> H["单独归还诊断读者，核对见证修订 18"]
```

这条分支不发布 double1 结果，不重放命令，也不会读回 86。图中后半部分是恢复流程。它使用真实 CUDA 和本机回环 TLS，未执行物理复位。

## 双线程 CPU 计算

`edge_cpu` 运行 200 ms 的计划窗口。read 线程每 100 ms 产生一次输入，compute 线程每 50 ms 运行一次，首次释放在 40 ms。每份输入被两个确定的实例使用。

```mermaid
flowchart LR
    A["sample/0 · 0 ms · 值 1"] --> B["scale/0 · 40 ms · 值 10"]
    A --> C["scale/1 · 90 ms · 值 10"]
    D["sample/1 · 100 ms · 值 2"] --> E["scale/2 · 140 ms · 值 20"]
    D --> F["scale/3 · 190 ms · 值 20"]
```

sample 的执行预算为 30 ms，相对期限 35 ms。scale 的执行预算为 20 ms，相对期限 30 ms。输入须在采样任务释放后 35 ms 之前登记，40 ms 起可见，保护余量 1 ms，最大年龄 90 ms。本次实测六个实例全部完成。

## 虚拟时间与回放

- `edge_periodic` 校验了 22 个槽。plan/0 对应 ctrl/8 至 ctrl/17，使用时刻为 80 至 170 ms。plan/1 对应 ctrl/18 至 ctrl/27，使用时刻为 180 至 270 ms。
- `edge_replay` 中 plan/10 在 40 ms 释放，传输用时 2 ms。55 和 74 ms 登记的输入均在 80 ms 被 control/108 读取。恰好在 75 ms 登记时被拒绝。
- `witness_trial` 正常用例周期 500 ms，8 次执行，每次 6 个修订，连同初始修订共 49 个。它度量同步写入与回执路径，不运行真实 GPU 算子。

## 本次验证记录

在代码版本 `368fd2c` 上核对了上述程序的输出。Release 与 ASan/UBSan 各通过 40 项，CUDA 构建通过 55 项，其中 15 项使用真实硬件。三组构建包含重复测试。运行环境为本机 RTX 5090 和直连 NVMe 上的 ext4 文件系统。存储见证服务的两端在回环测试中分别使用模拟对端。

## 本机复跑

从 Edge 目录使用已构建的程序运行。后两个测试需要 CUDA，最后一项还需要启用见证服务支持。所有命令仅运行示例和测试。

```sh
./build/edge_cpu
./build/edge_periodic
./build/edge_replay
./build-cuda/test_cuda_ipc
ctest --test-dir build-cuda -V -R '^cuda_witness_revoke$'
```

这里没有部署车辆业务 DAG、执行整机断电或 GPU 硬件复位。生产验收仍需[目标平台证据](GPU_COLD_RECOVERY.md)。
