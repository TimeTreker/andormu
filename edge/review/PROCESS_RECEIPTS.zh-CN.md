# 三进程 Mock 图的逐节点计时复核

2026-12-17，核心版本 `822f471`。使用[自动驾驶拓扑](../applications/autodrive/dag.yaml)和[进程映射](../applications/autodrive/processes.yaml)，每次 30 窗。A 为默认部署，B 为压力轮询部署，按 A、B、B、A 顺序在普通主机调度下执行。两个配置均未通过严格计时。主机后台负载未隔离，不能据此确定最坏情况或认定某配置更优。

| 顺序 | 完成 / 2,392 | 缺输入 | 错槽 | 超预算 | 越过期限 | 错过截止或不可见 |
|---|---:|---:|---:|---:|---:|---:|
| A1 | 2,050 | 231 | 108 | 5 | 1 | 2 |
| B1 | 1,783 | 472 | 127 | 19 | 8 | 2 |
| B2 | 2,010 | 294 | 81 | 16 | 5 | 2 |
| A2 | 1,779 | 516 | 96 | 8 | 0 | 1 |

[逐节点记录、配置摘要和原始记录摘要](process-receipts.json)来自 Master 核对后的终态和计时事件。同一任务可以触发多个事件。IMU、车辆状态和定位分别错槽 147、107、78 次，合计 332/412。控制和定位各有 614 和 610 次缺输入。高频节点的任务数更多。定位缺输入涉及多个可能的上游，仅凭汇总无法证明具体因果。下一步需要对齐同一拍的冻结、生产、共享池提交和工作线程领命时间。

## 重复测量

初测用独立诊断程序链接两份可复现构建中的第一份静态库。以下[可选目标](../benchmarks/process_receipts.cpp)沿用相同的回执遍历方式，补充了参数和失败检查。只在进程排空后输出，每行依次是任务 ID、是否完成、是否缺输入、实际启动相对预约开始的微秒数，以及零个或多个事件名称。未启动时差值为 -1。退出码 3 表示任务未全部完成或发生计时事件。Release、ASan + UBSan 和 CUDA 构建各用三窗核对了 232 个唯一 ID 和退出码。

```sh
cmake --build build --parallel --target edge_process_receipts
app=applications/autodrive
./build/edge_process_receipts "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" "$app/processes.yaml" 30 > build/default.txt
./build/edge_process_receipts "$app/dag.yaml" "$app/deployment-pressure-poll.yaml" "$app/mock.yaml" "$app/processes.yaml" 30 > build/pressure.txt
```

本轮不改变预算、超时策略、默认部署或硬件配置。
