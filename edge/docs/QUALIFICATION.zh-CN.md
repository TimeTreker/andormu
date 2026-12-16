# Edge Mock 主机计时验证

[自动驾驶配置与数据流](AUTODRIVE.zh-CN.md) · [测量入口](../tools/qualification.cpp) · [CPU 调度语义](CPU_EXEC.zh-CN.md) · [回归检查](../tests/dag_qualify.py)

## 连续计时

按[构建说明](AUTODRIVE.zh-CN.md)启用 YAML，在 `edge/` 下运行。测量使用配置中的原始周期、预算和期限，不接受显示减速选项。

```sh
app=applications/autodrive
./build/edge_dag qualify "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 100 > build/steady.jsonl
```

`qualify` 一次展开并校验全部窗口，使用 LocalScheduler 的 `steady_clock`。所有工作线程就绪后统一启钟，跨窗保留同一次运行的实际回执。失败实例不发布数据，其他可运行实例继续执行。全部线程回收后才输出 JSONL。图编译、线程启动、输出写盘均在测量之外。100 个窗口对应 10 秒的释放范围，含 7,992 个实例。最后一个回执可早于或晚于范围末端。

进程返回 0 表示本次测量所有槽均完成且无超预算。返回 3 表示有完整报告且本次严格计时检查失败。返回 1 或 2 表示命令、配置、计划或运行出错。缺少末行汇总的文件不能用作一次通过的记录。

## 如何读回执

- 每条 `receipt` 含任务、通道、计划绑定、时间、终态、错误和实际发布的测试值。绑定表示计划需要的实例，只有成功回调才有输出。无相应事件的时间为 null。时间单位为微秒，相对于同一时钟原点。
- `decision_us − planned_us` 是调度决策延迟。`started_us − dispatched_us` 是线程交接等待。`finished_us − started_us` 包含回调和回执投递开销。工作线程拿到过期指令时会投递回执，此时有 finished_us 而没有 started_us。
- `missed_slots` 表示调度器或工作线程错过预约起点到右端之间的有效区间。`overruns` 只统计已开始且超过预约结束才完成的任务。`deadline_misses` 只统计已开始且超过任务期限的任务，两者可能重叠。`missing_inputs` 统计冻结输入时缺少指定上游结果的任务。
- `summary` 给出图版本、计划指纹、释放范围、最后回收时刻和汇总计数。不同窗口数会产生不同的计划指纹。指纹只用于核对计划，不能认证运行环境或测量来源。

每次运行受 [expand](PERIODIC.zh-CN.md) 的 10 万实例及 100 万条边上限约束。主机保留本次全部结果。运行通过只说明该次指定条件下的表现，无法证明最坏延迟或实车负载。
