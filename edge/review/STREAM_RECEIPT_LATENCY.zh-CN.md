# 车辆状态回执与发布延迟

在每个源回执后立即发送进度时，一条已完成记录可能被同批其他消息的编码和发送挡住。选定 [chassis_io](../applications/autodrive/processes-receipt.yaml) 后，在已完成的同刻批次中优先执行车辆状态的发布及进度通知。再用 [40 μs 回执轮询](../applications/autodrive/processes-receipt-poll.yaml) 缩短即将阻塞时的等待。均为可选配置，独立通知仍是默认值。

## 满载对照

[逐次摘要](stream-receipt-latency.json)保留程序和 YAML 摘要、原始回执哈希、每档分布和失败计数。每档两侧按 ABBA 排序，各两次运行，每次 40 个 100 ms 窗。使用 CPU Mock、原 [DAG](../applications/autodrive/dag.yaml) 与 [部署](../applications/autodrive/deployment.yaml)，限制到 CPU 12 至 19。满载时有 8 个普通竞争进程。base 使用 2d88c76，r1 至 r4 使用 f9634a3 的同一程序。r1 与部分定向测试重叠，r2b 开始时另有短时测试。主机背景负载未固定。

每行 800 个存在下游绑定的车辆状态实例。按实例统计最早消费上限，至少一个端口迟交就算一次迟交。未发布不计入分位数，另报总数。回执从工作线程持锁记录完成到调度器收取。发布从同一完成时刻到共享内存发布，包含回执、通知等待和编码。单位为微秒。

| 批次 | 布局 | 未发布 / 迟交实例 | 回执 P50 / P99 | 发布 P50 / P99 | 迟交端口 | 控制缺输入 |
|---|---|---:|---:|---:|---:|---:|
| base | sensors | 45 / 4 | 6 / 154 | 14 / 328 | 8 | 460 |
| base | pair | 62 / 12 | 8 / 918 | 25 / 1909 | 25 | 542 |
| r1 | pair | 22 / 8 | 5 / 36 | 16 / 815 | 16 | 316 |
| r1 | receipt | 62 / 3 | 8 / 66 | 13 / 116 | 6 | 529 |
| r2b | receipt | 29 / 4 | 5 / 61 | 8 / 107 | 8 | 270 |
| r2b | pair | 41 / 12 | 5 / 56 | 15 / 2187 | 26 | 418 |
| r3 | pair | 49 / 9 | 6 / 56 | 16 / 1431 | 18 | 438 |
| r3 | receipt-poll | 31 / 4 | 5 / 107 | 8 / 110 | 10 | 276 |
| r4 | receipt-poll | 21 / 5 | 5 / 60 | 7 / 66 | 10 | 249 |
| r4 | pair | 43 / 6 | 6 / 37 | 16 / 801 | 12 | 337 |

- r1 与 r2b 仅变更通知优先级。通知阶段 P99 分别从 123 降至 20、855 降至 13。未发布实例合计从 63 增至 91，控制缺输入从 734 增至 799。
- r3 与 r4 同时启用优先级和轮询。每侧 1,600 个绑定实例，未发布从 92 降至 52，迟交从 15 降至 9。迟交端口从 30 降至 20，控制缺输入从 775 降至 525。回执 P95 分别从 15 和 16 降至 13，**回执 P99 两批均升高**。不能从两组独立试验推断单独轮询的收益。
- r3、r4 中，优化侧的 20 个迟交端口在回执入队时调度器均处于交接阶段。无竞争时两批合计控制缺输入从 137 降至 112，但 r4 单独从 66 增至 97。五批 60 次运行均未严格通过。继续测交接期间的调度器抢占、锁等待以及轮询的独立影响。

## 复核

第一次反序 r2 的首个文件因旧审计拒绝而中止，未混入完整批次。第 20 窗，车辆状态在 33474 μs 交接，IMU 在 33502 μs 错过启动限制，随后车辆状态单独通知区间为 33538 到 33657 μs。审计原来要求这次通知先于 IMU 决策，修复后已验证原始文件并从头重测为 r2b。保留错误时序片段和文件摘要。

从 Edge 目录运行。反序交换两个进程配置并更换输出目录。计时未通过退出码为 3。分析工具按完整回执重算分组、绑定和发布时间。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-pair.yaml" build/r3 --processes-b "$p/processes-receipt-poll.yaml" \
  --windows 40 --audit-waits --cpus 12,13,14,15,16,17,18,19
python3 -B benchmarks/stream_publication.py build/r3 vehicle_status imu gnss
```
