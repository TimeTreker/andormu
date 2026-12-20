# 车辆状态轮询、监督解锁与独立唤醒

本轮 96 次本机 CPU Mock 运行，严格计时通过 0 次。每次有 40 个 100 ms 窗口。沿用[原 DAG](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment.yaml)与[算子数据](../applications/autodrive/mock.yaml)，普通调度，CPU 12 至 19，竞争进程数依次为 0、4、8。每档 ABBA，第二批交换两侧。宿主背景负载未固定，部分运行与离线分析、Git 操作重叠。各对照使用各自的同期基线。

## 满载

每侧每批 800 个绑定的车辆状态实例。按实例的首个下游时限判断迟交，分位数只含成功发布者。未发布者另计。表内 P99 单位为微秒，分别从工作线程持锁记录完成到调度器收取、到共享内存发布、从原预约到发布。最后一项包括启动、回调和投递前的等待。

| 对照 | 回执 P99 | 发布 P99 | 预约至发布 P99 | 未发布 | 迟交 | 控制缺输入 |
|---|---:|---:|---:|---:|---:|---:|
| isoa | 20 → 54 | 26 → 68 | 265 → 440 | 16 → 22 | 1 → 4 | 160 → 181 |
| isob | 71 → 533 | 115 → 534 | 463 → 707 | 46 → 25 | 3 → 3 | 362 → 181 |
| joina | 18 → 29 | 24 → 36 | 207 → 419 | 34 → 28 | 2 → 3 | 291 → 169 |
| joinb | 17 → 21 | 21 → 22 | 237 → 598 | 23 → 19 | 2 → 3 | 141 → 133 |
| locka | 65 → 133 | 94 → 138 | 460 → 484 | 39 → 30 | 4 → 4 | 237 → 269 |
| lockb | 15 → 15 | 20 → 19 | 219 → 257 | 24 → 33 | 0 → 2 | 82 → 220 |
| splita | 456 → 195 | 457 → 196 | 598 → 380 | 25 → 22 | 6 → 6 | 89 → 237 |
| splitb | 36 → 38 | 39 → 42 | 272 → 338 | 25 → 22 | 4 → 3 | 110 → 144 |

各行均按基线到实验方向列出。第二批实际执行顺序相反。

- iso 固定 `8dc669c`，从[优先发布](../applications/autodrive/processes-receipt.yaml)切到[另加 40 μs 轮询](../applications/autodrive/processes-receipt-poll.yaml)。两批满载的回执与发布 P99 均上升，合计未发布从 62 减少到 47。无竞争时控制缺输入从 137 增至 238。保持轮询默认关闭。
- join 固定 40 μs 布局，比较 `8dc669c` 和 `b128f11`。在优先源仍执行时，下一次监督已提供解锁机会，删掉交接与监督之间的一次重复加锁。满载车辆状态、IMU、GNSS 错槽分别从 29、68、9 减至 10、43、3。控制缺输入从 432 减至 302。无竞争时从 354 减至 189，四个竞争进程时从 89 增至 229。优先通道保持可选，满载回执 P99 和预约至发布 P99 仍有退化。
- lock 固定相同轮询布局，比较 `8dc669c` 和包含 join 的 `24b1f3e`。控制检查后及轮询返回时在原预算内尝试重新持锁。三档控制缺输入都增加。已在 `27eee87` 撤下重试，重建的 Release 探针与 join 一致。
- split 固定 `b128f11`、关闭轮询，从优先发布的配对唤醒切到[独立唤醒](../applications/autodrive/processes-receipt-split.yaml)。无竞争时控制缺输入从 505 减至 169。满载时从 199 增至 381，IMU 错槽从 39 增至 88。仅作对照。

## 排队区间与复核

以 50 微秒为排队分析阈值，使用从入队到调度器持锁取样的时长。join 的满载基线两批共 7 个慢样本入队于交接阶段，变更后共 11 个入队于监督阶段。变更后两批排队与实际控制检查重叠的 P99 均为 1 微秒，最大值分别为 2、1 微秒。扣除重叠后的排队 P99 为 28、19 微秒，最大值为 2679、1763 微秒。阶段标记只描述入队时正在执行的代码。统计不能区分线程被抢占和互斥锁等待。下一步直接测量工作线程提交前的等待，以及调度器从控制检查结束到重新持锁的线程 CPU 和切换次数。

[八批摘要](stream-receipt-isolation.json)保留探针及配置 SHA-256、逐次回执摘要、退出码、负载、输入缺失和分位数。程序名 pre-join、joined、relock 分别对应上述三个程序。用 `8dc669c` 构建 Release 探针后，以下命令在 Edge 目录复测 iso。反序需交换两份 YAML，另选输出目录。跨程序使用相同布局并指定 `--binary-b`。计时不通过返回 3。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt.yaml" build/isoa --processes-b "$p/processes-receipt-poll.yaml" \
  --windows 40 --audit-waits --cpus 12,13,14,15,16,17,18,19
python3 -B benchmarks/stream_publication.py build/isoa vehicle_status imu gnss --queue-threshold-us 50
```
