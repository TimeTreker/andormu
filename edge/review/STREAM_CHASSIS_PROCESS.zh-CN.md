# 车辆状态单独部署和限时轮询

本机 100 ms CPU Mock，原时限通过 **0/72**。独立进程减少了 IMU 错槽，同时增加了车辆状态未发布次数。车辆状态的回执和发布 P99 在反序批次中出现退化。保留实验配置，默认布局不变。

## 部署与代价

- [split](../applications/autodrive/processes-receipt-split.yaml) 在采集进程中分别唤醒 IMU 与车辆状态，车辆状态享有原有的发布优先级。
- [chassis](../applications/autodrive/processes-receipt-chassis.yaml) 仅将车辆状态通道交给第四个进程。原调度规则、任务保留窗口、池上限、跨域绑定与端口期限不变。第四个进程有自己的派发和规划线程，按现有规划间隔在更晚的时刻规划。
- [chassis-poll](../applications/autodrive/processes-receipt-chassis-poll.yaml) 另在车辆状态交接后允许派发线程最多轮询 40 微秒。仍受更早的监督和调度检查时刻限制。

单独各跑一次 20 窗资源采样。各有 93 个池槽，前 19 次排空后采样。主进程与工作组同时观测的线程总数峰值分别为 21、23、23，描述符总数峰值 24、31、31，RSS 求和峰值 22220、26560、26672 KiB。共享页会重复计数。三次都未通过原计时条件，不计入以下 72 次压力测试。

## 压力测试

Release，普通调度，CPU 12–19。每批每档 0、4、8 个竞争进程，按 ABBA 运行，下一批交换顺序。每次 40 窗、3192 项任务、3152 个远端端口绑定。bound 只开启绑定审计。move 另含域号、派发和锁采样。poll 固定四个进程并开启锁采样。主机背景负载未固定，期间有部分离线复核和开发操作。

表中每行满载包含 800 个被绑定的车辆状态实例。回执与发布从持锁后记录的完成时刻算起，计划到发布从原预约算起。分位数只取已发布实例，用微秒表示。未发布与已发布但迟交单列。控制缺输入按控制实例计。

| 批次和侧 | 配置 | 回执 P99 | 发布 P99 | 计划到发布 P99 | 迟交 | 未发布 | 车辆错槽 | IMU 错槽 | 控制缺输入 0 / 4 / 8 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| bounda A | split | 862 | 862 | 979 | 5 | 7 | 0 | 40 | 12 / 89 / 112 |
| bounda B | chassis | 35 | 37 | 366 | 1 | 11 | 1 | 3 | 16 / 135 / 64 |
| boundb A | chassis | 197 | 217 | 554 | 5 | 18 | 8 | 28 | 62 / 125 / 171 |
| boundb B | split | 68 | 74 | 385 | 5 | 12 | 4 | 38 | 108 / 206 / 130 |
| movea A | split | 96 | 98 | 782 | 2 | 15 | 8 | 50 | 69 / 202 / 184 |
| movea B | chassis | 93 | 95 | 568 | 4 | 37 | 13 | 29 | 200 / 115 / 232 |
| moveb A | chassis | 945 | 947 | 1057 | 8 | 22 | 1 | 12 | 84 / 185 / 143 |
| moveb B | split | 25 | 33 | 422 | 2 | 15 | 3 | 32 | 357 / 402 / 194 |
| polla A | chassis | 825 | 826 | 1062 | 8 | 37 | 8 | 20 | 123 / 167 / 245 |
| polla B | chassis-poll | 38 | 40 | 689 | 3 | 22 | 5 | 28 | 72 / 121 / 220 |
| pollb A | chassis-poll | 1500 | 1501 | 1565 | 9 | 19 | 8 | 22 | 83 / 297 / 164 |
| pollb B | chassis | 169 | 170 | 460 | 7 | 22 | 3 | 16 | 182 / 212 / 200 |

bound 与 move 四批满载合计，三进程换到四进程时，IMU 错槽从 160 减至 72，车辆状态错槽从 15 增至 23，车辆状态未发布从 49 增至 88。控制缺输入从 620 减至 610，首次缺失追溯到车辆状态的从 106 增至 207。独立进程未能同时满足两个源的需求。

poll 两批满载增加轮询后，控制缺输入合计从 445 降至 384，车辆状态未发布从 59 降至 41。但满载 IMU 错槽从 36 增至 50，四个竞争进程时控制缺输入从 379 增至 418。两批中计划至发布 P99 分别从 1062 降至 689、从 460 升至 1565。继续保留原时限和失败判据。

## 复核

[逐批记录](stream-chassis-process.json)含程序和配置 SHA-256、逐次回执摘要与退出码、各负载下的分位和缺失。C++ 压力探针对应 `77805ae`，move 使用 `b3a3e24` 的审计工具。以 movea 为例，反序需交换布局和域号，另选输出目录。bound 将最后两个审计参数替换为 `--audit-bindings`。poll 使用独立进程的两份布局，保留 `--audit-locks` 并去掉变域参数。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-split.yaml" build/movea \
  --processes-b "$p/processes-receipt-chassis.yaml" --windows 40 \
  --cpus 12,13,14,15,16,17,18,19 --audit-locks --move-owner vehicle_status 1 4
python3 -B benchmarks/stream_publication.py build/movea vehicle_status imu gnss --queue-threshold-us 50
python3 -B benchmarks/stream_opening.py build/movea vehicle_status 500 --first-release
taskset -c 12-19 python3 -B benchmarks/stream.py build/edge_dag "$p/dag.yaml" \
  "$p/deployment.yaml" "$p/mock.yaml" "$p/processes-receipt-chassis.yaml" --windows 20 --audit
```
