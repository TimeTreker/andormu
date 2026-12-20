# 检查点提交后的规划线程唤醒

Release `6a398b5`，本机 ext4，普通调度，100 ms 自动驾驶 CPU Mock。**320 次中 242 次未到目标退出点，78 次目标提交后 74 次拒绝，4 次按时接管**。只终止测试 Master。主机背景负载未固定，部分时段同时执行离线复核、定向测试及 Git 操作。

## 配置和时限

[margin-restore](../applications/autodrive/processes-page-margin-restore.yaml) 在 72.5 ms 预写，备组在原激活前最后 1 ms 轮询恢复。[intent](../applications/autodrive/processes-page-intent.yaml) 仅增加 `intent_poll_us: 300`。[intent-early](../applications/autodrive/processes-page-intent-early.yaml) 在 intent 的基础上把意图预写提前到 42.5 ms。各自建立独立检查点。三者均保留单页封存、备组提交后预同步和原时限。

每对在第三至第六窗中选择相同的目标，交替两侧顺序。反序批再交换两侧布局。每次必须在原边界前确认旧组退出、取得租约、校验检查点、完成对账、恢复状态并持久化新意图，首次实际启动偏差上限为 1,000 微秒。2 ms 是分析同步尖峰的阈值。

| 批次 | 布局 A / B | 试验 | 未到目标 | 拒绝 | 按时 | 通过的布局和首次启动偏差（微秒） |
|---|---|---:|---:|---:|---:|---|
| intent-a | margin-restore / intent | 80 | 56 | 23 | 1 | intent 231 |
| intent-b | intent / margin-restore | 80 | 52 | 26 | 2 | margin-restore 56，intent 54 |
| early-a | intent / intent-early | 80 | 61 | 18 | 1 | intent 30 |
| early-b | intent-early / intent | 80 | 73 | 7 | 0 | 无 |

## 主组等待与同步

下表汇总各组的正反两批。按每次保存统计从排空后请求就绪到收集状态的等待，以及正文同步。按每次有后继的交接统计意图工作入队至开始处理、主组意图目录同步和 Ready 后仍在同步的时长。包含失败前已完成的步骤。时间为微秒，按最近秩计算分位数。

| 组与布局 | 按时 / 目标提交 / 试验 | 保存 / 交接 | 请求到收集 P99 | 意图排队 P50 / P99 / ≥100 次数 | 正文同步 P99 / ≥2 ms 次数 | 意图目录同步 P99 / ≥2 ms 次数 | Ready 后目录同步 P99 / ≥2 ms 次数 |
|---|---:|---:|---:|---:|---:|---:|---:|
| intent · margin-restore | 1 / 24 / 80 | 213 / 189 | 5 | 59 / 292 / 62 | 20831 / 45 | 2958 / 11 | 2664 / 10 |
| intent · intent | 2 / 28 / 80 | 207 / 179 | 5 | 3 / 267 / 31 | 15407 / 43 | 3826 / 12 | 3826 / 12 |
| early · intent | 1 / 26 / 80 | 186 / 160 | 5 | 2 / 368 / 23 | 21159 / 26 | 3516 / 11 | 3304 / 10 |
| early · intent-early | 0 / 0 / 80 | 75 / 75 | 7 | 62 / 305 / 27 | 21530 / 59 | 4522 / 13 | 4480 / 12 |

预唤醒对照的 80 对中，18 对都到达目标提交点，46 对都未达到，10 对仅开启预唤醒的一侧达到，6 对仅原布局达到。意图排队 P50 在两批分别由 59 降至 2 和 33。上次提交至进入意图发布的 P50 从 221 降至 200，P99 从 479 升至 485。目录同步 P99 在两批分别为 2658 → 7097、6368 → 3826。排队缩短，目录尾延迟仍有退化。保持默认关闭。

提前预写的 80 次均未到目标。首窗已完成 67 次交接，54 次正文同步达到 2 ms，61 次在放行检查时已无余量，故保留 42.5 ms 配置仅用于复现退化。两组不跨批推断因果。

## 哪些窗口再次越界

仅在存在后继交接时，将同窗预写、正文同步和下窗意图目录同步配对。全组 603 次里，预写低于 2 ms 的 401 次中有 23 次正文慢同步和 10 次目录慢同步。预写达到 2 ms 的 202 次中分别有 118、37 次。

72.5 ms 预写的三个对照侧共 65 次第四窗交接，59 次预写、48 次正文同步达到 2 ms，48 次在正文所在的检查点提交完成时已经越界。下一轮按同一版本和目标深度比较预写时刻与正文延迟，优先处理第四窗，同时核对是否把问题转移到首窗。

全组 27 次有完整备组意图观测，备组目录同步 P50 为 578 微秒。17 次在这道屏障首次越界。样本中另有 32 次目标窗在保存时已耗尽余量。主组与备组的目录同步不能合并计时。

## 复核

[原始记录](stream-intent-poll-trials.jsonl)保留所有批次和失败，头部增加批次名与布局别名。核对程序、四份输入与备用布局的 SHA-256、文件系统设备号和 80 次批次长度。以下从 Edge 目录执行，第一条为第一批，第二条复算四批。计时失败返回 3。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_takeover.py build/test_stream_takeover "$p/dag.yaml" \
  "$p/deployment-startup.yaml" "$p/mock.yaml" "$p/processes-page-margin-restore.yaml" \
  --alternate-processes "$p/processes-page-intent.yaml" --directory build \
  --mode paired-layout --rounds 80 --max-first-start-us 1000 > build/intent-a.jsonl
python3 -B benchmarks/stream_boundary.py review/stream-intent-poll-trials.jsonl \
  --timing --slack --exits --sync-threshold-us 2000
```
