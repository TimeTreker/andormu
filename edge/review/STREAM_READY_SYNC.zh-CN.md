# 工作组就绪后仍在等待的目录同步

100 ms 主图的两批反序对照中，160 次尝试有 67 次到达注入点，按时接管 **0 次**。本机 ext4、CPU Mock、同机主备，主机背景负载未固定。只退出测试 Master。所有时限、检查点屏障、授权及故障封锁条件均保持不变。

## 预写提前 5 ms 的代价

比较 [72.5 ms](../applications/autodrive/processes-page-margin.yaml) 和 [67.5 ms](../applications/autodrive/processes-page-lead.yaml) 预写。两者均用单页封存和备组提交后提前同步。在出现超过 20 ms 的存储作业时，希望给规划线程留出更多完成预写的时间。更早预写没有稳定缩短规划等待，目录同步峰值也未降低。保留原配置。

| 两批合并，时间单位为微秒 | 72.5 ms | 67.5 ms |
|---|---:|---:|
| 到达目标提交 / 尝试 | 28/80 | 39/80 |
| 完成保存 / 后继交接 | 198 / 170 | 246 / 207 |
| 排空后规划等待 P50 / P99 / 最大 | 2 / 39 / 2620 | 2 / 45 / 13198 |
| 正文同步 P99 / 至少 2 ms 次数 | 21042 / 10 | 20981 / 15 |
| 保存 P99 / 最大 | 22997 / 41558 | 21539 / 21655 |
| 标记作业排队 P99 | 338 | 330 |
| 主组意图目录同步 P50 / P99 | 841 / 3696 | 847 / 4346 |
| Ready 后的目录同步 P50 / P99 | 792 / 3492 | 784 / 4346 |
| 全段 / Ready 后至少 2 ms 次数 | 12 / 11 | 13 / 13 |
| 排空请求到下一次授权检查 P99 | 25735 | 23866 |

分位数按合并后的单个样本取最近秩。失败前已经保存的窗口也计入。目标窗故障注入后不再有主组交接。两批分别看，主组意图目录同步 P99 为 4474 → 4273 和 3613 → 4346 微秒，两批方向相反。共有 25 次目录同步达到 2 ms，其中 24 次在 Ready 之后仍有至少 2 ms。25 次均观察到主动上下文切换，同步区间内该线程最多消耗 85603 ns CPU。现有采样无法定位文件系统或设备的具体等待原因。

## 区分三个阶段

1. 主组在旧检查点持久化后并行等待工作组 Ready 和新意图持久化。离线指标 `intent_directory_after_ready` 只计算落在 Ready 时刻及之后的主组意图目录同步部分。用新意图开始偏移加目录同步结束偏移，再减去 Ready 偏移。将结果限于零到实测目录同步时长，避免独立取整多计一微秒。没有屏障时间戳时不产生这项统计。
2. 目标窗注入后要等主进程和旧工作组退出。两种布局的提交后至确认回收耗时 P50 为 1770、1830 微秒，回收后剩余时间 P50 为 475、726 微秒。备组提前进行的目录同步属于接管准备。
3. 取得独占权、验证和恢复后，备组仍须写入并同步自己的新意图。67 次到达目标提交的尝试中，29 次在备组意图阶段耗尽余量，14 次在恢复阶段耗尽。当前 `intent_us` 包含整次备组意图发布，不能用主组的目录同步耗时替代。下一步单独测量备组意图中的文件与目录屏障、替换及关闭耗时，保持所有持久化要求。

## 复核方法

[两批记录](stream-ready-sync-trials.jsonl)保留各次结果、部署与程序摘要、版本、退出、排空和屏障历史。Release 探针对应 `27eee87`。相邻尝试使用相同目标窗，按顺序交换布局，覆盖第 3 至 6 窗，首次启动偏差上限 1000 微秒。下列命令从 Edge 目录运行，第二批交换布局并使用新文件名。时限不通过时返回 3。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$p/dag.yaml" "$p/deployment-startup.yaml" "$p/mock.yaml" \
  "$p/processes-page-margin.yaml" --alternate-processes "$p/processes-page-lead.yaml" \
  --directory build --mode paired-layout --rounds 80 --max-first-start-us 1000 > build/lead-a.jsonl
python3 -B benchmarks/stream_boundary.py review/stream-ready-sync-trials.jsonl \
  --timing --slack --exits --sync-threshold-us 2000
```
