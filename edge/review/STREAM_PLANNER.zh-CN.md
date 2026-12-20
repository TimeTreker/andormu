# 预写等待、意图目录同步和后继准备

本机 100 ms CPU Mock 主图实测。[八批记录](stream-planner-trials.jsonl)共 512 次，244 次到达注入点，79 次在原时限内接管。包含特意将预写推迟至排空的压力对照，不能将总通过率当成常规部署的接管概率。

## 分离预写和接管阶段

主组预写下一窗意图，在旧窗提交后发布新标记。文件替换后仍须执行目录同步并等待成功才可授权。备组收到旧窗提交提示后的目录同步是另一项操作。推迟备组同步可能减轻主组的竞争，却增加备组接管时的工作。

- [77.5 ms](../applications/autodrive/processes-page-sealed-mid.yaml) 与 [72.5 ms](../applications/autodrive/processes-page-margin.yaml) 使用相同的单页封存协议和备组提前同步。两批合并，主组意图目录同步 P99 从 11100 降至 2017 微秒。至少 2 ms 的同步从 4/187 降至 3/193，两个时刻各有 19/64 次按时接管。分位数对少数慢样本敏感。
- 保持 72.5 ms 并改成[接管时同步](../applications/autodrive/processes-page-promotion.yaml)，主组意图目录同步 P99 从 3450 降至 1219 微秒。两侧各到达目标提交 54 次，按时接管从 22/64 降至 6/64。保留提前同步作为后续对照。
- 后继准备的改动只把静默通道副本和下一窗计划检查移到等待预写之前。保留原始授权顺序及全部屏障。正常 72.5 ms 配置中，原顺序和提前准备的规划等待 P99 为 5 和 7 微秒，意图目录同步 P99 为 4370 和 4380 微秒。未观察到这两个指标稳定改善。

| 批次 | 布局或程序 | 通过 / 到达 / 总数 | 保存 / 后继交接 | 规划等待 P99 | 主组意图目录同步 P95 / P99 | 请求至授权检查 P99 |
|---|---|---|---|---:|---:|---:|
| margin-a | 77.5 ms | 9/24/32 | 118/94 | 6 | 1309 / 2046 | 4367 |
| margin-a | 72.5 ms | 13/27/32 | 134/107 | 8 | 951 / 1353 | 3234 |
| margin-b | 72.5 ms | 6/16/32 | 102/86 | 5 | 1048 / 2353 | 18205 |
| margin-b | 77.5 ms | 10/18/32 | 111/93 | 5 | 1683 / 13819 | 36013 |
| promote-a | 提前同步 | 12/29/32 | 131/102 | 6 | 1086 / 1810 | 3275 |
| promote-a | 接管时同步 | 3/26/32 | 122/96 | 5 | 784 / 1674 | 3042 |
| promote-b | 接管时同步 | 3/28/32 | 137/109 | 5 | 764 / 1219 | 3187 |
| promote-b | 提前同步 | 10/25/32 | 117/92 | 6 | 1006 / 3450 | 4994 |
| master-a | 原顺序 | 2/11/32 | 97/86 | 7 | 2958 / 6953 | 27565 |
| master-a | 提前准备 | 6/11/32 | 85/74 | 8 | 2727 / 4599 | 26494 |
| master-b | 提前准备 | 1/6/32 | 76/70 | 7 | 2239 / 2684 | 25001 |
| master-b | 原顺序 | 3/7/32 | 70/63 | 5 | 1717 / 3198 | 25629 |

单位均为微秒。规划等待取排空后请求就绪到开始收集状态的间隔，包含尚未结束的存储作业。请求至授权检查还包括收集、保存、观察、工作组准备和新意图持久化，按实际时间差计算并发区间。已完成保存的前序窗口计入统计。注入退出的目标窗没有后继交接，意图目录同步分母相应较小。

## 排空主动唤醒规划线程

[压力配置](../applications/autodrive/processes-page-drain.yaml)刻意将预写安排在 99999 微秒，通常由提前排空通知唤醒。只在规划就绪请求早于或等于预写开始时，才将预写结束至收集开始的整个间隔计入 `after_forced_prewrite`。这段时间含调度和重新持锁。两批均与其他测试重叠。

| 程序 | 按时 / 到达 / 总数 | 满足上述条件 / 保存次数 | 预写后等待 P50 / P99 | 总规划等待 P50 / P99 |
|---|---|---|---:|---:|
| 原顺序 | 0/2/64 | 85/85 | 667 / 1106 | 2059 / 17937 |
| 提前准备 | 1/14/64 | 142/142 | 22 / 166 | 1372 / 17010 |

预写后等待明显缩短，慢同步仍能耗尽剩余时间。该压力配置只用于重现等待，不用于正常运行。继续检查执行时的设备排队、文件和目录同步尖峰、主进程退出、旧组回收与恢复，保留接管和生产阻断条件。

## 复核

使用工作区 ext4、[原图](../applications/autodrive/dag.yaml)、[启动布局](../applications/autodrive/deployment-startup.yaml)、[Mock](../applications/autodrive/mock.yaml)，首次启动偏差上限 1000 微秒。均为测试 Master 退出，未重置主机或设备。保留每批输入、程序 SHA-256、逐次结果、交接和同步历史，入库前重新核对。按同批相邻布局或 ABBA 程序顺序测试第 3 至 6 窗，反序批交换两侧。分位按合并后的单个样本取最近秩。主机背景负载未固定。

前四批使用 f9634a3 对应的 Release 探针。后四批在同一配置下比较上述程序与 1cabefa 对应程序。master 使用 72.5 ms 布局，drain 使用压力布局。从 Edge 目录运行以下示例。计时不合格返回 3。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$p/dag.yaml" "$p/deployment-startup.yaml" "$p/mock.yaml" \
  "$p/processes-page-sealed-mid.yaml" --alternate-processes "$p/processes-page-margin.yaml" \
  --directory build --mode paired-layout --rounds 64 --max-first-start-us 1000 > build/margin.jsonl
python3 -B benchmarks/stream_boundary.py review/stream-planner-trials.jsonl \
  --timing --slack --exits --sync-threshold-us 2000
```

跨程序比较使用 `--mode paired-depth`，保留单个进程布局，将 `--alternate-processes` 换为 `--binary-b` 和另一版探针路径。
