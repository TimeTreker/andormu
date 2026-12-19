# 单页封存和磁盘接管

仅 Edge 主机 CPU Mock。使用 [100 ms DAG](../applications/autodrive/dag.yaml)、[启动部署](../applications/autodrive/deployment-startup.yaml)和 [Mock](../applications/autodrive/mock.yaml)。未复位、断电或修改系统参数。主图 21/352 次严格通过，含未到注入点的尝试。不能关闭服务恢复。

## 磁盘对照

[原始记录](stream-seal-trials.jsonl)保留批次、程序与输入摘要、每次尝试和校验结果。control 使用 d7e0636，其他使用 753d74b 对应实现。每批只在相同程序内比较。按 paired-layout 的相邻次序交替，切入点覆盖第 3 至第 6 窗。每行的分母含未完成指定窗的尝试，保存统计含它们已完成的前序窗，各算一次。时间均为微秒，分位采用最近秩。

| 批次 | 布局 | 通过 / 到达 / 总数 | 保存次数 | 首次文件同步 P99 | 目录或封存同步 P99 | 整次保存 P50 / P95 / P99 | 保存 ≥5 ms |
|---|---|---|---|---|---|---|---|
| control | early-sync | 0/25/32 | 121 | 757 | 1344 | 1328 / 1731 / 1989 | 0 |
| control | late-sync | 0/25/32 | 120 | 1861 | 1227 | 1546 / 2286 / 2808 | 0 |
| seal-a | early-sync | 0/12/40 | 106 | 10811 | 11039 | 1452 / 12133 / 21494 | 26 |
| seal-a | sealed | 1/14/40 | 112 | 10849 | 700 | 732 / 11337 / 11558 | 29 |
| seal-b | sealed | 4/17/40 | 115 | 10663 | 579 | 717 / 11021 / 11280 | 20 |
| seal-b | early-sync | 3/18/40 | 110 | 10697 | 6314 | 1139 / 11638 / 17130 | 19 |
| late-a | sealed | 3/27/32 | 131 | 1459 | 1344 | 715 / 1175 / 2877 | 0 |
| late-a | sealed-late | 1/21/32 | 108 | 2173 | 562 | 788 / 2341 / 2507 | 0 |
| late-b | sealed-late | 2/25/32 | 117 | 1453 | 613 | 746 / 1721 / 1805 | 0 |
| late-b | sealed | 7/24/32 | 116 | 700 | 543 | 715 / 1192 / 1332 | 0 |

[early-sync](../applications/autodrive/processes-page-early-sync.yaml) 与 [sealed](../applications/autodrive/processes-page-sealed.yaml) 均在 62.5 ms 开始准备下一窗。[late-sync](../applications/autodrive/processes-page-late-sync.yaml) 在 62.5 ms 预建意图、82.5 ms 预留文件，[sealed-late](../applications/autodrive/processes-page-sealed-late.yaml) 在 82.5 ms 准备下一页。封存先持久化新一页在途标记及其目录。排空后，同一文件的正文和封存字节各同步一次，故保存阶段目录耗时为零。旧路径的第二列同步统计为保存时目录耗时。详见[持久化约定](../adr/0005-stream-standby.md)。

两次反序对照中保存 P99 均缩短，首次文件同步仍可超过 10 ms。后两批两侧都没有超过 5 ms 的保存，不能把跨批改善归因于准备时刻。延后准备仅 3/64 通过，早准备 10/64。保留原默认值。小图按 tests/takeover/processes.yaml 增加 sealed_4k、4096 字节预留及 on_commit，paired-depth 每种构建 4/4，首次启动限值 20000 微秒，独立于主图。

## 复核

从 Edge 目录运行。每个批次按表替换两个布局和轮数。探针或复核发现计时失败时退出码为 3。 `save_latency` 按程序侧和布局汇总，`save` 是包含两次同步的实测时长。`file`、`directory`、`seal` 分别统计实际发生的同步，`at_least` 统计大于或等于阈值的样本数。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$p/dag.yaml" "$p/deployment-startup.yaml" "$p/mock.yaml" \
  "$p/processes-page-early-sync.yaml" --alternate-processes "$p/processes-page-sealed.yaml" \
  --directory build --mode paired-layout --rounds 80 --max-first-start-us 1000
python3 -B benchmarks/stream_boundary.py review/stream-seal-trials.jsonl \
  --timing --slack --exits --sync-threshold-us 5000
```
