# 磁盘检查点预建与备组目录提前同步

**100 毫秒主图按时接管 18/576。** 主组计时失败 300 次，目标提交 276 次，其中 258 次拒绝接管。两项优化降低了部分阶段耗时，均保留为实验选项。继续执行原有时间约束和持久化屏障。[服务恢复与生产验收](../docs/DELIVERY.zh-CN.md#剩余工作)保持开放。

## 相邻对照

CPU Mock 使用[主图](../applications/autodrive/dag.yaml)、[启动布局](../applications/autodrive/deployment-startup.yaml)、[算子](../applications/autodrive/mock.yaml)和工作区 ext4。双热备同机运行。每对依次测试 A、B 或 B、A，两侧均在第 3 至 6 窗中同一目标窗提交后、下次意图写入前退出测试 Master。未到达目标窗也计入分母。旧组回收、恢复、对账及新意图均须在原边界前完成，首次实际启动偏差上限 1,000 微秒。每对共用同一程序。pending1 用含 T207 的 Release 探针，其余主图用 `2af7bd8`。负载没有固定，部分批次与测试和版本管理重叠。跨批差异不能直接归因于配置。

- [stage](../applications/autodrive/processes-page-stage.yaml) 从 62.5 毫秒开始预写意图与 4 KiB 镜像。[precreate](../applications/autodrive/processes-page-precreate.yaml) 在该阶段预建暂存目录项。
- [sync](../applications/autodrive/processes-page-sync.yaml) 与 [early-sync](../applications/autodrive/processes-page-early-sync.yaml) 分别在以上两组启用备组目录提前同步。[late-sync](../applications/autodrive/processes-page-late-sync.yaml) 同时预建并提前同步，第二步预留推到 82.5 毫秒，留出约 14 毫秒至常见排空时刻。所有时刻均相对本窗激活。

| 批次 | A | B | 各侧尝试 | 目标提交 A / B | 按时接管 A / B |
|---|---|---|---:|---:|---:|
| pending1 | stage | precreate | 32 | 10 / 10 | 0 / 0 |
| pending2 | precreate | stage | 32 | 13 / 15 | 3 / 3 |
| paired1 | stage | sync | 40 | 15 / 17 | 2 / 5 |
| paired2 | precreate | early-sync | 40 | 15 / 15 | 2 / 3 |
| paired3 | early-sync | precreate | 40 | 22 / 24 | 0 / 0 |
| paired4 | sync | stage | 40 | 17 / 18 | 0 / 0 |
| late1 | early-sync | late-sync | 32 | 13 / 13 | 0 / 0 |
| late2 | late-sync | early-sync | 32 | 29 / 30 | 0 / 0 |

## 阶段耗时

- pending1、pending2 每个已完成的保存都计一次，包括前序窗。原布局 192 次保存和预建布局 198 次保存的中位数分别为 1,350.5 和 1,185.5 微秒。逐次扣除文件和目录同步后，中位数从 162.5 降至 113 微秒。文件同步至少 10 毫秒的次数分别为 43 与 48。两侧各 3/64 按时接管。
- paired1 至 paired4 中，原策略 72/160 提交，43 次进入锁内同步，中位 519 微秒，20 次在这里首次耗尽余量。提前策略 71/160 提交，71 次提前同步中位 14 微秒、最大 1,032 微秒。38 次进入锁内同步检查，全部复用，锁内追加同步为 0。其余 33 次未走到该阶段。提前同步计入提交至确认失联的墙钟区间，不能再从余量中扣一次。
- 160 对里双方都按时接管 3 对，仅提前策略按时 5 对，仅原策略按时 1 对，双方都未按时 151 对。两侧合计分别为 8/160 与 4/160，证据不足以切换默认策略。late1、late2 只改变第二步预留时刻，两侧均无按时接管。
- 8 批共 1,835 次保存，文件同步达到 10 毫秒有 270 次，目录同步有 27 次。第 5 窗首次计时失败 151 次，其中 139 次在第 4 窗文件同步阶段已越界。第 2 窗首次计时失败 88 次，57 次在首窗文件同步时越界。目前没有独立设备完成时刻，无法分离内核排队和设备用时。

只看 276 次目标提交。收集、保存、提交至旧组全部回收的中位耗时分别为 64、1,560.5、1,629.5 微秒。以下每个阶段只统计实际到达该阶段的样本。

| 阶段结束 | 样本 | 剩余时间中位数（微秒） | 余量为正 |
|---|---:|---:|---:|
| 收集开始 | 276 | 3,537 | 276 |
| 保存 | 276 | 1,859 | 199 |
| 旧组回收 | 276 | 146.5 | 157 |
| 备组目录同步或复用 | 157 | 292 | 124 |
| 状态恢复 | 109 | −4 | 54 |
| 新意图持久化 | 54 | −252.5 | 19 |

## 复核方法

[原始记录](stream-presync-trials.jsonl)按批保存 SHA-256、设备号、布局、顺序与失败明细。另有小图 Release、CUDA 构建、ASan + UBSan 各 4 次，均使用 CPU Mock、[小图布局](../tests/takeover/processes-presync.yaml)与原小图 20,000 微秒限制，12/12 通过。小图与主图分开计数。以下在 Edge 目录运行，现有记录应返回 3，表示计时未通过。

```sh
python3 -B benchmarks/stream_boundary.py review/stream-presync-trials.jsonl \
  --timing --slack --exits --sync-threshold-us 10000
```

复跑 paired2 可用下列命令。目录必须位于待测文件系统，使用新输出路径保留每轮证据。

```sh
p=applications/autodrive
cmake --build build --target test_stream_takeover
python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$p/dag.yaml" "$p/deployment-startup.yaml" "$p/mock.yaml" "$p/processes-page-precreate.yaml" \
  --alternate-processes "$p/processes-page-early-sync.yaml" --directory build \
  --mode paired-layout --rounds 80 --max-first-start-us 1000
```
