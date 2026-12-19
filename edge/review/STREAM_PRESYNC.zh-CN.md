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

## 候选包验证

[候选记录](stream-presync-candidate.json)对应运行时代码 `2af7bd8`。Release 69/69、ASan + UBSan 69/69、CUDA 85/85（含 16 项硬件协作测试）。两份独立 Release 构建的 Linux CPU Mock 包字节一致，候选回归 69/69。增加离线故障复核后在以上四种构建补跑发布用例，均通过。

- 包 SHA-256 为 `7baad62d46abb8db389f40b34032457aadc713e3d450cccecc662315eaec4495`。使用独立目录提供 yaml-cpp 0.8。缺少该库时探测、切换均失败且旧版本保留。恢复加载器路径后，在私有测试目录完成旧包、新包、旧包、新包切换。生产检查返回 3。
- 该包使用[默认部署](../applications/autodrive/deployment.yaml)和[默认进程配置](../applications/autodrive/processes.yaml)。按 30 窗普通流、30 窗服务交替运行 4 轮。验证 22 个独立会话（含故障组）、日志清单、窗口时钟、工作进程及计数。未执行设备复位、物理断电或车辆操作。

| 轮次 | 普通流完成 / 2,392 | 计时事件 | 缺输入任务 | 跨域未发布 / 2,362 | 服务完成 / 2,392 | 服务计时事件 |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 2,392 | 0 | 0 | 0 | 2,392 | 0 |
| 2 | 2,392 | 0 | 0 | 0 | 2,351 | 11 |
| 3 | 2,389 | 1 | 2 | 1 | 2,364 | 10 |
| 4 | 2,373 | 6 | 14 | 15 | 2,389 | 1 |

普通流四轮均未观察到迟到的跨域发布。服务三次失败的计时样本分别为 IMU 第 1、0、471 号任务错槽，观察值超过界限 37、3、62 微秒。每轮只保留一个代表事件。

### 连续进程故障

[故障脚本](../benchmarks/service_restarts.py)仅终止启动并核实身份的测试进程，使用系统 Python 的 pidfd 支持。下表时长从第二次发信号前计到新会话激活。

| 故障次序 | 重启预算 | 间隔（微秒） | 最终会话 |
|---|---:|---:|---|
| Master、工作进程 | 2 | 216,624 | 计时通过 |
| 工作进程、Master | 2 | 163,759 | 计时通过 |
| 工作进程、工作进程 | 2 | 192,950 | 计时通过 |
| Master、Master | 2 | 198,876 | 计时失败 |
| Master、工作进程 | 1 | 无 | 已封锁 |

四次激活间隔中位数 195,913 微秒，监督程序记录运行到实际激活的中位数为 156,465 微秒。四次均超过一个 100 毫秒窗口。无状态重启建立新时钟，不能据此关闭原时钟接管或业务对账。归档与五行原始输出均通过[离线一致性检查](../docs/RELEASE.zh-CN.md#连续进程故障)，因一次计时失败返回 3。

## 受限 CPU 的错槽与跨域输入

对比 [默认部署](../applications/autodrive/deployment.yaml) 与 [startup](../applications/autodrive/deployment-startup.yaml)。固定同一 Release 回执程序和默认进程布局。只约束测试进程到逻辑 CPU 12–19，普通调度。每次 30 窗，开启完整等待审计，使用普通流，不写磁盘检查点。该环境与候选包基础测试的可用 CPU 集合和探针开销均有差异。

[两批摘要](stream-presync-pressure.json)按默认、startup、startup、默认运行，下一批交换两端。每批按 0、4、8 个竞争进程依次运行。每格各 4 次、9,568 个任务、9,448 个跨域端口。按原始回执和哈希复算，24 次均未严格通过。

| 竞争进程 | 部署 | 完成 | 缺输入任务 | 错槽 | 未发布端口 | 迟到端口 |
|---:|---|---:|---:|---:|---:|---:|
| 0 | 默认 | 5,777 | 3,284 | 507 | 2,407 | 1 |
| 0 | startup | 6,343 | 2,824 | 400 | 1,983 | 0 |
| 4 | 默认 | 5,560 | 3,314 | 692 | 2,659 | 1 |
| 4 | startup | 5,169 | 3,576 | 821 | 2,938 | 0 |
| 8 | 默认 | 7,303 | 1,819 | 379 | 1,422 | 36 |
| 8 | startup | 7,913 | 1,327 | 259 | 951 | 20 |

按控制任务首个缺失输入回溯。默认组 2,545 次中有 2,010 次关联 GNSS，startup 组 2,372 次中有 1,749 次。两组各有 360 次 GNSS 释放，其中 199、176 次错槽。在工作进程从激活钩子返回并重新持锁后的首个观测点，就有 167、152 次已用完 500 微秒预算。不能仅从这个时间点区分主组发送、进程调度和重新持锁。4 个竞争进程时，第一批未发布端口为 1,468 对 1,177，反序后为 1,191 对 1,761。不能认定 startup 在所有负载下更优。

### 只改变规划时刻

[两批布局对照](stream-presync-spaced.json)都用默认部署，在默认进程布局与[分时规划布局](../applications/autodrive/processes-spaced.yaml)之间做相同正反序测试。后者将 Master 的规划延后 2.5 毫秒，各组再依次间隔 10 毫秒。每格仍为 4 次，24 次均未严格通过。

| 竞争进程 | 布局 | 完成 | 缺输入任务 | 错槽 | 未发布端口 | 迟到端口 |
|---:|---|---:|---:|---:|---:|---:|
| 0 | 默认 | 6,172 | 2,944 | 451 | 2,136 | 1 |
| 0 | 分时 | 9,022 | 471 | 75 | 279 | 0 |
| 4 | 默认 | 4,514 | 3,966 | 1,081 | 3,526 | 0 |
| 4 | 分时 | 8,584 | 819 | 165 | 566 | 5 |
| 8 | 默认 | 7,178 | 1,951 | 350 | 1,393 | 20 |
| 8 | 分时 | 8,680 | 646 | 172 | 466 | 23 |

两种布局各观察 28,344 个跨域端口，未发布从 7,055 降至 1,311，迟到从 21 增至 28。GNSS 错槽从 208/360 降至 22/360，首次接受激活时已经越界的从 187 降至 10。控制缺输入从 2,687 降至 862。分时布局剩下的 862 次里，450 次关联车辆状态、265 次关联 GNSS、83 次关联 IMU、64 次关联定位。

满载下已启动任务的偏差 P99.9，正序默认与分时分别为 1,848、1,340 微秒，反序分别为 1,414、1,774 微秒。未观察到稳定的尾延迟下降。分时布局下 IMU、车辆状态、定位和控制共 268 次窗内错槽，140 次在监督前越界，其中 108 次在超时等待返回时已越界，32 次没有等待。接下来需分开观测定时器唤醒、重新持锁和上一个命令占用的时间。默认布局保持不变。

复测下列命令需要当前进程可用的 8 个逻辑 CPU 和新的输出目录。第一轮交换部署，进程布局不变。第二轮交换进程布局，部署不变。各自再交换 A、B 的位置重复一次。原始回执由测试程序保存在构建目录，仓库保留每次运行摘要、输入和回执哈希及分阶段统计。

```sh
p=applications/autodrive
cmake --build build --target edge_process_receipts
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts "$p/dag.yaml" \
  "$p/deployment.yaml" "$p/deployment-startup.yaml" "$p/mock.yaml" "$p/processes.yaml" \
  build/startup-ab --windows 30 --audit-waits --cpus 12,13,14,15,16,17,18,19
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts "$p/dag.yaml" \
  "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" "$p/processes.yaml" \
  build/spaced-ab --processes-b "$p/processes-spaced.yaml" --windows 30 --audit-waits \
  --cpus 12,13,14,15,16,17,18,19
python3 -B benchmarks/stream_handoff.py build/spaced-ab 500 gnss imu vehicle_status --consumer control
python3 -B benchmarks/stream_handoff.py build/spaced-ab 500 imu vehicle_status --consumer control --later
python3 -B benchmarks/stream_handoff.py build/spaced-ab 1000 localization control --consumer control --later
python3 -B benchmarks/stream_impact.py build/spaced-ab control
```
