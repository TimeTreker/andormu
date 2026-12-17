# 单周期回调基准

这个基准回答一个问题。在相同周期和计算量下，连续两次进入回调的时间间隔与目标周期相差多少？

[本机三框架实测与不绑核试验](../../review/CADENCE.zh-CN.md)记录了运行环境及每一轮的结果。

[调度优化后的复测](../../review/HANDOFF.zh-CN.md)同时记录多通道交接时间、普通优先级周期误差、提前唤醒和一次独立的实时优先级试验。

三个程序复用[采样代码](probe.hpp)。工作线程取得互斥锁后用单调时钟记录时间，执行指定轮数的无符号整数运算，排空后才输出。相同调用次数的校验和必须一致。Edge 通过[拓扑](dag.yaml)和[部署](deployment.yaml)加载一个周期源。ROS 2 采用 [rclcpp 的墙钟定时器](https://github.com/ros2/rclcpp/blob/jazzy/rclcpp/include/rclcpp/node.hpp)和单线程执行器。Apollo 采用 [Cyber RT Timer](https://github.com/ApolloAuto/apollo/blob/master/cyber/timer/timer.h) 的周期模式。

## 构建和运行

Edge 在启用 ANDORMU_EDGE_YAML 时构建 edge_cadence。另两个程序分别在对应 SDK 环境下构建，独立于 Edge 的 CMake 配置。以下示例从 edge 目录运行。

```bash
cmake --build build --target edge_cadence
cmake -S benchmarks/cadence -B build/ros2 -DWITH_ROS2=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build/ros2
cmake -S benchmarks/cadence -B build/cyberrt -DWITH_CYBERRT=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build/cyberrt
python3 benchmarks/cadence/compare.py --edge build/edge_cadence \
  --ros2 build/ros2/cadence_ros2 --cyberrt build/cyberrt/cadence_cyberrt \
  --warmup 50 --samples 500 --rounds 3 --iterations 2048 --period-ms 10 \
  --require-all --raw build/cadence-samples > build/cadence.json
```

Cyber RT 需要能解析 cyber/timer/timer.h 的头文件根目录和 libcyber_core.so 或 libcyber.so。非标准安装可显式设置 CYBER_INCLUDE_DIR、CYBER_LIBRARY、CPLUS_INCLUDE_PATH 和 LD_LIBRARY_PATH。配置 CYBER_PATH 使进程可读取调度配置。若两个 SDK 依赖不同版本的通信库，分别使用启动脚本设置环境，原样传递三个参数。脚本的标准输出只能包含探针记录。

没有 SDK 时可以只指定 Edge。对照程序找不到时报告 unavailable，指定 --require-all 则返回 3。已提供的程序启动失败、超时、回调时间倒退、协议或校验和不一致均返回 1。原始输出包含参数、工作校验和、失效次数和逐次纳秒时间戳。改变周期需同时调整拓扑的 period、budget、deadline 与 --period-ms，并保持测试环境一致。可通过 --deployment 指定另一份线程调度配置。

## 如何解读

- 默认三轮，每轮顺序左移一位。每个进程请求 550 次回调，丢弃前 50 次实际调用，剩余 500 次得到 499 个间隔。每轮独立按最近秩计算绝对误差 P50、P99 和最大值。gaps 为超过目标的 1.5 倍的间隔数。drift_us 为观测总跨度减去理想跨度，保留正负号。
- Edge 固定实例数，missed 统计未进入回调的实例，expired 统计已调用但未完成发布的实例，均包含预热阶段。另两个运行时收到指定回调数后停止，未取得对应的逻辑发布计数，这两项保留为空。长间隔不自动归因为丢帧。
- 结果受主机负载、SDK 版本和调度参数影响。该实验不测绝对唤醒偏差、跨进程通信、整图尾延迟或 GPU 性能。固定相位偏移可能在间隔差分时抵消。整图时限应另看 [Mock 验证](../../docs/QUALIFICATION.zh-CN.md)。

## 分离交接和周期误差

使用 `compare.py --edge-wake-ahead-us 500` 可以单独测量 Edge 提前唤醒，会引入有界轮询。默认值为 0。报告包含 Edge 部署文件名与提前量。实时策略通过[单独的示例部署](deployment-rt.yaml)传入，仅供具有适当权限、执行时间有界的隔离测试进程使用。此配置将调度器设为 FIFO 1，timer 工作线程设为 RR 1，启动时逐线程设置并回读。常规三框架比较保持普通优先级。默认部署满足[单通道源任务](../../docs/CPU_EXEC.zh-CN.md#本地单通道源任务)的条件，显式调度配置会切换为独立的调度器和工作线程。

若要定位任务在哪个阶段变慢，先保存优化前后的两个 Release 版 edge_dag。在 edge 目录执行以下命令，输出目录应使用新路径。

```bash
python3 benchmarks/cadence/handoff.py build/base/edge_dag build/edge_dag \
  --windows 30 --lead 500 --raw build/handoff-samples > build/handoff.json
```

[交接脚本](handoff.py)默认使用自动驾驶 Mock，支持 `--app` 指向包含 dag.yaml、deployment.yaml 和 mock.yaml 的其他目录。对默认模式和提前唤醒分别按 ABBAAB 运行，先验证每条回执与汇总、计划指纹及实际提前量，再对已启动任务统计准备、交接、启动偏差和回收的 P50、P99、最大值。未启动数和超预算数必须一起看。严格时限失败的返回码 3 仍生成测量结果，程序错误会使对照终止。

## 负载下的周期抖动

参见[本机唤醒和负载复测](../../review/WAKEUP.zh-CN.md)，包含无额外竞争、三个竞争进程和四个竞争进程的逐轮结果，以及自动驾驶整图的错槽和首次执行成本。

在 Linux 上保存两版 Release 的 edge_cadence 和 edge_dag。以下命令在 edge 目录执行。示例为测试进程及它的子进程选择 4 个可用逻辑 CPU，复测前按本机允许的 CPU 集合和物理拓扑调整。可省略 taskset 来继承全部可用 CPU。各组使用新的原始数据目录。

```bash
for n in 0 3 4; do
  taskset -c 12-15 python3 benchmarks/cadence/jitter.py build/base/edge_cadence build/edge_cadence \
    --workers "$n" --raw "build/jitter-$n" > "build/jitter-$n.json"
done
python3 benchmarks/cadence/handoff.py build/base/edge_dag build/edge_dag \
  --profile applications/autodrive/load.yaml --windows 30 \
  --raw build/loaded-samples > build/loaded-handoff.json
```

[周期脚本](jitter.py)在两版上各执行默认等待和提前唤醒，分别按 ABBAAB 运行。固定为 10 ms 周期、每次 2048 轮运算。默认预热 50 次、采样 500 次。竞争进程默认 0 个，每个进程持续做整数运算，探针结束或运行器退出后停止。脚本不修改优先级和 CPU 集合。cpu_ms 是单次探针进程从启动到退出的用户态与内核态 CPU 时间之和，包括初始化和输出，排除竞争进程。周期误差使用相邻回调时间戳，缺席回调仍计入 missed。

## 同刻多节点唤醒

加上 `--cpu-load` 可以检查本轮实际负载。脚本在子进程启动前和退出后读取 Linux `/proc/stat`，只累计脚本亲和性范围内各逻辑 CPU 的计数差。`cpu_load.busy_percent` 为用户态、nice、内核态、硬中断和软中断合计占前八个计数总增量的百分比。保留分子 `busy_ticks` 和分母 `total_ticks`。缺少 CPU、采样时亲和性变化、计数倒退或某个 CPU 无增量时拒绝本次比较。此指标包括探针、竞争进程和其他负载。即使没有额外竞争进程，机器也可能繁忙。只看探针开销请用 `cpu_ms`。

[本机对照报告](../../review/GROUP_WAKEUP.zh-CN.md)列出两批测量的尾延迟、错槽、不完整组数与 CPU 时间。

[IMU、车辆状态和控制对照](../../review/PREEMPTION.zh-CN.md)用 `by_node` 检查各节点的领命抖动和超预算，另用原始 JSONL 比较同一轮双方都交接的相邻实例。未交接会减少有效样本，需要同时查看完成数、缺输入和错槽。

[轮询名额对照](../../review/WAKE_FAIRNESS.zh-CN.md)用同一程序比较默认轮换和按参与份额轮换。返回的 `poll_offers` 按通道列出同刻竞争次数、获得的提前等待机会和连续未获机会的最长次数。将它与 `worker_misses_by_lane` 一起看，能检查机会分配发生变化的通道是否也减少了交接后错槽。

[压力感知的配对测量](../../review/WAKE_PRESSURE.zh-CN.md)分别比较共用范围、始终错开和根据调度偏差切换三种配置。用 [pressure.py](pressure.py) 在同一次运行中增加和撤掉竞争进程，可以检查调度器是否进入压力模式并恢复。详见[试验步骤与分段误差](../../docs/QUALIFICATION.zh-CN.md#对照工作线程唤醒延迟)。

Linux 上使用[同刻组脚本](groups.py)对比两版 Release 的 edge_dag。默认用自动驾驶 Mock 的 CPU 和内存负载。[自适应部署](../../applications/autodrive/deployment-adaptive.yaml)只修改等待策略。示例将对照程序和可选竞争进程限制在 8 个逻辑 CPU 内，仅影响本次命令及其子进程。根据主机可用 CPU 调整范围。原始回执目录中同名文件已存在会报错。

```bash
for n in 0 4; do
  taskset -c 12-19 python3 benchmarks/cadence/groups.py build/base/edge_dag build/edge_dag \
    --workers "$n" --windows 30 --rounds 3 --raw "build/groups-$n" \
    --alternate applications/autodrive/deployment-shared.yaml > "build/groups-$n.json"
done
```

每轮依次执行旧版默认、新版默认、旧版固定 500 µs、新版固定 500 µs、新版自适应和可选的另一套自适应配置，下一轮起点左移一位。示例用 `--alternate` 增测[工作线程阻塞的部署](../../applications/autodrive/deployment-shared.yaml)。所有运行使用同一份拓扑、Mock 和负载。可用 `--app` 指定另一个目录，需同时提供 dag.yaml、mock.yaml、load.yaml、deployment.yaml 和 deployment-adaptive.yaml。普通与固定模式共用计划指纹，自适应配置单独核验指纹。跨模式逐项比较预约、通道、时限与绑定的 SHA-256，并核对负载参数和相同运行次数的工作校验和。

每轮独立统计 P50、P99、最大值，单位为 µs。start 为所有已启动回调相对计划的偏差。同一个 planned_us 下有至少两个预约的实例构成同刻组。组内全部回调都启动时，last_start 统计最后一个启动相对计划的偏差，skew 统计首末启动之差。任何成员未启动时整组计入 incomplete_groups。有效组为零时这两项分位数为空。严格时限失败仍保留回执和计数，解读尾延迟时需同时检查错槽、超预算和不完整组数。cpu_ms 与周期脚本口径相同。

## 重载下的配对试验

[本机重载报告](../../review/PRESSURE.zh-CN.md)记录 96 次配对测量和仅调度器提前唤醒时的 48 次复测，包括各版本的回收时间、切换次数和错槽发生阶段。

两版都支持自适应部署时，可传入 `--paired`。每种配置连续测量两个版本，逐轮轮换配置起点，偶数轮交换新旧版本顺序。旧版在两套自适应配置下分别标为 base_adaptive 和 base_alternate。每组使用相同的部署文件、计算量与 CPU 集合。以下命令使用 8 个逻辑 CPU，最多 8 个竞争进程，运行期间会占用这些 CPU 的计算时间。

```bash
for n in 4 7 8; do
  taskset -c 12-19 python3 benchmarks/cadence/groups.py build/base/edge_dag build/edge_dag \
    --paired --alternate applications/autodrive/deployment-shared.yaml \
    --workers "$n" --windows 20 --rounds 4 --raw "build/pressure-$n" > "build/pressure-$n.json"
done
```

每次输出额外包含这些指标。

| 指标 | 统计范围 |
|---|---|
| decision、handoff | 已启动回调从预约到决策、从派发到开始的偏差 |
| claim_handoff_us、claim_delay_us | 每个已交接命令从派发到领命、从预约到领命的时间。已启动取 started_us，交接后错槽取拒绝时的 finished_us，包含未进入回调的慢唤醒 |
| claim_jitter_us、claim_pairs | 同通道相邻两次领命偏差之差的绝对值及有效对数。以计划间隔为基准，允许周期不等，任一未交接的预约都会中断配对 |
| execution、retire | 从启动到投递回执、从投递到关闭预约的时间。前者包含回调、返回值封装和等待提交锁或调度锁 |
| dispatched、receipts | 已交接数、工作线程直接回收数和回执路径取得调度锁的次数。旧版没有 receipts 时保留缺失，详见[回执延迟对照](../../review/RECEIPT_LATENCY.zh-CN.md) |
| dispatch_misses、worker_misses | 派发前与交接后发生的错槽，合计等于 missed_slots |
| worker_misses_by_lane | 交接后发生错槽的通道及次数，未错槽通道省略 |
| missed_start_window_us、worker_misses_with_half_window | 仅看交接后错槽的命令。前者统计交接时距离首个禁入时刻还剩多少微秒，已到期按零计。后者统计交接时至少还剩一半启动窗口的次数。窗口从计划开始到首个禁入时刻，受最小执行预算影响 |
| longest_worker_miss_streak | 按工作通道分别计算连续交接后错槽次数，取本次运行中最长的一段。未交接任务不计入次数，也不清零。进入回调即清零 |
| capacity_rejections、admission | 未交接的容量拒绝次数，以及启用准入时的配置与在途峰值。报告根据派发和回收时间检查峰值范围，同一微秒内的先后允许两种顺序 |
| worker_time | 加 `--worker-time` 时，给出[各阶段分位数及超预算次数](../../docs/QUALIFICATION.zh-CN.md#区分执行抢占与回执投递)。线程 CPU 时间是纳秒，其他阶段是微秒 |
| by_node | 每个节点单独统计领命偏差、抖动、配对数、启动、完成、缺输入、派发前和交接后错槽、超预算和超期。加 `--worker-time` 时还按节点拆分回调前、回调内和返回后的超预算次数。共用工作通道时，只有该节点自身未交接才会打断其领命配对 |
| voluntary、involuntary | Linux getrusage 记录的自愿与非自愿上下文切换次数，覆盖探针进程全部线程的完整生命周期，排除尚未退出的竞争进程 |

非自愿切换数可以反映调度压力，不能把每次切换直接归因到某个任务或推算暂停时长。开启工作线程计时后，`worker_time.wall_minus_cpu_ns` 逐次计算回调经过时间减线程 CPU 时间再求分位数。经过时间只有微秒精度，小于零的差值按零计。差值可能来自抢占、睡眠、阻塞或读钟开销。启动和执行分位数只覆盖已启动的任务，较多错槽可能使这些分位数偏低。比较时还需检查领命延迟、完成数、缺输入、超预算和整图通过情况。

对比回执路径时加 `--worker-time`。同时核对 `post_body_us`（返回至投递）、`retire`（投递至回收）与 `return_to_retire_us`（逐项从返回算到回收后再求分位数）。`retired_after_slot` 统计已启动且回收晚于预约结束的任务，包括投递已经超预算的任务。它只用于诊断，预算和硬期限仍以投递时刻判定。报告还核对每个被消费的生产者已在消费决策时完成回收。

`all_slots_p99_us` 和 `all_groups_p99_us` 分别给出覆盖全部预约或同刻组中至少 99% 所需的最小启动偏差。预约按实际启动偏差排序，组按末节点偏差排序，未启动任务与不完整组排在最后。取全部样本数乘以 99% 后向上取整的名次。若该名次没有可用时间，输出 null。比如 100 个预约中缺一次时仍用第 99 个启动，99 个预约缺一次时返回 null。此检查关注启动覆盖率，完成和超期仍需单独核对。

定位到一套配置后，可在 `--paired` 模式下添加 `--only default`、`--only fixed`、`--only adaptive` 或 `--only alternate`，为单项复测指定新的原始数据目录。最后一种需要保留 `--alternate` 文件参数。两版在每轮仍按交替顺序运行。

若对照程序尚不支持独立的工作线程提前量，可以同时传入 `--base-alternate build/fair.yaml --alternate applications/autodrive/deployment-staggered.yaml`。此时两套自适应部署分别记录并逐轮检查计划指纹，静态预约、绑定、预算和计算负载仍须一致。两版混合了程序和配置差异，复核配置效果时也可在两端使用同一个新版程序。省略 `--base-alternate` 时同一配对仍须使用相同的部署和指纹。参见[完整命令与重载实测](../../review/WAKE_JITTER.zh-CN.md#复测)。

若旧版无法解析新配置，使用 `--only` 并省略 `--paired`，此时只运行第二个位置的候选程序。例如用 `--only alternate --alternate applications/autodrive/deployment-limited.yaml` 单独检查准入。计时报告的 `lanes` 按通道列出派发次数、派发前错槽、交接后错槽、最长连续交接后错槽及容量拒绝。交接后错槽可能由抢占、唤醒延迟或剩余预算不足导致，不能单凭这一项断定操作系统发生了饥饿。

交接脚本的 `--profile` 支持[节点计算与内存负载](../../applications/autodrive/load.yaml)，逐次校验工作量设置以及同节点、相同执行次数下的校验和。故障注入和 GPU 执行错误会中止比较。wake 是调度决策相对计划时刻的延迟，可能包含同一时刻其他任务的派发时间。单节点的周期误差与整图的启动偏差分别统计。
